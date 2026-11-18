# Copyright (C) all contributors <meta@public-inbox.org>
# License: AGPL-3.0+ <https://www.gnu.org/licenses/agpl-3.0.txt>
# scan for loose objects in $GIT_DIR/objects/XX/ dirs
# TODO: support liburing
package PublicInbox::Gcf2LooseScan;
use v5.12;
use parent qw(PublicInbox::DS);
use autodie qw(opendir closedir);
use Carp qw(croak);
use PublicInbox::Gcf2 qw(%cache $di %di_objdir $async_scans);
use PublicInbox::Syscall qw(EPOLLIN);
use PublicInbox::Spawn qw(which popen_rd);
use PublicInbox::IO qw(try_cat);
use PublicInbox::Config qw(rel2abs_collapsed);

# TODO liburing support
sub x2 {
	my ($pkg, $objdir, $x2) = @_;
	# one-shot scan should be fastest for cached dentries:
	my %dedupe = ($objdir => undef);
	$objdir = (keys %dedupe)[0];
	eval {
		opendir my $dh, "$objdir/$x2";
		for (grep /\A[0-9a-f]{38,}\z/, readdir $dh) {
			$cache{pack 'H*', $x2.$_} = $objdir;
		}
		closedir $dh;
	};
	warn $@ if $@;
	undef;
}

sub objdirs {
	my ($pkg, $objdirs) = @_;
	my (@objdirs, %cur);
	# TODO: (non/less)-blocking alternates expansion
	@objdirs = grep { !$cur{$_}++ } @$objdirs;
	while (defined(my $dir = pop @objdirs)) {
		push @objdirs, grep { !$cur{$_}++ } map {
			chomp;
			rel2abs_collapsed($_, $dir)
		} try_cat("$dir/info/alternates");
	}
	@objdirs = keys %cur;
	my $find = which('find') or croak 'find(1) not found';
	# n.b. -print0 isn't POSIX, but seems supported everywhere...
	my $rd = popen_rd [ $find, @objdirs, qw[
			( ( -name ?? -type d ) -o -type f ) -print0 ] ];
	$rd->blocking(0);
	++$async_scans;
	my $self = bless {}, $pkg;
	$di->add_watches(\@objdirs, 1);
	$self->SUPER::new($rd, EPOLLIN);
}

sub DESTROY { --$async_scans }

sub event_step { # reads `find @objdirs ... -print0' output
	my ($self) = @_;
	$self->{sock} or return;
	my ($f, $objdir, $oidbin, %dedupe);
	while (defined($f = $self->do_gets("\0"))) { # EAGAIN
		return $self->close if $f eq '' || chop($f) ne "\0";
		if ($f =~ m!\A(.+)/([a-f0-9]{2})/([a-f0-9]{38,})\z!) {
			($objdir, $oidbin) = ($1, pack('H*', $2.$3));
			%dedupe = ($objdir => undef);
			$cache{$oidbin} = (keys %dedupe)[0];
		} elsif ($f =~ m!\A.+/[a-f0-9]{2}\z!) {
			$di->add_watches([ $f ], 1);
		}
	}
	$self->requeue if $self->rbuf_size;
}

1;
