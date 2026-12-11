# Copyright (C) all contributors <meta@public-inbox.org>
# License: AGPL-3.0+ <https://www.gnu.org/licenses/agpl-3.0.txt>

# behave like `git cat-file --batch' but customized to our needs
package PublicInbox::Gcf2; # "git-cat-file-2" using libgit2 + custom stuff
use v5.12;
use parent qw(PublicInbox::DS Exporter);
our @EXPORT_OK = qw(%cache $di %di_objdir $async_scans);
use IO::Handle (); # autoflush
use PublicInbox::DS qw(now);
use PublicInbox::Git qw($ck_unlinked_packs);
use PublicInbox::Syscall qw(EPOLLET EPOLLIN);
use PublicInbox::Lg2;
use PublicInbox::DirIdle;
use PublicInbox::IO qw(read_all);
use Compress::Raw::Zlib;
use Errno qw(ENOENT);
my $total_size = eval {
	require Devel::Size;
	\&Devel::Size::total_size;
} // sub { '?' };

# this is a singleton since we support any number of git repos
# from a single object and libgit2 only offers a synchronous API.
# Use of %dedupe for %cache values (Gcf2LooseScan, too) saves roughly
# 100MB heap on a semi-packed lore mirror with default GC use in git.
our ($exp, %seen, $pid, $check_at, $lg2, $di, %cache, %di_objdir,
	$cache_hits, $total_req, $async_scans);
# $self->{sock} is STDIN.  Made non-blocking to allow inotify/EVFILT_VNODE
# STDOUT (FD=1) is must be blocking (trusted clients only)

my $dump_stats = sub { # SIGUSR1 handler (used for tests)
	say STDERR "# hits/total: $cache_hits/$total_req size: ",
		scalar keys %cache, " scans: $async_scans mem_size: ",
		$total_size->(\%cache);
};
my $dump_cache = sub { # SIGUSR2 (remove?)
	while (my ($oidbin, $path) = each %cache) {
		say STDERR '# ', unpack('H*', $oidbin), ' => ', $path;
	}
	$dump_stats->();
};

my $di_cb = sub { # PublicInbox::DirIdle callback
	my ($ev) = @_; # $ev: Linux::Inotify2::Event or duck type
	my $f = $ev->fullname // do {
		warn '# mask=', sprintf('0x%x', $ev->mask),
			' name=', $ev->name, "\n" if !$ev->IN_IGNORED;
		return;
	};
	if ($f =~ m!\A(.+)/([a-f0-9]{2})/([a-f0-9]{38,})\z!) {
		my ($objdir, $oidbin) = ($1, pack('H*', $2.$3));
		# FakeInotify-friendly
		if ($ev->IN_DELETE || $ev->IN_MOVED_FROM) {
			delete $cache{$oidbin};
		} else { # $ev->IN_MOVED_TO || $ev->IN_CREATE)
			my %dedupe = ($objdir => undef);
			$cache{$oidbin} = (keys %dedupe)[0];
		}
	} elsif ($f =~ m!\A(.+)/([a-f0-9]{2})\z! &&
			!$ev->IN_DELETE && !$ev->IN_DELETE_SELF) {
		my ($objdir, $x2) = ($1, $2);
		$di->add_watches([ $f ], 1);
		PublicInbox::Gcf2LooseScan->x2($objdir, $x2);
	}
};

sub loose_cache_hit ($) {
	my ($oidhex) = @_;
	my $oidbin = pack 'H*', $oidhex;
	my $objdir = $cache{$oidbin} // return;
	my $x2 = substr $oidhex, 0, 2, '';
	if (open my $fh, '<', "$objdir/$x2/$oidhex") {
		eval {
			my $out = $x2.$oidhex.' ';
			my $off = length $out;
			my ($crz, $st) = Compress::Raw::Zlib::Inflate->new(
						-Bufsize => 4096,
						-WindowBits => MAX_WBITS,
						-AppendOutput => 1);
			$st == Z_OK or die "Inflate->new: $st";
			$st = $crz->inflate(scalar read_all($fh), $out);
			$st == Z_STREAM_END or die "->inflate: $st";

			# no regexps here since they double heap use
			my $hdr_end = index $out, "\0", $off;
			$hdr_end > 0 or die 'no NUL found';
			substr $out, $hdr_end, 1, "\n"; # s/\0/\n/s
			my $len_beg = index $out, ' ', $off;
			$len_beg > 0 or die 'no SP found';
			my $len = substr $out, $len_beg + 1,
					$hdr_end - $len_beg - 1;
			$len =~ /\A[0-9]+\z/ or die "len=$len not an int";
			my $got = length($out) - $hdr_end - 1;
			$len == $got or die 'hdr=<', substr($out, 0, $hdr_end),
					"> doesn't match decoded length=$len\n";
			# TODO use DS->write
			PublicInbox::Lg2::writev_wait(1, '', $out);# appends LF
		};
		return 1 if !$@;
		warn "W: $objdir/$x2/$oidhex: $@";
	} else {
		delete $cache{$oidbin};
		warn "W: open $objdir/$x2/$oidhex: $!" if $! != ENOENT;
	}
	undef;
}

sub event_step {
	my ($self) = @_;
	my $line = $self->do_gets // return; # EAGAIN
	exit if $line eq '' || chop($line) ne "\n";
	my ($oidhex, $git_dir) = split / /, $line, 2;
	my $objdirs;
	$seen{$git_dir} //= do {
		$objdirs = $lg2->add_alt($git_dir);
		PublicInbox::Gcf2LooseScan->objdirs($objdirs);
		$objdirs;
	};
	++$total_req;
	if (loose_cache_hit $oidhex) {
		++$cache_hits;
		# OK
	} elsif (!$lg2->cat_oid(1, $oidhex)) {
		# retry once if missing.  We only get unabbreviated OIDs
		# from SQLite or Xapian DBs, here, so malicious clients
		# can't trigger excessive retries:
		warn "# $pid $oidhex missing, retrying in $git_dir\n";

		$lg2 = PublicInbox::Lg2::new();
		%seen = ( $git_dir => ($objdirs = $lg2->add_alt($git_dir)) );
		PublicInbox::Gcf2LooseScan->objdirs($objdirs);
		$check_at = now + $exp;

		if ($lg2->cat_oid(1, $oidhex)) {
			warn "# $pid $oidhex found after retry\n";
		} else {
			warn "W: $pid $oidhex missing after retry\n";
			print "$oidhex missing\n"; # mimic git-cat-file
		}
	} else { # check expiry to deal with deleted pack files
		# TODO: use inotify to detect unlinked packs
		my $now = now;
		$check_at //= $now + $exp;
		if ($now > $check_at) {
			undef $check_at;
			if (!$ck_unlinked_packs || $ck_unlinked_packs->($pid)) {
				$lg2 = PublicInbox::Lg2::new();
				%seen = ();
			}
		}
	}
	$self->requeue if $self->rbuf_size;
}

sub close {
	$_[0]->SUPER::close;
	exit;
}

# Usage: $^X -MPublicInbox::Gcf2 -e PublicInbox::Gcf2::loop [EXPIRE-TIMEOUT]
# (see lib/PublicInbox/Gcf2Client.pm)
sub loop (;$) {
	my $oldset = PublicInbox::DS::block_signals();
	local ($exp, $pid, %seen, $check_at, $lg2, %cache, $di, %di_objdir,
		$cache_hits, $total_req, $async_scans);
	$cache_hits = $total_req = $async_scans = 0;
	require PublicInbox::Gcf2LooseScan; # cyclic, uses our `our' vars
	$exp = $_[0] || $ARGV[0] || 60; # seconds
	$pid = $$;
	$lg2 = PublicInbox::Lg2::new();
	STDIN->blocking(0); # pipe or AF_UNIX,SOCK_STREAM
	(bless {}, __PACKAGE__)->new(\*STDIN, EPOLLIN|EPOLLET);
	STDERR->autoflush(1);
	STDOUT->autoflush(1); # blocking or non-blocking pipe or AF_UNIX,SOCK_STREAM
	$di = PublicInbox::DirIdle->new($di_cb);
	my $sig = { USR1 => $dump_stats, USR2 => $dump_cache };
	PublicInbox::DS::event_loop($sig, $oldset);
}

1;
