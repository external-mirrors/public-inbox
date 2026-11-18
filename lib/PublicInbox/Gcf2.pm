# Copyright (C) all contributors <meta@public-inbox.org>
# License: AGPL-3.0+ <https://www.gnu.org/licenses/agpl-3.0.txt>

# behave like `git cat-file --batch' but customized to our needs
package PublicInbox::Gcf2; # "git-cat-file-2" using libgit2 + custom stuff
use v5.12;
use parent qw(PublicInbox::DS);
use IO::Handle (); # autoflush
use PublicInbox::DS qw(now);
use PublicInbox::Git qw($ck_unlinked_packs);
use PublicInbox::Syscall qw(EPOLLIN);
use PublicInbox::Lg2;
# this is a singleton since we support any number of git repos
# from a single object and libgit2 only offers a synchronous API
our ($exp, %seen, $pid, $check_at, $lg2);
# $self->{sock} is STDIN is non-blocking to allow inotify/EVFILT_VNODE
# STDOUT (FD=1) is must be blocking (trusted clients only)

sub event_step {
	my ($self) = @_;
	my $line = $self->do_gets // return; # EAGAIN
	exit if $line eq '' || chop($line) ne "\n";
	my ($oid, $git_dir) = split / /, $line, 2;
	$seen{$git_dir} //= $lg2->add_alt($git_dir);
	if (!$lg2->cat_oid(1, $oid)) {
		# retry once if missing.  We only get unabbreviated OIDs
		# from SQLite or Xapian DBs, here, so malicious clients
		# can't trigger excessive retries:
		warn "# $pid $oid missing, retrying in $git_dir\n";

		$lg2 = PublicInbox::Lg2::new();
		%seen = ( $git_dir => $lg2->add_alt($git_dir) );
		$check_at = now + $exp;

		if ($lg2->cat_oid(1, $oid)) {
			warn "# $pid $oid found after retry\n";
		} else {
			warn "W: $pid $oid missing after retry\n";
			print "$oid missing\n"; # mimic git-cat-file
		}
	} else { # check expiry to deal with deleted pack files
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

# Usage: $^X -MPublicInbox::Gcf2 -e PublicInbox::Gcf2::loop [EXPIRE-TIMEOUT]
# (see lib/PublicInbox/Gcf2Client.pm)
sub loop (;$) {
	local ($exp, $pid, %seen, $check_at, $lg2);
	$exp = $_[0] || $ARGV[0] || 60; # seconds
	$pid = $$;
	$lg2 = PublicInbox::Lg2::new();
	STDIN->blocking(0);
	(bless {}, __PACKAGE__)->new(\*STDIN, EPOLLIN);
	STDERR->autoflush(1);
	STDOUT->autoflush(1);
	PublicInbox::DS::event_loop;
}

1;
