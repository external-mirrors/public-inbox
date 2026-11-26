# Copyright (C) all contributors <meta@public-inbox.org>
# License: AGPL-3.0+ <https://www.gnu.org/licenses/agpl-3.0.txt>

# including backend for a git-cat-file-workalike based on libgit2,
package PublicInbox::Lg2;
use v5.12;
use PublicInbox::Spawn qw(which run_qx); # may set PERL_INLINE_DIRECTORY
use Fcntl qw(SEEK_SET);
use IO::Handle; # autoflush
use PublicInbox::Lock;
use PublicInbox::Tmpfile;
use autodie qw(open seek truncate);

BEGIN {
	my (%CFG, $c_src);
	# PublicInbox::Spawn will set PERL_INLINE_DIRECTORY
	# to ~/.cache/public-inbox/inline-c if it exists and Inline::C works
	my $inline_dir = $ENV{PERL_INLINE_DIRECTORY} //
		die 'PERL_INLINE_DIRECTORY not defined';

	# CentOS 7.x ships Inline 0.53, 0.64+ has built-in locking
	my $lk = PublicInbox::Lock->new("$inline_dir/.public-inbox.lock")
				->lock_for_scope;
	my $pc = which($ENV{PKG_CONFIG} // 'pkg-config') //
		die "pkg-config missing for libgit2";
	my ($dir) = (__FILE__ =~ m!\A(.+?)/[^/]+\z!);
	my $vals = {};
	my $rdr = { 2 => \(my $err) };

	# try libgit2-experimental v1.9.x, first, for SHA-256
	my $pkg = 'libgit2-experimental';
	my ($lg2ver, $modver);
	chomp($modver = run_qx([$pc, '--modversion', $pkg], undef, $rdr));
	unless ($?) {
		$lg2ver = eval "v$modver";
		$CFG{CCFLAGSEX} = '-DLG2_EXPERIMENTAL ';
	}
	# use libgit2-experimental for v1.9, only, since a hypothetical
	# libgit2-experimental v2.0 will likely be further incompatible.
	# use regular libgit2 if we encounter a newer -experimental
	if (!defined($lg2ver) || $lg2ver ge v2.0) {
		$pkg = 'libgit2';
		$modver = run_qx([$pc, '--modversion', $pkg], undef, $rdr);
		die "E: $pkg not installed: $err\n" if $?;
		chomp $modver;
		$lg2ver = eval "v$modver";
	}
	$vals->{modversion} = $modver;
	my @switches = qw(cflags libs);
	for my $k (@switches) {
		my $v = run_qx([$pc, "--$k", $pkg], undef, $rdr);
		die "`E: $pc --$k $pkg' failed: $err\n" if $?;
		chomp($vals->{$k} = $v);
	}
	*modversion = sub { $modver };
	my $f = "$dir/lg2.h";
	$c_src = PublicInbox::IO::try_cat $f or die "cat $f: $!";
	# old versions were broken w/ multi-line, and also lacked the
	# LIBGIT2_VERSION_CHECK macro (and Inline::C won't let us hide
	# functions via CPP #if blocks)
	$lg2ver ge v1.8 and
		$c_src .= PublicInbox::IO::try_cat "$dir/lg2_cfg.h";

	# append pkg-config results to the source to ensure Inline::C
	# can rebuild if there's changes (it doesn't seem to detect
	# $CFG{CCFLAGSEX} nor $CFG{CPPFLAGS} changes)
	for ('modversion', @switches) {
		$c_src .= "// $pc --$_ $pkg => $vals->{$_}\n";
	}
	open my $oldout, '>&', \*STDOUT;
	open my $olderr, '>&', \*STDERR;
	my $fh = tmpfile 'lg2-build', undef, 1 // die "tmpfile: $!";
	open STDOUT, '>&', $fh;
	open STDERR, '>&', $fh;
	STDERR->autoflush(1);
	STDOUT->autoflush(1);
	$CFG{CCFLAGSEX} .= $vals->{cflags};
	$CFG{LIBS} = $vals->{libs};
	my $boot = 'git_libgit2_init();';
	$boot .= <<EOM if $lg2ver ge v0.26;
git_libgit2_opts(GIT_OPT_ENABLE_STRICT_HASH_VERIFICATION, 0);
EOM
	eval <<EOM;
use Inline C => Config => \%CFG, BOOT => \$boot;
use Inline C => \$c_src . "/* boot: $boot */\n", BUILD_NOISY => 1;
EOM
	$err = $@;
	open(STDERR, '>&', $olderr);
	open(STDOUT, '>&', $oldout);
	if ($err) {
		seek($fh, 0, SEEK_SET);
		my @msg = <$fh>;
		truncate($fh, 0);
		die "Inline::C Lg2 build failed:\n", $err, "\n", @msg;
	}
}

sub add_alt ($$) {
	my ($self, $git_dir) = @_;
	my $objdir = PublicInbox::Git->new($git_dir)->git_path('objects');
	my @ret;

	# libgit2 (tested 0.27.7+dfsg.1-0.2 and 0.28.3+dfsg.1-1~bpo10+1
	# in Debian) doesn't handle relative epochs properly when nested
	# multiple levels.  Add all the absolute paths to workaround it,
	# since $EXTINDEX_DIR/ALL.git/objects/info/alternates uses absolute
	# paths to reference $V2INBOX_DIR/all.git/objects and
	# $V2INBOX_DIR/all.git/objects/info/alternates uses relative paths
	# to refer to $V2INBOX_DIR/git/$EPOCH.git/objects
	#
	# See https://bugs.debian.org/975607
	if (my $s = PublicInbox::IO::try_cat("$objdir/info/alternates")) {
		@ret = ($s =~ m!^(/[^\n]+)\n!gms);
		$self->add_alternate($_) for @ret;
	}
	$self->add_alternate($objdir);
	push @ret, $objdir;
	\@ret;
}

1;
