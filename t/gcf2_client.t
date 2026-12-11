#!perl -w
# Copyright (C) all contributors <meta@public-inbox.org>
# License: AGPL-3.0+ <https://www.gnu.org/licenses/agpl-3.0.txt>
use v5.12;
use PublicInbox::TestCommon;
use Cwd qw(getcwd);
use autodie qw(open close pipe truncate);
use PublicInbox::Import;
use PublicInbox::Spawn qw(popen_rd);
use PublicInbox::DS;
use PublicInbox::IO qw(try_cat);
use POSIX qw(SEEK_SET);

require_mods('PublicInbox::Lg2');
use_ok 'PublicInbox::Gcf2Client';
my ($tmpdir, $for_destroy) = tmpdir();
my $git_a = "$tmpdir/a.git";
my $git_b = "$tmpdir/b.git";
PublicInbox::Import::init_bare($git_a);
PublicInbox::Import::init_bare($git_b);
my $fi_data = './t/git.fast-import-data';
my $rdr = {};
open $rdr->{0}, '<', $fi_data;
xsys([qw(git fast-import --quiet)], { GIT_DIR => $git_a }, $rdr);
is($?, 0, 'fast-import succeeded');

my $tree = 'fdbc43725f21f485051c17463b50185f4c3cf88c';
my $called = 0;
my $err_f = "$tmpdir/err";
my $wait_match = sub {
	my ($f, $re, $tick) = @_;
	$tick //= \&tick;
	my @l;
	for (1..100) {
		# @{^CAPTURE} is v5.25.7+, use $1, $2, $3... for now
		join('', reverse try_cat($f)) =~ $re and return ($1, $2, $3);
		$tick->();
	}
	die "failed to read `$re' from $f";
};

{
	PublicInbox::DS->Reset;
	open my $err, '>>', $err_f;
	my $gcf2c = PublicInbox::Gcf2Client::new({ 2 => $err });
	$gcf2c->gcf2_async("$tree $git_a\n", sub {
		my ($bref, $oid, $type, $size, $arg) = @_;
		is($oid, $tree, 'got expected OID');
		is($size, 30, 'got expected length');
		is($type, 'tree', 'got tree type');
		is(length($$bref), 30, 'got a tree');
		is($arg, 'hi', 'arg passed');
		$called++;
	}, 'hi');
	$gcf2c->cat_async_step($gcf2c->{inflight});

	is try_cat($err_f), '', 'nothing in stderr';

	my $trunc = substr($tree, 0, 39);
	$gcf2c->gcf2_async("$trunc $git_a\n", sub {
		my ($bref, $oid, $type, $size, $arg) = @_;
		is(undef, $bref, 'missing bref is undef');
		is($oid, $trunc, 'truncated OID printed');
		is($type, 'missing', 'type is "missing"');
		is($size, undef, 'size is undef');
		is($arg, 'bye', 'arg passed when missing');
		$called++;
	}, 'bye');
	$gcf2c->cat_async_step($gcf2c->{inflight});

	like try_cat($err_f), qr/retrying/, 'warned about retry';

	# try failed alternates lookup
	PublicInbox::DS->Reset;
	truncate $err, 0;
	$gcf2c = PublicInbox::Gcf2Client::new({ 2 => $err });
	$gcf2c->gcf2_async("$tree $git_b\n", sub {
		my ($bref, $oid, $type, $size, $arg) = @_;
		is(undef, $bref, 'missing bref from alt is undef');
		$called++;
	});
	$gcf2c->cat_async_step($gcf2c->{inflight});
	like try_cat($err_f), qr/retrying/,
		'warned about retry before alt update';

	# now try successful alternates lookup
	open my $alt, '>>', "$git_b/objects/info/alternates";
	print $alt "$git_a/objects\n";
	close $alt;
	my $expect = xqx(['git', "--git-dir=$git_a", qw(cat-file tree), $tree]);
	$gcf2c->gcf2_async("$tree $git_a\n", sub {
		my ($bref, $oid, $type, $size, $arg) = @_;
		is($oid, $tree, 'oid match on alternates retry');
		is($$bref, $expect, 'tree content matched');
		$called++;
	});
	$gcf2c->cat_async_step($gcf2c->{inflight});
	my $pid = $gcf2c->{sock}->attached_pid;
	my $poke = sub { kill 'USR1', $pid; tick };
	truncate $err, 0;
	$poke->();
	my $tries = 1000;
	$wait_match->($err_f, qr! scans: 0\b!s, $poke);
	my @cache_before = $wait_match->($err_f,
				qr! hits/total: (\d+)/(\d+) size: (\d+)!s);
	truncate $err, 0;
	my $new = xqx(['git', "--git-dir=$git_a", qw(hash-object -w --stdin)],
		undef, { 0 => \'HELLO WORLD' });
	is $?, 0, 'object written to stdout';
	chomp $new;
	$poke->();
	my @cache_after;
	$tries = 100;
	do {
		@cache_after = $wait_match->($err_f,
				qr! hits/total: (\d+)/(\d+) size: (\d+)!s,
				$poke);
	} while ($cache_after[2] == $cache_before[2] && --$tries);
	is $cache_after[2], $cache_before[2] + 1, 'new object cached';
	$gcf2c->gcf2_async("$new $git_a\n", sub {
		my ($bref, $oid, $type, $size, $arg) = @_;
		is $$bref, 'HELLO WORLD', 'retrieved new object';
		$called++;
	});
	$gcf2c->cat_async_step($gcf2c->{inflight});
	truncate $err, 0;
	$poke->();
	my ($hit, $total) = $wait_match->($err_f, qr! hits/total: (\d+)/(\d+)!);
	is $hit, $cache_after[0] + 1, 'cache hit';
	is $total, $cache_after[1] + 1, 'total incremented';

	SKIP: {
		my $nmb = $ENV{TEST_BIG_MB} or skip 'TEST_BIG_MB not set', 1;
		@cache_before = @cache_after;
		truncate $err, 0;
		pipe(my $r, my $w);
		my @pack_a = glob("$git_a/objects/pack/*.*");
		my $rhash = popen_rd(['git', "--git-dir=$git_a",
					qw(hash-object -w --stdin)],
					undef, { 0 => $r });
		close $r;
		my $blob = ' ' x 1024 ** 2;
		for (1..$nmb) { print $w $blob }
		close $w;
		my $expect = $nmb * length($blob);
		undef $blob;
		chomp(my $hex = <$rhash>);
		close $rhash;
		$tries = 100;
		my $x2 = substr(my $x_rest = $hex, 0, 2, '');
		ok -f "$git_a/objects/$x2/$x_rest", 'loose object written';
		my @pack_b = glob("$git_a/objects/pack/*.*");
		is_deeply \@pack_a, \@pack_b, 'hash-object -w did not pack';
		do {
			@cache_after = $wait_match->($err_f,
				qr! hits/total: (\d+)/(\d+) size: (\d+)!s,
				$poke);
		} while ($cache_after[2] == $cache_before[2] && --$tries);
		is $cache_after[2], $cache_before[2] + 1, 'new object cached';
		$gcf2c->gcf2_async("$hex $git_a\n", sub {
			my ($bref, $oid, $type, $size, $arg) = @_;
			is length($$bref), $expect, 'blob expected';
			is $expect, $size, 'size correct';
			is $type, 'blob', 'type corrrect';
			undef $expect;
		});
		$gcf2c->cat_async_step($gcf2c->{inflight});
		is $expect, undef, 'callback called';
		truncate $err, 0;
		$poke->();
		($hit, $total) = $wait_match->($err_f,
						qr! hits/total: (\d+)/(\d+)!);
		is $hit, $cache_after[0] + 1, 'cache hit';
		is $total, $cache_after[1] + 1, 'total incremented';
	}
}
is $called, 5, 'gcf2_async callbacks hit';
done_testing;
