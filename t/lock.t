#!perl -w
# Copyright (C) all contributors <meta@public-inbox.org>
# License: AGPL-3.0+ <https://www.gnu.org/licenses/agpl-3.0.txt>
use v5.12; use autodie; use PublicInbox::TestCommon;
use File::Temp 0.19 ();
my (@err, %var);

# PI_TEST_RO_BIND should be a read-only bind mount pointing to PI_TEST_RW_MOUNT
# PI_TEST_RO_BIND=/mnt/ro/tmp PI_TEST_RW_MOUNT=/mnt/rw/tmp prove -bvw t/lock.t
for my $k (qw(ro_bind rw_mount)) {
	my $ek = "PI_TEST_\U$k";
	if (defined($var{$k} = $ENV{$ek})) {
		-d $var{$k} or push @err, "$ek=$var{$k} is not a directory";
	} else {
		push @err, "$ek env unset";
	}
}

plan skip_all => join(', ', @err) if @err;

my $rw = File::Temp->newdir('pi-lock-test-XXXX', DIR => $var{rw_mount}) or
	plan skip_all => "PI_TEST_RW_MOUNT not writable: $!";
my ($bn) = ("$rw" =~ m!/([^/]+)\z!);
my $ro = "$var{ro_bind}/$bn";
-d $ro or plan skip_all => "$ro is not a directory ($!)";
use_ok 'PublicInbox::Lock';
{
	my $lk = PublicInbox::Lock->new("$rw/lock");
	ok $lk->lock_acquire, 'acquire in rw_mount';
}
{
	my $lk = PublicInbox::Lock->new("$ro/lock");
	ok $lk->lock_acquire, 'acquire in ro_mount';
}

done_testing;
