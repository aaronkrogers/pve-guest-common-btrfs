#!/usr/bin/perl

use v5.36;

use lib qw(..);

use File::Temp qw(tempdir);
use Test::MockModule;
use Test::More;

use PVE::Replication;
use PVE::ReplicationState;

subtest 'BTRFS transfers keep a shared checkpoint, guest snapshots, and current base' => sub {
    my $info = {
        guest_old => { subvolume_id => 10 },
        '__replicate_other_20__' => { subvolume_id => 20 },
        checkpoint_old => { subvolume_id => 30 },
        guest_new => { subvolume_id => 40 },
        target_base => { subvolume_id => 50 },
        checkpoint_pending => { subvolume_id => 60 },
        current => { subvolume_id => 70 },
    };
    my $checkpoint = {
        committed => { snapshot => 'checkpoint_old', generation => 30 },
        pending => { snapshot => 'checkpoint_pending', generation => 60 },
    };

    my ($send, $inventory) = PVE::Replication::btrfs_replication_snapshot_plan(
        $info,
        'target_base',
        'current',
        [qw(guest_old guest_new)],
        $checkpoint,
    );

    is_deeply($send, [qw(checkpoint_pending current)], 'only snapshots newer than the target base');
    is_deeply(
        $inventory,
        [qw(checkpoint_old checkpoint_pending current guest_new guest_old target_base)],
        'inventory excludes unrelated replication targets',
    );

    my ($initial_send) = PVE::Replication::btrfs_replication_snapshot_plan(
        $info,
        undef,
        'current',
        [qw(guest_old guest_new)],
        $checkpoint,
    );
    is_deeply(
        $initial_send,
        [qw(guest_old checkpoint_old guest_new checkpoint_pending current)],
        'initial send orders required snapshots for an incremental chain',
    );
};

subtest 'BTRFS replication sends the selected snapshots as an incremental chain' => sub {
    my $info = {
        guest => { subvolume_id => 10 },
        base => { subvolume_id => 20 },
        checkpoint => { subvolume_id => 30 },
        '__replicate_other_35__' => { subvolume_id => 35 },
        pending => { subvolume_id => 40 },
        current => { subvolume_id => 50 },
    };
    my @transfers;
    my $storage = Test::MockModule->new('PVE::Storage');
    $storage->mock(parse_volume_id => sub { return ('btrfs', '101/vm-101-disk-0') });
    $storage->mock(storage_config => sub { return { type => 'btrfs' } });
    $storage->mock(volume_snapshot_info => sub { return $info });
    $storage->mock(storage_migrate => sub { push @transfers, $_[4] });

    PVE::Replication::replicate_volume(
        'ssh',
        {},
        'btrfs:101/vm-101-disk-0',
        'base',
        'current',
        undef,
        0,
        ['guest'],
        {
            committed => { snapshot => 'checkpoint', generation => 30 },
            pending => { snapshot => 'pending', generation => 40 },
        },
        sub { },
    );

    is_deeply(
        [map { [$_->{base_snapshot}, $_->{snapshot}] } @transfers],
        [['base', 'checkpoint'], ['checkpoint', 'pending'], ['pending', 'current']],
        'each snapshot incrementally follows the prior received snapshot',
    );
    is_deeply(
        $transfers[0]->{source_snapshots},
        [qw(base checkpoint current guest pending)],
        'destination inventory excludes unrelated target snapshots',
    );
};

subtest 'preparing a job preserves shared checkpoint snapshots' => sub {
    my $last_sync = '__replicate_job0_100__';
    my $stale = '__replicate_job0_50__';
    my $checkpoint = '__replicate_job1_75__';
    my @deleted;

    my $storage = Test::MockModule->new('PVE::Storage');
    $storage->mock(
        volume_snapshot_info => sub {
            return {
                $last_sync => {},
                $stale => {},
                $checkpoint => {},
            };
        },
    );
    $storage->mock(volume_snapshot_delete => sub { push @deleted, $_[2] });

    my $snapshots = PVE::Replication::prepare(
        {},
        ['btrfs:101/vm-101-disk-0'],
        'job0',
        100,
        undef,
        sub { },
        [$checkpoint],
    );

    is_deeply(\@deleted, [$stale], 'stale job snapshots are removed, checkpoint remains');
    ok($snapshots->{'btrfs:101/vm-101-disk-0'}->{$checkpoint}, 'checkpoint stays in inventory');
};

subtest 'target must contain the checkpoint before acknowledging it' => sub {
    my $volids = [qw(btrfs:101/vm-101-disk-0 btrfs:101/vm-101-disk-1)];
    my $snapshots = {
        $volids->[0] => { checkpoint => {} },
        $volids->[1] => { checkpoint => {} },
    };

    PVE::Replication::verify_replication_snapshot($snapshots, $volids, 'checkpoint');

    delete $snapshots->{ $volids->[1] }->{checkpoint};
    my $ok = eval {
        PVE::Replication::verify_replication_snapshot($snapshots, $volids, 'checkpoint');
        1;
    };
    ok(!$ok, 'a missing checkpoint on any volume prevents acknowledgement');
    like($@, qr/required replication snapshot 'checkpoint' is missing on volume/);
};

subtest 'checkpoint advances only after every enabled target acknowledges' => sub {
    my $dir = tempdir(CLEANUP => 1);
    local $PVE::ReplicationState::state_path = "$dir/state.json";
    local $PVE::ReplicationState::state_lock = "$dir/state.lock";

    my $guest_helpers = Test::MockModule->new('PVE::GuestHelpers');
    $guest_helpers->mock(guest_migration_lock => sub { $_[2]->() });

    my $previous = { snapshot => 'old_checkpoint', generation => 10 };
    my $pending = { snapshot => 'new_checkpoint', generation => 20 };
    my $state = {
        'local/pve2' => { checkpoint_ack => 20 },
        'local/pve3' => { checkpoint_ack => 19 },
    };
    PVE::ReplicationState::write_vmid_job_states($state, 101);
    PVE::ReplicationState::write_vm_checkpoint(
        101,
        { committed => $previous, pending => $pending },
    );

    my @targets = qw(local/pve2 local/pve3);
    my $result = PVE::ReplicationState::commit_vm_checkpoint_if_complete(101, \@targets, 20);
    ok(!$result, 'one target behind the pending generation blocks advancement');
    is_deeply(
        PVE::ReplicationState::read_vm_checkpoint(101)->{pending},
        $pending,
        'pending checkpoint remains available to the lagging target',
    );

    $state->{'local/pve3'}->{checkpoint_ack} = 20;
    $state->{_checkpoint} = PVE::ReplicationState::read_vm_checkpoint(101);
    PVE::ReplicationState::write_vmid_job_states($state, 101);
    $result = PVE::ReplicationState::commit_vm_checkpoint_if_complete(101, \@targets, 20);

    is_deeply($result, { previous => $previous, current => $pending }, 'barrier commits together');
    is_deeply(
        PVE::ReplicationState::read_vm_checkpoint(101),
        { committed => $pending },
        'committed checkpoint replaces pending checkpoint',
    );
};

subtest 'checkpoint state survives replication target migration' => sub {
    my $checkpoint = { committed => { snapshot => 'shared', generation => 42 } };
    my $state = {
        101 => {
            'local/pve2' => { last_sync => 42 },
            _checkpoint => $checkpoint,
        },
    };

    my $transferred =
        PVE::ReplicationState::extract_vmid_tranfer_state($state, 101, 'pve2', 'pve1');

    is_deeply($transferred->{_checkpoint}, $checkpoint, 'VM checkpoint state remains VM-scoped');
    is_deeply($transferred->{'local/pve1'}, { last_sync => 42 }, 'target state moves as before');
};

done_testing();
