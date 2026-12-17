package PVE::Replication;

use warnings;
use strict;
use Data::Dumper;
use JSON;
use Time::HiRes qw(gettimeofday tv_interval);
use POSIX qw(strftime);

use PVE::Cmd qw(build_ssh_command);
use PVE::INotify;
use PVE::ProcFSTools;
use PVE::Tools;
use PVE::Cluster;
use PVE::DataCenterConfig;
use PVE::Storage;
use PVE::GuestHelpers;
use PVE::ReplicationConfig;
use PVE::ReplicationState;
use PVE::SSHInfo;

# regression tests should overwrite this
sub get_log_time {

    return strftime("%F %H:%M:%S", localtime);
}

sub checkpoint_snapshots {
    my ($checkpoint) = @_;

    $checkpoint //= {};

    my %snapshots = map {
        defined($_) && defined($_->{snapshot}) ? ($_->{snapshot} => 1) : ()
    } $checkpoint->{committed}, $checkpoint->{pending};

    return [sort keys %snapshots];
}

sub verify_replication_snapshot {
    my ($snapshots, $volids, $snapshot) = @_;

    for my $volid (@$volids) {
        die "required replication snapshot '$snapshot' is missing on volume '$volid'\n"
            if !$snapshots->{$volid} || !$snapshots->{$volid}->{$snapshot};
    }
}

# Find common base replication snapshot, available on local and remote side.
# Note: this also removes stale replication snapshots
sub find_common_replication_snapshot {
    my (
        $ssh_info,
        $jobid,
        $vmid,
        $storecfg,
        $volumes,
        $storeid_list,
        $last_sync,
        $guest_conf,
        $checkpoint,
        $logfunc,
    ) = @_;

    my $parent_snapname = $guest_conf->{parent};
    my $conf_snapshots = $guest_conf->{snapshots};

    my $last_sync_snapname = PVE::ReplicationState::replication_snapshot_name($jobid, $last_sync);

    my $protected_snapshots = checkpoint_snapshots($checkpoint);
    my $local_snapshots = prepare(
        $storecfg, $volumes, $jobid, $last_sync, $parent_snapname, $logfunc, $protected_snapshots,
    );

    # prepare remote side
    my $remote_snapshots = remote_prepare_local_job(
        $ssh_info,
        $jobid,
        $vmid,
        $volumes,
        $storeid_list,
        $last_sync,
        $parent_snapname,
        0,
        $logfunc,
        $protected_snapshots,
    );

    my $base_snapshots = {};
    my @missing_snapshots = ();

    foreach my $volid (@$volumes) {
        my $local_info = $local_snapshots->{$volid};
        my $remote_info = $remote_snapshots->{$volid};

        if (defined($local_info) && defined($remote_info)) {
            my $common_snapshot = sub {
                my ($snap) = @_;

                return 0 if !$local_info->{$snap} || !$remote_info->{$snap};

                # Check for ID if remote side supports it already.
                return $local_info->{$snap}->{id} eq $remote_info->{$snap}->{id}
                    if ref($remote_info->{$snap}) eq 'HASH';

                return 1;
            };

            if ($common_snapshot->($last_sync_snapname)) {
                $base_snapshots->{$volid} = $last_sync_snapname;
            } elsif (defined($parent_snapname) && $common_snapshot->($parent_snapname)) {
                $base_snapshots->{$volid} = $parent_snapname;
            } else {
                my $most_recent = [0, undef];
                for my $snapshot (keys $local_info->%*) {
                    next if !$common_snapshot->($snapshot);
                    next if !$conf_snapshots->{$snapshot} && !is_replication_snapshot($snapshot);

                    my $timestamp = $local_info->{$snapshot}->{timestamp};

                    $most_recent = [$timestamp, $snapshot] if $timestamp > $most_recent->[0];
                }

                if ($most_recent->[1]) {
                    $base_snapshots->{$volid} = $most_recent->[1];
                    next;
                }

                push @missing_snapshots, $volid if !defined($base_snapshots->{$volid});
            }
        }
    }

    if (scalar(@missing_snapshots) > 0) {
        # There exist volumes without common base snapshot on the remote side.
        # Trying to (do a full) sync won't work, so die early with a clean error.
        my $volume_string = join(',', @missing_snapshots);
        die "No common base snapshot on volume(s) $volume_string\nPlease remove the problematic "
            . "volume(s) from the replication target or delete and re-create the whole job $jobid\n";
    }

    return ($base_snapshots, $local_snapshots, $last_sync_snapname);
}

sub remote_prepare_local_job {
    my (
        $ssh_info,
        $jobid,
        $vmid,
        $volumes,
        $storeid_list,
        $last_sync,
        $parent_snapname,
        $force,
        $logfunc,
        $protected_snapshots,
    ) = @_;

    my $ssh_cmd = PVE::SSHInfo::ssh_info_to_command($ssh_info);
    my $cmd = ['pvesr', 'prepare-local-job', $jobid];
    push @$cmd, '--scan', join(',', @$storeid_list) if scalar(@$storeid_list);

    push @$cmd, '--last_sync', $last_sync;
    push @$cmd, '--parent_snapname', $parent_snapname
        if $parent_snapname;
    push @$cmd, '--force' if $force;
    push @$cmd, '--protected-snapshots', join(',', @$protected_snapshots)
        if $protected_snapshots && scalar(@$protected_snapshots);
    push @$cmd, '--';
    push @$cmd, @$volumes if scalar(@$volumes);

    my $remote_snapshots;

    my $parser = sub {
        my $line = shift;
        $remote_snapshots = JSON::decode_json($line);
    };

    my $logger = sub {
        my $line = shift;
        chomp $line;
        $logfunc->("(remote_prepare_local_job) $line");
    };

    PVE::Tools::run_command(
        build_ssh_command($ssh_cmd, $cmd),
        outfunc => $parser,
        errfunc => $logger,
    );

    die "prepare remote node failed - no result\n"
        if !defined($remote_snapshots);

    return $remote_snapshots;
}

sub remote_finalize_local_job {
    my (
        $ssh_info, $jobid, $vmid, $volumes, $last_sync, $logfunc, $protected_snapshots,
        $required_snapshot,
    ) = @_;

    my $ssh_cmd = PVE::SSHInfo::ssh_info_to_command($ssh_info);
    my $cmd = ['pvesr', 'finalize-local-job', $jobid, '--last_sync', $last_sync];
    push @$cmd, '--protected-snapshots', join(',', @$protected_snapshots)
        if $protected_snapshots && scalar(@$protected_snapshots);
    push @$cmd, '--required-snapshot', $required_snapshot if defined($required_snapshot);
    push @$cmd, '--', @$volumes;

    my $logger = sub {
        my $line = shift;
        chomp $line;
        $logfunc->("(remote_finalize_local_job) $line");
    };

    PVE::Tools::run_command(
        build_ssh_command($ssh_cmd, $cmd),
        outfunc => $logger,
        errfunc => $logger,
    );
}

# Finds all local snapshots and removes replication snapshots not matching $last_sync after checking
# that it is present. Use last_sync=0 (or undef) to prevent removal (useful if VM was stolen). Use
# last_sync=1 to remove all replication snapshots (limited to job if specified), except protected ones.
sub prepare {
    my ($storecfg, $volids, $jobid, $last_sync, $parent_snapname, $logfunc, $protected_snapshots) =
        @_;

    $last_sync //= 0;
    my %protected = map { $_ => 1 } @{ $protected_snapshots // [] };

    my ($prefix, $snapname);

    if (defined($jobid)) {
        ($prefix, $snapname) = PVE::ReplicationState::replication_snapshot_name($jobid, $last_sync);
    } else {
        $prefix = '__replicate_';
    }

    my $local_snapshots = {};
    my $cleaned_replicated_volumes = {};
    foreach my $volid (@$volids) {
        $local_snapshots->{$volid} = {};

        my $info = PVE::Storage::volume_snapshot_info($storecfg, $volid);

        my $removal_ok = !defined($snapname) || $info->{$snapname};
        $removal_ok = 0 if $last_sync == 0; # last_sync=0 if the VM was stolen, don't remove!
        $removal_ok = 1 if $last_sync == 1; # last_sync=1 is a special value used to remove all

        # check if it's a replication snapshot with the same $prefix but not the $last_sync one
        my $potentially_stale = sub {
            my ($snap) = @_;

            return 0 if defined($snapname) && $snap eq $snapname;
            return 0 if defined($parent_snapname) && $snap eq $parent_snapname;
            return 0 if $protected{$snap};
            return $snap =~ m/^\Q$prefix\E/;
        };

        $logfunc->("expected snapshot $snapname not present for $volid, not removing others")
            if !$removal_ok && $last_sync > 1 && grep { $potentially_stale->($_) } keys $info->%*;

        for my $snap (keys $info->%*) {
            if ($potentially_stale->($snap) && $removal_ok) {
                $logfunc->("delete stale replication snapshot '$snap' on $volid");
                eval {
                    PVE::Storage::volume_snapshot_delete($storecfg, $volid, $snap);
                    $cleaned_replicated_volumes->{$volid} = 1;
                };

                # If deleting the snapshot fails, we can not be sure if it was due to an error or a timeout.
                # The likelihood that the delete has worked out is high at a timeout.
                # If it really fails, it will try to remove on the next run.
                if (my $err = $@) {
                    # warn is for syslog/journal.
                    warn $err;

                    # logfunc will written in replication log.
                    $logfunc->("delete stale replication snapshot error: $err");
                }
            } else {
                $local_snapshots->{$volid}->{$snap} = $info->{$snap};
            }
        }
    }

    return wantarray ? ($local_snapshots, $cleaned_replicated_volumes) : $local_snapshots;
}

sub btrfs_replication_snapshot_plan {
    my ($snapshot_info, $base_snapshot, $sync_snapname, $guest_snapshots, $checkpoint) = @_;

    my %wanted;
    for my $snapshot (@$guest_snapshots) {
        $wanted{$snapshot} = 1 if $snapshot_info->{$snapshot};
    }
    for my $snapshot (@{ checkpoint_snapshots($checkpoint) }) {
        $wanted{$snapshot} = 1 if $snapshot_info->{$snapshot};
    }
    $wanted{$base_snapshot} = 1 if defined($base_snapshot) && $snapshot_info->{$base_snapshot};
    $wanted{$sync_snapname} = 1 if $snapshot_info->{$sync_snapname};

    die "source snapshot '$sync_snapname' is missing\n" if !$snapshot_info->{$sync_snapname};

    my $base_id;
    if (defined($base_snapshot)) {
        my $base_info = $snapshot_info->{$base_snapshot};
        die "base snapshot '$base_snapshot' is missing\n" if !$base_info;
        $base_id = $base_info->{subvolume_id};
        die "base snapshot '$base_snapshot' has no BTRFS subvolume ID\n"
            if !defined($base_id);
    }

    my @snapshots = sort {
        ($snapshot_info->{$a}->{subvolume_id} // 0)
            <=> ($snapshot_info->{$b}->{subvolume_id} // 0)
            || $a cmp $b
    } grep {
        !defined($base_id) || ($snapshot_info->{$_}->{subvolume_id} // 0) > $base_id
    } keys %wanted;

    return (\@snapshots, [sort keys %wanted]);
}

sub replicate_volume {
    my (
        $ssh_info, $storecfg, $volid, $base_snapshot, $sync_snapname, $rate, $insecure,
        $guest_snapshots, $checkpoint, $logfunc,
    ) = @_;

    my ($storeid, $volname) = PVE::Storage::parse_volume_id($volid);

    my $ratelimit_bps = $rate ? int(1000000 * $rate) : undef;

    my $scfg = PVE::Storage::storage_config($storecfg, $storeid);
    if ($scfg->{type} eq 'btrfs') {
        my $snapshot_info = PVE::Storage::volume_snapshot_info($storecfg, $volid);
        my ($snapshots, $source_snapshots) = btrfs_replication_snapshot_plan(
            $snapshot_info, $base_snapshot, $sync_snapname, $guest_snapshots, $checkpoint,
        );

        my $transfer_base = $base_snapshot;
        for my $snapshot (@$snapshots) {
            $logfunc->(
                "BTRFS snapshot sync '$volid' ("
                    . (defined($transfer_base) ? "$transfer_base => " : 'full => ')
                    . "$snapshot)",
            );
            my $opts = {
                target_volname => $volname,
                base_snapshot => $transfer_base,
                snapshot => $snapshot,
                ratelimit_bps => $ratelimit_bps,
                insecure => $insecure,
                source_snapshots => $source_snapshots,
            };
            PVE::Storage::storage_migrate($storecfg, $volid, $ssh_info, $storeid, $opts, $logfunc);
            $transfer_base = $snapshot;
        }

        return;
    }

    my $opts = {
        'target_volname' => $volname,
        'base_snapshot' => $base_snapshot,
        'snapshot' => $sync_snapname,
        'ratelimit_bps' => $ratelimit_bps,
        'insecure' => $insecure,
        'with_snapshots' => 1,
    };

    PVE::Storage::storage_migrate($storecfg, $volid, $ssh_info, $storeid, $opts, $logfunc);
}

sub replicate {
    my ($guest_class, $jobcfg, $state, $start_time, $logfunc) = @_;

    my $local_node = PVE::INotify::nodename();

    die "not implemented - internal error" if $jobcfg->{type} ne 'local';

    my $dc_conf = PVE::Cluster::cfs_read_file('datacenter.cfg');

    my $replication_network;
    my $migration_type = 'secure';
    if (my $rc = $dc_conf->{replication}) {
        $replication_network = $rc->{network};
        $migration_type = $rc->{type} if defined($rc->{type});
    } elsif (my $mc = $dc_conf->{migration}) {
        $replication_network = $mc->{network};
        $migration_type = $mc->{type} if defined($mc->{type});
    }

    my $jobid = $jobcfg->{id};
    my $storecfg = PVE::Storage::config();
    my $last_sync = $state->{last_sync};

    die "start time before last sync ($start_time <= $last_sync) - abort sync\n"
        if $start_time <= $last_sync;

    my $vmid = $jobcfg->{guest};

    my $conf = $guest_class->load_config($vmid);

    my $running = $guest_class->__snapshot_check_running($vmid, $conf);
    my $freezefs = 1;

    if ($jobcfg->{'skip-freeze-fs'}) {
        if ($running) {
            $logfunc->("replication job configured with 'skip-freeze-fs' enabled, not freezing"
                . " guest filesystems");
        }
        $freezefs = 0;
    } else {
        # We check __snapshot_check_freeze_needed after checking skip-freeze-fs to avoid logging
        # messages produced by the former, since the job setting takes precedence.
        my ($_running, $freeze_needed) =
            $guest_class->__snapshot_check_freeze_needed($vmid, $conf, 0);
        $freezefs = $freeze_needed;
    }

    my $volumes = $guest_class->get_replicatable_volumes(
        $storecfg,
        $vmid,
        $conf,
        defined($jobcfg->{remove_job}),
    );

    my $sorted_volids = [sort keys %$volumes];

    $running //= 0; # to avoid undef warnings from logfunc

    my $guest_name = $guest_class->guest_type() . ' ' . $vmid;

    $logfunc->("guest => $guest_name, running => $running");
    $logfunc->("volumes => " . join(',', @$sorted_volids));

    # filter out left-over non-existing/removed storages - avoids error on target
    $state->{storeid_list} = [grep { $storecfg->{ids}->{$_} } $state->{storeid_list}->@*];

    if (my $remove_job = $jobcfg->{remove_job}) {

        $logfunc->("start job removal - mode '${remove_job}'");

        if ($remove_job eq 'full' && $jobcfg->{target} ne $local_node) {
            # remove all remote volumes
            my @store_list = map { (PVE::Storage::parse_volume_id($_))[0] } @$sorted_volids;
            push @store_list, @{ $state->{storeid_list} };

            my %hash = map { $_ => 1 } @store_list;

            my $ssh_info = PVE::SSHInfo::get_ssh_info($jobcfg->{target});
            remote_prepare_local_job(
                $ssh_info,
                $jobid,
                $vmid,
                [],
                [keys %hash],
                1,
                undef,
                1,
                $logfunc,
            );

        }
        my $checkpoint = PVE::ReplicationState::read_vm_checkpoint($vmid);
        my ($prefix) = PVE::ReplicationState::replication_snapshot_name($jobid, 0);
        for my $key (qw(committed pending)) {
            delete $checkpoint->{$key}
                if $checkpoint->{$key}
                && $checkpoint->{$key}->{snapshot} =~ m/^\Q$prefix\E/;
        }
        PVE::ReplicationState::write_vm_checkpoint($vmid, $checkpoint);

        # remove all local replication snapshots (lastsync => 0)
        prepare($storecfg, $sorted_volids, $jobid, 1, undef, $logfunc);

        PVE::ReplicationConfig::delete_job($jobid); # update config
        $logfunc->("job removed");

        return undef;
    }

    my $ssh_info = PVE::SSHInfo::get_ssh_info($jobcfg->{target}, $replication_network);

    my $checkpoint = PVE::ReplicationState::read_vm_checkpoint($vmid);
    my ($base_snapshots, $local_snapshots, $last_sync_snapname) = find_common_replication_snapshot(
        $ssh_info,
        $jobid,
        $vmid,
        $storecfg,
        $sorted_volids,
        $state->{storeid_list},
        $last_sync,
        $conf,
        $checkpoint,
        $logfunc,
    );

    my $storeid_hash = {};
    foreach my $volid (@$sorted_volids) {
        my ($storeid) = PVE::Storage::parse_volume_id($volid);
        $storeid_hash->{$storeid} = 1;
    }
    $state->{storeid_list} = [sort keys %$storeid_hash];

    # freeze filesystem for data consistency
    if ($freezefs) {
        $logfunc->("freeze guest filesystem");
        $guest_class->__snapshot_freeze($vmid, 0);
    }

    # make snapshot of all volumes
    my $sync_snapname = PVE::ReplicationState::replication_snapshot_name($jobid, $start_time);

    my $replicate_snapshots = {};
    eval {
        foreach my $volid (@$sorted_volids) {
            $logfunc->("create snapshot '${sync_snapname}' on $volid");
            PVE::Storage::volume_snapshot($storecfg, $volid, $sync_snapname);
            $replicate_snapshots->{$volid}->{$sync_snapname} = 1;
        }
    };
    my $err = $@;

    # thaw immediately
    if ($freezefs) {
        $logfunc->("thaw guest filesystem");
        $guest_class->__snapshot_freeze($vmid, 1);
    }

    my %protected;
    my $cleanup_local_snapshots = sub {
        my ($volid_hash, $snapname, $force) = @_;
        foreach my $volid (sort keys %$volid_hash) {
            next if !$volid_hash->{$volid}->{$snapname};
            next if !$force && $protected{$snapname};
            $logfunc->("delete previous replication snapshot '$snapname' on $volid");
            eval { PVE::Storage::volume_snapshot_delete($storecfg, $volid, $snapname); };
            warn $@ if $@;
        }
    };

    if ($err) {
        $cleanup_local_snapshots->($replicate_snapshots, $sync_snapname, 1); # try to cleanup
        die $err;
    }

    my $checkpoint_created = 0;
    my $pending_valid = $checkpoint->{pending} ? 1 : 0;
    if ($pending_valid) {
        for my $volid (@$sorted_volids) {
            my $info = PVE::Storage::volume_snapshot_info($storecfg, $volid);
            $pending_valid = 0 if !$info->{ $checkpoint->{pending}->{snapshot} };
        }
    }
    if (!$pending_valid) {
        my $generation = int($start_time);
        for my $existing ($checkpoint->{committed}, $checkpoint->{pending}) {
            next if !$existing || !defined($existing->{generation});
            $generation = $existing->{generation} + 1
                if $existing->{generation} >= $generation;
        }
        $checkpoint->{pending} = {
            snapshot => $sync_snapname,
            generation => $generation,
        };
        eval { PVE::ReplicationState::write_vm_checkpoint($vmid, $checkpoint); };
        if (my $checkpoint_err = $@) {
            $cleanup_local_snapshots->($replicate_snapshots, $sync_snapname, 1);
            die $checkpoint_err;
        }
        $checkpoint_created = 1;
        $logfunc->("created pending shared checkpoint '$sync_snapname' generation $generation");
    }

    %protected = map { $_ => 1 } @{ checkpoint_snapshots($checkpoint) };
    my @guest_snapshots = keys %{ $conf->{snapshots} // {} };
    push @guest_snapshots, $conf->{parent} if defined($conf->{parent});

    eval {

        my $rate = $jobcfg->{rate};
        my $insecure = $migration_type eq 'insecure';

        my $extra_log = $replication_network ? " over ${replication_network}" : '';
        $logfunc->("using $migration_type transmission${extra_log}, rate limit: "
            . ($rate ? "$rate MByte/s" : "none"));

        foreach my $volid (@$sorted_volids) {
            my $base_snapname;

            if (defined($base_snapname = $base_snapshots->{$volid})) {
                $logfunc->("incremental sync '$volid' ($base_snapname => $sync_snapname)");
            } else {
                $logfunc->("full sync '$volid' ($sync_snapname)");
            }

            replicate_volume(
                $ssh_info,
                $storecfg,
                $volid,
                $base_snapname,
                $sync_snapname,
                $rate,
                $insecure,
                \@guest_snapshots,
                $checkpoint,
                $logfunc,
            );
        }
    };

    if ($err = $@) {
        $cleanup_local_snapshots->($replicate_snapshots, $sync_snapname, 1); # try to cleanup
        if ($checkpoint_created) {
            delete $checkpoint->{pending};
            PVE::ReplicationState::write_vm_checkpoint($vmid, $checkpoint);
        }
        # we do not cleanup the remote side here - this is done in
        # next run of prepare_local_job
        die $err;
    }

    my $pending = $checkpoint->{pending};

    remote_finalize_local_job(
        $ssh_info,
        $jobid,
        $vmid,
        $sorted_volids,
        $start_time,
        $logfunc,
        [sort keys %protected],
        $pending->{snapshot},
    );

    PVE::ReplicationState::record_checkpoint_ack($jobcfg, $state, $pending->{generation});
    $logfunc->("target acknowledged shared checkpoint generation $pending->{generation}");

    # Ensure that new sync is recorded before removing old replication snapshots.
    PVE::ReplicationState::record_sync_end($jobcfg, $state, $start_time);

    # remove old snapshots because they are no longer needed
    $cleanup_local_snapshots->($local_snapshots, $last_sync_snapname);

    my $replication_cfg = PVE::ReplicationConfig->new();
    my @target_ids = map {
        my $target_job = $_;
        my $target_plugin = PVE::ReplicationConfig->lookup($target_job->{type});
        $target_plugin->get_unique_target_id($target_job);
    } grep {
        $_->{guest} == $vmid
            && $_->{type} eq 'local'
            && !$_->{disable}
            && !$_->{remove_job}
            && $_->{target} ne $local_node
    } values %{ $replication_cfg->{ids} };

    my $commit = PVE::ReplicationState::commit_vm_checkpoint_if_complete(
        $vmid,
        \@target_ids,
        $pending->{generation},
    );
    $logfunc->("shared checkpoint '" . $commit->{current}->{snapshot} . "' committed") if $commit;
    if ($commit && $commit->{previous}) {
        my $old_snapshot = $commit->{previous}->{snapshot};
        my $stateobj = PVE::ReplicationState::read_state();
        my $inactive_job_uses_snapshot = 0;
        for my $target_jobid (keys %{ $replication_cfg->{ids} }) {
            my $target_job = $replication_cfg->{ids}->{$target_jobid};
            next if $target_job->{guest} != $vmid || $target_job->{type} ne 'local';
            next if !$target_job->{disable} && !$target_job->{remove_job};
            my $target_plugin = PVE::ReplicationConfig->lookup($target_job->{type});
            my $target_id = $target_plugin->get_unique_target_id($target_job);
            my $target_state = $stateobj->{$vmid} ? $stateobj->{$vmid}->{$target_id} : undef;
            next if !$target_state || !$target_state->{last_sync};
            my $target_snapshot = PVE::ReplicationState::replication_snapshot_name(
                $target_jobid, $target_state->{last_sync},
            );
            $inactive_job_uses_snapshot = 1 if $target_snapshot eq $old_snapshot;
        }

        if (!$inactive_job_uses_snapshot) {
            for my $volid (@$sorted_volids) {
                my $info = PVE::Storage::volume_snapshot_info($storecfg, $volid);
                next if !$info->{$old_snapshot};
                eval { PVE::Storage::volume_snapshot_delete($storecfg, $volid, $old_snapshot); };
                if (my $delete_err = $@) {
                    warn $delete_err;
                    $logfunc->("delete obsolete checkpoint '$old_snapshot' error: $delete_err");
                }
            }
        } else {
            $logfunc->("keeping old checkpoint '$old_snapshot' for a disabled target");
        }
    }

    return $volumes;
}

my $run_replication_nolock = sub {
    my ($guest_class, $jobcfg, $iteration, $start_time, $logfunc, $verbose) = @_;

    my $jobid = $jobcfg->{id};

    my $volumes;

    # we normally write errors into the state file,
    # but we also catch unexpected errors and log them to syslog
    # (for examply when there are problems writing the state file)

    my $state = PVE::ReplicationState::read_job_state($jobcfg);

    PVE::ReplicationState::record_job_start($jobcfg, $state, $start_time, $iteration);

    my $t0 = [gettimeofday];

    mkdir $PVE::ReplicationState::replicate_logdir;
    my $logfile = PVE::ReplicationState::job_logfile_name($jobid);
    open(my $logfd, '>', $logfile)
        || die "unable to open replication log '$logfile' - $!\n";

    my $logfunc_wrapper = sub {
        my ($msg) = @_;

        my $ctime = get_log_time();
        print $logfd "$ctime $jobid: $msg\n";
        if ($logfunc) {
            if ($verbose) {
                $logfunc->("$ctime $jobid: $msg");
            } else {
                $logfunc->($msg);
            }
        }
    };

    $logfunc_wrapper->("start replication job");

    eval { $volumes = replicate($guest_class, $jobcfg, $state, $start_time, $logfunc_wrapper); };
    my $err = $@;

    if ($err) {
        my $msg = "end replication job with error: $err";
        chomp $msg;
        $logfunc_wrapper->($msg);
    } else {
        $logfunc_wrapper->("end replication job");
    }

    PVE::ReplicationState::record_job_end($jobcfg, $state, $start_time, tv_interval($t0), $err);

    close($logfd);

    die $err if $err;

    return $volumes;
};

sub run_replication {
    my ($guest_class, $jobcfg, $iteration, $start_time, $logfunc, $verbose) = @_;

    my $volumes;

    my $timeout = 2; # do not wait too long - we repeat periodically anyways
    $volumes = PVE::GuestHelpers::guest_migration_lock(
        $jobcfg->{guest},
        $timeout,
        $run_replication_nolock,
        $guest_class,
        $jobcfg,
        $iteration,
        $start_time,
        $logfunc,
        $verbose,
    );

    return $volumes;
}

sub is_replication_snapshot {
    my ($snapshot_name, $jobid) = @_;

    if (defined($jobid)) {
        return $snapshot_name =~ m/^__replicate_\Q$jobid\E/ ? 1 : 0;
    }

    return $snapshot_name =~ m/^__replicate_/ ? 1 : 0;
}

1;
