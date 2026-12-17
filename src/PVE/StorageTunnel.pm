package PVE::StorageTunnel;

use strict;
use warnings;

use Digest::SHA qw(sha256_hex);
use IO::Socket::UNIX;
use POSIX qw(WNOHANG);
use Socket qw(SOCK_STREAM);
use Time::HiRes;

use PVE::JSONSchema;
use PVE::Storage;
use PVE::Storage::Common; # for pve-storage-image-format standard option
use PVE::Tools;
use PVE::Tunnel;

sub btrfs_migration_snapshot_plan {
    my ($snapshot_info) = @_;

    for my $snapshot (keys $snapshot_info->%*) {
        die "BTRFS snapshot '$snapshot' has no subvolume ID\n"
            if !defined($snapshot_info->{$snapshot}->{subvolume_id});
    }

    return [] if !keys $snapshot_info->%*;

    my @snapshots = sort {
        $snapshot_info->{$a}->{subvolume_id} <=> $snapshot_info->{$b}->{subvolume_id}
            || $a cmp $b
    } keys $snapshot_info->%*;
    push @snapshots, '__migration__';

    my $base_snapshot;
    my @plan;
    for my $snapshot (@snapshots) {
        push @plan, { snapshot => $snapshot, base_snapshot => $base_snapshot };
        $base_snapshot = $snapshot;
    }

    return \@plan;
}

sub storage_migrate {
    my ($tunnel, $storecfg, $volid, $local_vmid, $remote_vmid, $opts, $log) = @_;

    my $targetsid = $opts->{targetsid};
    my $bwlimit = $opts->{bwlimit};

    # JSONSchema and get_bandwidth_limit use kbps - storage_migrate bps
    $bwlimit = $bwlimit * 1024 if defined($bwlimit);

    # adapt volume name for import call
    my ($sid, undef) = PVE::Storage::parse_volume_id($volid);
    my (undef, $name, $owner, undef, undef, undef, $format) =
        PVE::Storage::parse_volname($storecfg, $volid);
    my $scfg = PVE::Storage::storage_config($storecfg, $sid);
    my $target_scfg = PVE::Storage::storage_config($storecfg, $targetsid);
    PVE::Storage::activate_volumes($storecfg, [$volid]);

    die "failed to determine owner of volume '$volid'\n" if !defined($owner);
    $log->('warn', "volume '$volid' owner by VM/CT '$owner', not '$local_vmid'\n")
        if $owner != $local_vmid;

    if ($owner != $remote_vmid) {
        $name =~ s/-$owner-/-$remote_vmid-/g;
        $name =~ s/^$owner\///; # re-added on target if dir-based storage
    }

    my $with_snapshots = $opts->{snapshots} ? 1 : 0;
    my $migration_snapshot =
        PVE::Storage::storage_migrate_snapshot($storecfg, $sid, $with_snapshots);
    my $source_snapshots;
    if (
        $scfg->{type} eq 'btrfs'
        && $target_scfg->{type} eq 'btrfs'
        && $migration_snapshot
        && ($format eq 'raw' || $format eq 'subvol')
    ) {
        my $snapshot_info = PVE::Storage::volume_snapshot_info($storecfg, $volid);
        $source_snapshots = [sort keys $snapshot_info->%*];
        push $source_snapshots->@*, '__migration__';
    }

    my $transfer = sub {
        my ($snapshot, $base_snapshot, $is_migration_snapshot, $transfer_with_snapshots, $index) = @_;

        my @export_formats = PVE::Storage::volume_export_formats(
            $storecfg, $volid, $snapshot, $base_snapshot, $transfer_with_snapshots,
        );
        die "no export formats for '$volid' - check storage plugin support!\n"
            if !@export_formats;

        my $disk_import_opts = {
            format => $format,
            storage => $targetsid,
            migration_snapshot => $is_migration_snapshot ? 1 : 0,
            with_snapshots => $transfer_with_snapshots,
            allow_rename => !$opts->{is_vmstate} && !defined($base_snapshot),
            export_formats => join(",", @export_formats),
            volname => $name,
        };
        $disk_import_opts->{snapshot} = $snapshot if defined($snapshot);
        $disk_import_opts->{base_snapshot} = $base_snapshot if defined($base_snapshot);
        $disk_import_opts->{source_snapshots} = $source_snapshots if defined($source_snapshots);

        my $res = PVE::Tunnel::write_tunnel($tunnel, 600, 'disk-import', $disk_import_opts);
        my $local = "/run/pve/$local_vmid.storage." . sha256_hex("$volid.$index");
        PVE::Tunnel::forward_unix_socket($tunnel, $local, $res->{socket});
        my $socket = IO::Socket::UNIX->new(Peer => $local, Type => SOCK_STREAM())
            or die "failed to connect to websocket tunnel at $local\n";
        # we won't be reading from the socket
        shutdown($socket, 0);

        my $disk_export_opts = {
            snapshot => $snapshot,
            base_snapshot => $base_snapshot,
            migration_snapshot => $is_migration_snapshot,
            with_snapshots => $transfer_with_snapshots,
            ratelimit_bps => $bwlimit,
            cmd => {
                output => '>&' . fileno($socket),
            },
        };

        eval {
            PVE::Storage::volume_export_start(
                $storecfg,
                $volid,
                $res->{format},
                sub { $log->('info', shift) },
                $disk_export_opts,
            );
        };
        my $send_error = $@;
        warn "$send_error\n" if $send_error;

        # don't close the connection entirely otherwise the receiving end may lose buffered data
        shutdown($socket, 1);

        my $new_volid;
        while ($res = PVE::Tunnel::write_tunnel($tunnel, 60, 'query-disk-import')) {
            if ($res->{status} eq 'pending') {
                if (my $msg = $res->{msg}) {
                    $log->('info', "disk-import: $msg\n");
                } else {
                    $log->('info', "waiting for disk import to finish..\n");
                }
            } elsif ($res->{status} eq 'complete') {
                $new_volid = $res->{volid};
                last;
            } else {
                $log->('err', "unknown query-disk-import result: $res->{status}\n");
                last;
            }
            sleep(1);
        }

        close($socket);
        if ($is_migration_snapshot) {
            eval { PVE::Storage::volume_snapshot_delete($storecfg, $volid, $snapshot, 0) };
            warn "could not remove source snapshot: $@\n" if $@;
        }
        die $send_error if $send_error;
        die "disk import failed - see log above\n" if !$new_volid;

        my (undef, $new_name) = PVE::Storage::parse_volume_id($new_volid);
        $name = $new_name;
        return $new_volid;
    };

    if (
        $scfg->{type} eq 'btrfs'
        && $target_scfg->{type} eq 'btrfs'
        && $migration_snapshot
        && ($format eq 'raw' || $format eq 'subvol')
    ) {
        my $snapshot_info = PVE::Storage::volume_snapshot_info($storecfg, $volid);
        my $snapshots = btrfs_migration_snapshot_plan($snapshot_info);
        if (@$snapshots) {
            my $new_volid;
            my $index = 0;
            for my $snapshot_transfer (@$snapshots) {
                my $snapshot = $snapshot_transfer->{snapshot};
                my $base_snapshot = $snapshot_transfer->{base_snapshot};
                $log->(
                    'info',
                    "BTRFS migration snapshot sync '$volid' ("
                        . (defined($base_snapshot) ? "$base_snapshot => " : 'full => ')
                        . "$snapshot)",
                );
                $new_volid = $transfer->(
                    $snapshot,
                    $base_snapshot,
                    $snapshot eq '__migration__',
                    0,
                    ++$index,
                );
            }
            return $new_volid;
        }
    }

    my $snapshot = $migration_snapshot ? '__migration__' : undef;
    $with_snapshots = 1 if $migration_snapshot;
    return $transfer->($snapshot, undef, $migration_snapshot, $with_snapshots, 1);
}

our $cmd_schema = {
    bwlimit => {
        storages => {
            type => 'array',
            members => {
                type => 'string',
                format => 'pve-storage-id',
            },
            description => "Storage for which bwlimit is queried",
        },
        bwlimit => {
            description => "Override I/O bandwidth limit (in KiB/s).",
            optional => 1,
            type => 'integer',
            minimum => '0',
        },
        operation => {
            description =>
                'Operation for which bwlimit is queried ("restore", "migration", "clone", "move")',
            type => 'string',
            default => 'migration',
            optional => 1,
        },
    },
    'disk-import' => {
        volname => {
            type => 'string',
            description => 'volume name to use as preferred target volume name',
        },
        format => PVE::JSONSchema::get_standard_option(
            'pve-storage-image-format',
            {
                description => 'preferred format for the target volume',
            },
        ),
        export_formats => {
            type => 'string',
            description => 'list of supported export formats',
        },
        storage => {
            type => 'string',
            format => 'pve-storage-id',
        },
        snapshot => {
            description => "The current-state snapshot if the stream contains snapshots",
            type => 'string',
            pattern => qr/[a-z0-9_\-]{1,40}/i,
            optional => 1,
        },
        base_snapshot => {
            description => "Base snapshot for an incremental BTRFS stream",
            type => 'string',
            pattern => qr/[a-z0-9_\-]{1,40}/i,
            maxLength => 40,
            optional => 1,
        },
        migration_snapshot => {
            type => 'boolean',
            optional => 1,
            description =>
                '`snapshot` was created for migration and will be removed after import',
        },
        with_snapshots => {
            description => 'Whether the stream includes intermediate snapshots',
            type => 'boolean',
            optional => 1,
            default => 0,
        },
        source_snapshots => {
            description => 'Snapshot inventory of the source volume',
            type => 'array',
            items => {
                type => 'string',
                pattern => qr/[a-z0-9_\-]{1,40}/i,
            },
            optional => 1,
        },
        allow_rename => {
            description => "Choose a new volume ID if the requested "
                . "volume ID already exists, instead of throwing an error.",
            type => 'boolean',
            optional => 1,
            default => 0,
        },
    },
    'query-disk-import' => {},
};

sub handle_disk_import {
    my ($state, $params) = @_;

    # no autovivification, callers take an existing entry as a running import
    if (my $import = $state->{disk_import}) {
        die "disk import already running as PID '$import->{pid}'\n" if $import->{pid};
    }

    my $storage = delete $params->{storage};
    my $format = delete $params->{format};
    my $volname = delete $params->{volname};

    my $import = PVE::Storage::volume_import_start(
        $state->{storecfg}, $storage, $volname, $format, $state->{vmid}, $params,
    );

    my $socket = $import->{socket};
    $format = delete $import->{format};

    $state->{sockets}->{$socket} = 1;
    $state->{disk_import} = $import;

    chown $state->{socket_uid}, -1, $socket;

    return {
        socket => $socket,
        format => $format,
    };
}

sub handle_query_disk_import {
    my ($state, $params) = @_;

    # one reference throughout, so that nothing creates the entry again after removing it
    my $import = $state->{disk_import};
    die "no disk import running\n" if !$import || !$import->{pid};

    my $pattern = PVE::Storage::volume_imported_message(undef, 1);

    my $read_output = sub {
        my ($timeout) = @_;

        my $line;

        eval {
            my $fh = $import->{fh};
            PVE::Tools::run_with_timeout($timeout, sub { $line = <$fh>; });
            print "disk-import: $line\n" if $line;
        };

        return $line;
    };

    my $result = $read_output->(5);

    # attempted read empty or timeout, and process has exited already
    if (!$result && waitpid($import->{pid}, WNOHANG)) {
        my $msg = '';

        # read any missed output
        while (my $line = $read_output->(1)) {
            if ($line =~ $pattern) {
                $result = $line;
            } else {
                $msg .= "$line\n";
            }
        }

        my $unix = $import->{socket};
        unlink $unix or $!{ENOENT} or warn "failed to unlink disk import socket – $!\n";
        delete $state->{sockets}->{$unix};
        delete $state->{disk_import};

        if (!$result) {
            $msg = "import process failed\n" if !$msg;
            return {
                status => "error",
                msg => $msg,
            };
        }
    }

    if ($result && $result =~ $pattern) {
        my $volid = $1;
        waitpid($import->{pid}, 0);

        my $unix = $import->{socket};
        unlink $unix or $!{ENOENT} or warn "failed to unlink disk import socket – $!\n";
        delete $state->{sockets}->{$unix};
        delete $state->{disk_import};
        $state->{cleanup}->{volumes}->{$volid} = 1;

        my $cfg = PVE::Storage::config();
        my ($storage, $volume) = PVE::Storage::parse_volume_id($volid);
        my $scfg = PVE::Storage::storage_config($cfg, $storage);
        # check imported image for bad references
        if ($scfg->{path}) {
            my $path = PVE::Storage::path($cfg, $volid);
            my $format = (PVE::Storage::parse_volname($cfg, $volid))[6];
            PVE::Storage::file_size_info($path, undef, $format, 1);
        }

        return {
            status => "complete",
            volid => $volid,
        };
    } else {
        return {
            status => "pending",
            msg => $result,
        };
    }
}

# Waits up to $timeout seconds, 60 by default, for the disk import of the tunnel state $state to end
# and collects it with handle_query_disk_import, which records its volume for the cleanup. Stops
# waiting if a query fails. Dies if the import still runs then.
sub wait_for_disk_import {
    my ($state, $timeout) = @_;

    my $deadline = Time::HiRes::time() + ($timeout // 60);
    while ($state->{disk_import} && Time::HiRes::time() < $deadline) {
        eval { handle_query_disk_import($state, {}) };
        if (my $err = $@) {
            warn $err;
            last;
        }
        # a query returns at once while an import that closed its output has not exited yet
        Time::HiRes::usleep(100_000) if $state->{disk_import};
    }
    die "a volume transfer is still running\n" if $state->{disk_import};

    return;
}

sub handle_bwlimit {
    my ($params) = @_;

    my $op = $params->{operation} // "migration";
    my $storages = $params->{storages};
    my $override = $params->{bwlimit};

    return { bwlimit => PVE::Storage::get_bandwidth_limit($op, $storages, $override) };
}
