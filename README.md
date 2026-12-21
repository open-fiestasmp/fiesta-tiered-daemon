# Fiesta Tiered Daemon

This is an isolated prototype for moving whole Minecraft region bundles between storage tiers while stock Paper keeps using normal region-file paths.

The dedicated remote volume can be checked independently. The runtime is not
connected to a live world. Do not mount it over a world or enable eviction
without a reviewed rollout and recovery plan.

## Dedicated offload volume

The remote config may specify `quota_volume_image` and
`quota_driver_sha256` together. The image must be named `volume.ext4`, have
exactly the configured Tier 2 limit in bytes, and be owned privately by the
SSH account. The Tier 2 root must be `mount/regions` next to the image. The
volume is mounted by the account's `fiesta-tier-volume.service` using a pinned
`fuse2fs` executable named `fuse2fs` beside the image.

The checker verifies the image, driver, running service, mount and usable
space over pinned SSH. A configured image never falls back to a shared
filesystem quota. The store retains the host free-space reserve and flushes
the published object and image before allowing local removal. This cap covers
the dedicated offload volume only. Proxy, queue, backups and other files
outside it remain separate. Host snapshots and filesystem copy-on-write can
consume additional physical space. The image does not protect against host
disk failure.

The volume uses userspace ext4. Keep independent backups and run `e2fsck` on
the unmounted image after an unclean shutdown. Never run filesystem repair
against a mounted image. A failed mount or quota check must leave offload
disabled. Use a single managed runtime and exclude other writers before any
pilot. Test crashes and network outages with disposable data before enabling
production eviction.

## Current code

- `internal/regionfs` exposes marked remote files through FUSE and restores their full bundle before opening or unlinking a remote-only file. Remote markers take precedence over partial local copies, file operations for one region are serialized, and a successful unlink syncs the containing directory. A failed restore blocks that region until the bundle is verified and every remote marker is cleared. `internal/startup` wraps a catalog so transfer reconciliation runs before its mount preflight.
- `internal/index` stores region state in SQLite WAL mode. It tracks raw and stored hashes separately, records transfer phases and retained remote copies, and rejects invalid state changes. `transfer.Retirer` can remove a retained Tier 2 copy only after checking the local bundle under held safety barriers.
- `internal/bundle` scans terrain, entity, POI, and oversized-chunk files for one region. It rejects symlinks, changing files, invalid region headers, missing `.mcc` files referenced by a region header, and non-canonical filenames.
- `internal/osquota` validates that `btrfs inspect-internal rootid`, `btrfs subvolume show`, the subvolume-root inode, and the `btrfs quota status` path identify the same isolated target, then parses Btrfs simple-quota status and qgroup output for it. Its read-only collector uses fixed absolute command paths and checks subvolume identity before and after measurement. It rejects disabled or inconsistent quotas, other accounting modes, mismatched limits, and malformed data. It is not called by a live daemon. The quota proof must come from a dedicated subvolume containing all Fiesta-managed data, not only the world-region object directory.
- `internal/eviction` is a side-effect-free, deny-by-default gate evaluator for idle time, pins, fresh player/descriptor/quota evidence, held movement/FUSE and Chunky-writer barriers, validated bundles and headers, and Tier 2 high-water accounting including Git staging. Eviction also requires a fresh OS quota proof matching the configured hard limit and enough measured capacity for the candidate bundle. The caller must supply a proof for the configured dedicated volume or subvolume.
- `internal/transfer` contains an isolated Tier 1-to-Tier 2 coordinator. It stages and verifies a complete bundle, rechecks the source under held safety barriers, conditionally publishes a durable ready marker against the last-access timestamp, removes source files through an idempotent filesystem adapter, and resumes interrupted cleanup. Its startup reconciler recovers interrupted Tier 2 moves and, when configured with the shared restorer, interrupted Tier 2 recalls before mount. Unsupported states fail closed. `internal/chunkylock` and `ChunkyGuard` hold a cross-process lock compatible with FiestaChunky's Java `FileChannel` lock across the transfer guard. The runtime assembles these guards for explicit pilots and an opt-in scheduler. No production service is configured.
- `internal/catalog` connects the durable index to each FUSE component. It validates remote markers and manifests before mount, records access on open and release, and recalls a whole region before creating a new member. `internal/recall` verifies the staged bundle and installs files without overwriting existing files, syncing file data and directories before publishing the local state. All component catalogs must share one restorer.
- `internal/objectstore` stages and verifies complete region bundles on a local filesystem, then publishes them by directory rename. Fetch returns a verified temporary bundle for a later installer. Fetch, verify, put, and delete serialize by region within the daemon process, preventing cleanup from removing an object while a recall copies it. It is not connected to SSH/SFTP or a remote host, and it does not independently enforce the shared Tier 2 quota.
- `internal/sftptransport` authenticates with a local SSH identity and a required pinned SHA-256 host-key fingerprint. It refuses servers without `fsync@openssh.com` and `posix-rename@openssh.com`. `internal/sftpstore` implements Tier 2 bundle put, verification, fetch, and verified removal over SFTP; uploads are read back and hashed before returning, and fetch rechecks the manifest and every member. Fetch uses the local-space ledger described below. Uncoordinated filesystem writers can still consume the reserve. The runtime can use the SFTP adapter after verifying the remote quota. It is not configured on a live host.
- `internal/tier3archive` packs and restores complete region bundles as Zstd level-19 archives with a checked manifest. It includes terrain, entities, POI, and referenced `.mcc` files, rejects unexpected archive paths and member hashes, and checks the local disk reserve before extraction. It only creates or reads local archive files; it has no rclone uploader, Google Drive authentication, remote quota reconciliation, or Tier 3 enable script.
- The index includes byte reservations with a 30,000,000,000-byte Tier 2 hard limit and a 28,000,000,000-byte high-water mark. It tracks externally measured bytes such as Git staging in the same arithmetic, and Tier 2 and Tier 3 reservations fail closed if that measurement is absent or more than 60 seconds old. Tier 3 can atomically settle a reservation with measured bytes for the Fiesta archive prefix and the rest of the Drive account; no remote measurement caller is wired yet. Noncritical reservations stop at high water; critical recalls may use the remaining hard-limit space.
- `internal/quota` can measure configured staging roots and refresh the Tier 2 external-usage snapshot. The walk rejects symlinks, overlapping roots, filesystem-boundary crossings, and files that change during the scan.
- `internal/sftpstore.MeasureAccountUsage` scans a configured Fiesta account root over pinned SFTP, separates logical Tier 2 file sizes from other account files, and reports shared-filesystem free space. It rejects symlinks and entries that change during the scan. `internal/quota.RefreshTier2AccountUsage` can report that snapshot to the index, and the runtime checks it before each planned move. It does not coordinate other writers, so it is measurement support rather than quota enforcement.
- Tier 3 has no connection or credentials. It remains unconfigured and disabled.

The index requires a fresh usage sample. In dedicated-volume mode the sample
comes from the verified volume's usable free space, including its overhead.
Other modes use the configured account scan and require coordinated writers.
The dedicated volume has been verified over pinned SSH with a synthetic SFTP
round trip and an isolated Paper client recall. Production eviction is still
disabled. Host power-loss recovery and production gameplay latency remain
unverified.

## Transfer ordering

The isolated Linux `PaperGuard` acquires the Paper lease and startup gate,
verifies the three actual FUSE mounts, then holds their exclusive gates. It
checks existing FUSE handles as well as the Paper process descriptors. Wrap
it with `DescriptorGuard`, then the Chunky and quota guards. Supply the actual
mounted `regionfs.Root` instances and a private control directory shared with
the opt-in Paper control. Mount identity checks require Linux support for
unique mount IDs. The older `FUSEGuard` is a lower-level adapter.
The runtime assembles these guards for explicit pilots. No production service uses them.

For a move to a remote tier, the caller must:

1. Scan the complete region bundle and reserve the destination bytes.
2. Copy the bundle and verify its file and manifest hashes while Tier 1 remains authoritative.
3. Acquire the movement, Paper/FUSE, and Chunky-writer barriers; take fresh player, descriptor, and quota snapshots; rescan the source; and recheck that it remains idle, unpinned, and unchanged.
4. Atomically publish the ready marker and account for the verified copy, conditional on the access timestamp still matching the one checked under the barrier.
5. Remove only source members that still match the durable manifest, sync their directories, then call `CommitMove`.

If the process stops before the ready marker, Tier 1 remains authoritative.
The reservation and any published copy are retained for recovery. Before
mounting, the offline reconciler verifies the local manifest and removes only
the matching remote copy. SFTP uploads write the manifest first. Recovery
checks the index, reservation, local source and each present staged member
before removing an unpublished stage. Unknown or changed data and incomplete
manifests require manual review. After the marker is durable, recovery verifies
Tier 2 and finishes idempotent source cleanup before committing. Never remove
the only verified copy.

For recall, reserve local space first, fetch the entire bundle to a temporary directory, verify every file and the bundle manifest, install it, then call `CommitRecall`. The Linux installer uses same-filesystem hard links without overwriting local files, and verifies content, ownership, mode and timestamps. A failed install leaves the remote marker for startup recovery. The index retains a retirement record and quota charge for the remote copy. A guarded retirer checks the full local bundle under the writer barriers before removing the matching remote copy. Interrupted removal can be retried. New moves of that region remain blocked until retirement completes. The quota sample must be refreshed after removal.

Offline recovery requires the daemon lifecycle lock, the Paper startup lock, the Chunky writer lock, a stopped managed Paper service, and backing roots without FUSE mounts. All other writers must be excluded by the operator. Hold the lifecycle lock through the entire daemon and mount lifetime. These checks are not configured for production.

### Guarded runtime and explicit pilot

`cmd/fiesta-tier-runtime` assembles the recovery, catalog, FUSE mounts and
guards. `serve -config /absolute/private.json
-execute` requires a stopped managed Paper service, a valid index,
empty visible component directories, and a verified dedicated remote quota.
Startup checks indexed regions without hashing every unindexed region.
Unindexed regions cannot be evicted until guarded discovery records them and
the full idle window passes. Prepare and independently review the world layout
and all writer barriers before starting it. It does not move or reconfigure live
worlds.
The backing and staging directories must share a filesystem. The state,
staging and control directories must be private. See the bootstrap command
and Paper integration instructions before preparing an isolated world.

### Offline layout preparation

`fiesta-tier-layout -config /absolute/private.json -execute` relocates the
nine existing component directories by same-filesystem rename and installs
empty mount points. The private config contains `state_directory`, `visible`,
`backing`, `control_directory`, `chunky_lock` and `paper_service`. The two
maps contain the three dimension roots. Create the empty backing roots first.
The managed Paper service must be stopped, its patched startup gate must be
installed, and all other world writers must be excluded. Verify an independent
backup and the rollback plan before using this on any real world.

The private state directory holds a durable journal. Repeat the command after
an interruption to resume, or add `-rollback` to restore the original layout
before the runtime index exists. The tool refuses existing runtime databases,
unexpected directory identities, nonempty placeholders, mounted directories
and cross-filesystem moves. Once the runtime has initialized, use guarded
recall and a separately reviewed recovery procedure before any layout change.

The private JSON config takes `state_directory`, `staging_root`,
`control_directory`, `chunky_lock`, `paper_service`, `backing`, `visible`,
`min_free_bytes`, `allow_pilot`, and `remote`. Both directory maps contain
`overworld`, `nether`, and `end`. Each dimension has `region`, `entities`,
and `poi` directories. The remote object takes `address`, `username`,
`identity_file`, `host_key_sha256`, `host_key_algorithm`, `tier_root`, and
`account_root`. For a dedicated image, also set `quota_volume_image` and
`quota_driver_sha256`, and set both roots to the mounted `regions` directory.
Keep the owned config file at mode 0600 outside Git. Use a
trusted host fingerprint and a minimum local reserve of 15 GiB.

After all mounts are ready, start the managed Paper service through its
patched startup gate. Keep `allow_pilot` false until a reviewed pilot is
approved. When explicitly enabled, the private same-user socket accepts
`pilot -state /absolute/state -dimension overworld -x REGION_X -z REGION_Z
-execute`. One request can move at most one 64 MiB bundle. It requires four
hours of idle evidence, a fresh quota proof, and the live Paper, descriptor,
FUSE and Chunky barriers. Local access timestamps are reset conservatively on
startup. Failed staged moves require guarded recovery before mounting again.
Automatic transfers are disabled unless the private config explicitly sets
`allow_pilot` and an `automatic` object containing `target_free_bytes` and
`interval_seconds`. The interval must be 300–86400 seconds and the target must
cover the local reserve without exceeding filesystem capacity. Each pass can
index up to eight newly discovered regions under the writer barriers, using the
current time as each region's first observed access. It must then remain idle
for four hours
before it can be moved. Each pass replans from current free space and shared
remote usage, then attempts at most one 64 MiB bundle through the same guards
as the manual pilot. The current Paper guard requires an empty server and can
briefly reject logins. A busy guard defers the attempt. An uncertain guard
release or transfer stops scheduling for operator
review and may require offline recovery. A retained copy can be removed one region at a time with
`retire -state /absolute/state -dimension overworld -x REGION_X -z REGION_Z
-execute` only when `allow_retirement` and `allow_pilot` are both explicitly
enabled. This verifies the unchanged local bundle, holds the writer barriers,
and requires a fresh remote quota proof. Failed removal acknowledgements leave
the retirement record available for a guarded retry. To allow the scheduler to
retire retained copies when remote headroom prevents a move, explicitly set
`automatic.retire_retained` and `allow_retirement` along with `allow_pilot`.
Each interval considers at most one idle, unpinned copy and rechecks the local
bundle and writer barriers before removal. Changed copies remain retained.
Unexpected errors stop scheduling for review. Leave these options absent
in production until the rollout gates
have been independently approved.

The scheduler avoids acquiring writer barriers while local space meets the
target or remote headroom is insufficient. It indexes up to eight regions per
pass, skipping oversized bundles. Source scans enforce the 64 MiB limit before
reading each member, including during final verification.

The private
`plan -state /absolute/state -target-free-bytes BYTES` command reports a
read-only candidate list when local free space is below the requested target.
The target must be between the configured local reserve and filesystem capacity.
The plan considers at most 64 MiB of indexed cold, unpinned bundles and
accounts for shared remote usage, reservations, and the remote free-space
reserve. It skips remote measurement when local space already meets the target.
Logical sizes may differ from actual reclaimed blocks. A plan does not verify
the live quota or writer barriers and cannot authorize a move. Each explicit
pilot rechecks all guards and the current source data.

Stop Paper and other writers before stopping the runtime. If unmounting fails
or Paper is still running, the process retains its mounts and retries cleanup.
Do not forcibly terminate it or start a second runtime. The command is not
installed or enabled on the production server.

`startup.StartMounts` holds a lifecycle lease while any of its mounts remain active. It checks all paths before mounting and unwinds partial startup in reverse order. If an unmount fails, retain the returned `MountSet` and retry `Close` after resolving the failure. Closing the owner waits for the mounts to close. This helper has no production caller.

FUSE handle releases can finish while the eviction gate is held. A handle remains visible to the gate until its final access timestamp is recorded; a failed record blocks eviction. SFTP region operations share a process-wide lock for the same pinned account and root. Other processes still require an independent writer barrier.

The coordinator requires a quota proof bound to the same pinned host, account, and Tier 2 root as the store before removing source files. The remote quota guard collects the proof before taking the Paper and Chunky barriers, and rejects it if it expires. A verified remote source lease is held across local removal and the index commit. The runtime connects the coordinator, remote transport, startup reconciler, catalog and opt-in scheduler. It has no production service configuration. The source remover requires caller-held barriers and has only been exercised against temporary fixtures. The Chunky lock adapter is tested against separate Go processes and Java `FileChannel`. These tests do not establish that transfers run today or that Paper, quota, player, and FUSE barriers can be safely acquired in production.

## Blockers before a production trial

- The default offload limit is 30 GB with a 28 GB high-water mark. An explicit
  80–100 GB allocation requires a matching dedicated volume and uses a 5 GB
  high-water margin. The store checks the pinned volume and preserves 15 GiB
  of free space on the host before upload. Allocated files under the account
  home outside the volume count against the high-water mark. Other writers can
  grow independently. Host free space can further constrain the budget.
- Verify a complete independent backup, all world-writer barriers, the
  prepared mount layout and recovery procedures before a monitored pilot.
- The existing live backup timer refuses mounted worlds. The candidate
  `integrations/github_backup.py` stages only changed Git blobs from a
  verified offline export. It requires stopped Paper and tier runtime,
  pinned Git trees for all three dimensions, and the same protected writer
  barriers as the exporter. It does not stop services or publish releases.
  `integrations/offline_backup.py` provides separate capture, publish and
  cleanup commands. Capture requires the managed Paper, tier runtime,
  maintenance service and all other world writers to be stopped. Publish only
  after services resume. The operator must use the existing backup script,
  verified exporter and private runtime configuration, and supply a new
  private staging directory under the backup temporary area. Publication
  rechecks the pinned branches and staged files. Retain a failed capture for
  inspection until recovery is confirmed.
- A coordinated backup service and independent restore rehearsal are still
  needed before the live timer can use this path. A full snapshot must be
  read while writers are stopped, so measure the maintenance window first.
- The synthetic Paper/FUSE integration and live synthetic SFTP volume check
  passed. Host power-loss recovery and real-client latency remain unverified.
- Keep production eviction and automatic transfers disabled until the
  rollout and rollback have been reviewed.
- Paper's live region-file cache remains at its existing value.

## Development checks

Run the local tests with Go 1.26 or newer:

```sh
go test -race ./...
go vet ./...
```

Install the staged-change secret scan before committing:

```sh
python3 -m pip install pre-commit
pre-commit install
```

GitHub Actions runs the race tests and `go vet` on pushes and pull requests.

Tests use temporary synthetic files and SQLite databases. A passing test does not prove compatibility with Paper, remote restore latency, quota enforcement on the USA host, or production readiness.

### Btrfs quota integration check

The quota parser also has a disposable filesystem check. On Linux, it requires
root, mount namespaces, loop devices and btrfs-progs with simple quota support.
It creates a temporary image, checks the collector against real command output,
and confirms the kernel rejects writes beyond the quota. It does not change
any existing filesystem quotas.

```sh
go test -c -o /tmp/fiesta-osquota-test ./internal/osquota
sudo tests/check-btrfs-quota.sh /tmp/fiesta-osquota-test
```

### Local recall space

The recall paths require a shared `localspace.Ledger`. Place its SQLite
database in a private directory and use the same existing staging root for
every cooperating writer. The ledger binds to the root's device and inode.
It reserves the bundle size plus metadata headroom before creating staging
files. A successful `Prepared.Cleanup` removes and syncs the stage before
releasing its reservation.

After a crash, stop all writers and open the ledger with
`localspace.OpenRecovery`. Its exclusive lock excludes cooperating writers.
Inspect `List` and use `Recover` with a verifier that holds the complete
authoritative source until cleanup ends. The local and SFTP stores provide
`HoldVerified` adapters. A missing or changed source, a replaced stage, or
an unrecorded existing stage blocks automatic cleanup. `startup.RecoverStages`
checks the durable region marker before and after obtaining a source lease.
Run it with the lifecycle owner before opening the writer ledger or mounting
worlds. It refuses Tier 3 sources, which lack a verified lease. A failed
cleanup closes the stage handles and retains the reservation for recovery.
Production recovery orchestration remains unconfigured.

The ledger never expires reservations automatically. Its directory must be
owned by the service user and protected from other writers. Recovery rejects
missing or incomplete databases. The store adapters'
locks cover their own process or store instance, so all other source writers
must share an independent barrier. Uncoordinated disk writers can still
consume free space, so the ledger is not a filesystem quota.

### Disposable Paper and FUSE check

With the companion patched Paper bundler built, Linux FUSE available and
the same user running both processes, run the following from this repository.
The test creates temporary worlds and mounts and uses a loopback port.
Optionally set `FIESTA_TEST_ADMISSION_CLIENT` to the absolute path of the
companion repository's `tests/e2e/client/admission.js` after installing its
dependencies to exercise a real protocol login during the held lease.

```sh
FIESTA_TEST_FUSE=1 FIESTA_TEST_PAPER_JAR=/path/to/paper-bundler.jar \
  go test -count=1 -timeout 240s -run '^TestPaperGuardDisposable$' -v ./internal/transfer
```

The test uses synthetic local data. It exercises a guarded move and full bundle
recall through mounted FUSE with a local object store and a simulated quota
collector. It does not establish remote quota enforcement or production safety.

For a loopback player check, also set `FIESTA_TEST_COLD_PLUGIN` to the absolute
path of the companion `FiestaTierE2E.jar` and `FIESTA_TEST_NODE_MODULES` to the
absolute path of its client `node_modules` directory. The test seeds a saved
chunk, moves its region, then verifies the client receives the target chunk and
Paper finds the saved block. The logged client timing includes local login or
spawn processing as indicated. It does not measure Luna SFTP or internet latency.
The seed and test servers run on loopback in a temporary directory.
Set `FIESTA_TEST_SERVER_ROOT` to an absolute, private directory to place the
disposable server on a separate filesystem. The fixture copies seeded files
across filesystems while preserving their metadata.

For an explicitly authorized dedicated-volume test, set
`FIESTA_TEST_DEDICATED_VOLUME_CONFIG` to an owned mode-0600 quota config and
set the cold-client options above. Set `FIESTA_TEST_LOCAL_ROOT` to a private
directory on the intended staging filesystem with at least 15 GiB free.
This test writes synthetic regions to that remote volume, verifies the
restored local copies before removing the matching remote objects, and keeps
failed test files for review. Allow up to 12 minutes. Do not run it against
an active production tier store or alongside another writer.

The opt-in runtime test also accepts `FIESTA_TEST_RUNTIME_VOLUME_CONFIG`
with a private, owned quota config. Run it only in the disposable mount
namespace with `FIESTA_TEST_RUNTIME_E2E=1` and `FIESTA_TEST_FUSE=1`.
It writes one synthetic region to the selected volume and retains it if
recovery fails. No live world is mounted or modified.

### Disposable OpenSSH transfer check

Run `tests/check-openssh-sftp.sh` on Linux with OpenSSH server and client
installed. It starts a loopback-only SSH server with temporary keys, transfers
synthetic region bundles, checks a held source lease, fetches and verifies the
bundle, then removes the test object. It cleans up the server and temporary
files on exit. This test does not exercise the live USA host or its quota.

### Remote quota verification

Build `./cmd/fiesta-tier-quota-check` and run it with `-config` pointing to
an owned private JSON file. The fields are `address`, `username`,
`identity_file`, `host_key_sha256`, `account_root`, and `tier_root`.
The optional `host_key_algorithm` selects the pinned key type when the server
offers multiple keys. Use the key type from the trusted host-key record, such as
`ssh-ed25519` or `ecdsa-sha2-nistp256`. Without it, the client prefers Ed25519.
The fingerprint must still match the negotiated key exactly.
The runtime, bootstrap and quota checker also accept `tier2_limit_bytes`.
Omitting it selects 30,000,000,000 bytes with a 28,000,000,000-byte high-water
mark. After the host owner approves a larger allocation and the matching
dedicated OS quota is provisioned, the setting may be 80–100 billion bytes.
The high-water mark is 5 billion bytes below that limit. Use the same setting
for all three tools. Existing indexes with a different policy are rejected;
changing an allocation requires a separately reviewed index migration.
Keep this file and the SSH identity outside the repository. Obtain the host
fingerprint and approved account subvolume from the host owner. The command
runs read-only checks over pinned SSH and exits nonzero if it cannot verify
the dedicated subvolume, its configured simple quota, or the Tier 2
root. It prints a JSON result with the measured limit and usage on success.

For Btrfs mode, the account subvolume must contain all data counted by its
quota. Nested subvolumes and mounts are rejected. For dedicated-image mode,
the filesystem cap applies to the offload volume. The runtime also measures
allocated blocks under the account home outside that volume, including proxy,
queue and backups, and counts them against the high-water mark before uploads.
This is a point-in-time measurement. Other writers outside the volume can
still grow independently, so the combined budget is not an OS-enforced cap.
Verify writer paths before any pilot.
The command does not enable quotas, transfer data or change services.
No production offload is enabled by this check.

Dedicated-volume recalls require Python 3 on the remote host and permission
to run the read-only bundle reader over the pinned SSH connection. The reader
streams the manifest and members in one channel. The daemon checks the trusted
index hash, each file hash and the remote exit status before installing data.
The stream has a two-minute deadline. Other quota modes retain SFTP reads.
SFTP sessions have a five-minute lifetime and close the SSH transport first
to release requests if the remote subsystem stops responding.

The disposable Btrfs integration script also tests the remote collector over
an ephemeral loopback SSH connection. It does not modify Luna.

### Disposable Paper, SFTP and quota check

On Linux, build the transfer test binary and run the following as root with
FUSE, OpenSSH server, Btrfs tools and Java installed. Use the patched Paper
bundler from the companion project. The script creates a sparse test disk,
an isolated mount namespace, a 30 GB Btrfs quota and a loopback-only SSH
server with temporary keys. The local filesystem needs at least 15 GiB of
free space for the recall reserve. Set `FIESTA_TEST_LOCAL_ROOT` to a suitable
directory if the repository parent is unsuitable.

```sh
go test -race -c -o /tmp/fiesta-transfer.test ./internal/transfer
sudo tests/check-paper-sftp-quota.sh /tmp/fiesta-transfer.test /path/to/paper-bundler.jar
```

The test moves and recalls a synthetic region through the real SFTP store,
checks that an SFTP outage preserves its remote marker, and retries concurrent
reads after recovery. The optional client variables described above also
exercise a local protocol login. This is a disposable integration test and
does not establish connectivity, capacity or latency on the live host.

### Offline world export

`fiesta-tier-export` creates a private overlay of indexed remote-only region
bundles. With `-snapshot`, it also copies local world files and metadata for
the three configured dimensions, then verifies the combined files against
their manifests. It never installs files into a world, changes the index, or
deletes remote objects.

Use the private runtime configuration with the daemon stopped, all three
backing roots available without mounts, Paper stopped, and all other world
writers excluded. The tool holds the lifecycle, Paper startup and Chunky
locks for the whole run. The index must be closed with no outstanding SQLite
journals, pending transfers, retirements or legacy remote markers. The output
parent must be an existing private directory outside the runtime paths and
have enough free space to preserve the configured reserve.

Run with `-config /absolute/private.json -output /private/parent/new-export`
to inspect the plan. Add `-snapshot` to check local files and the space needed
for the combined snapshot. Add `-execute` to download and publish it. The
space check includes one recall stage and allocation overhead. An interrupted
export leaves private staging for review.

The snapshot uses Paper's world layout. The Nether and End visible roots must
be the `DIM-1` and `DIM1` directories inside their respective world folders.
The snapshot covers only the configured Overworld, Nether and End. Back up the
maintenance world and other server data separately. File hashes, modes and
modification times are checked. Ownership, ACLs and extended attributes are
not preserved. This is an offline tool and the live backup timer does not
consume its output. Restore-test the combined backup and integrate a safe backup
workflow before enabling production eviction.

The optional `TestOfflineSnapshotPaperRestore` seeds a disposable Paper world,
exports a remote-only region from a temporary object store, and starts another
Paper instance to check restored blocks, entities, POI and oversized chunk data.
Use the patched Paper bundler and the companion `FiestaTierE2E.jar`.

```sh
FIESTA_TEST_SNAPSHOT_PAPER=1 \
FIESTA_TEST_PAPER_JAR=/path/to/paper-bundler.jar \
FIESTA_TEST_COLD_PLUGIN=/path/to/FiestaTierE2E.jar \
  go test -count=1 -timeout 420s -run '^TestOfflineSnapshotPaperRestore$' -v ./internal/transfer
```

For worlds too large to stage locally, `-stream -execute -scratch-parent`
writes a PAX tar to standard output using one verified region recall stage at a
time. The same offline barriers apply. A private destination must check both
the producer's exit status and `-verify-stream` on the received archive.
Verification checks every file against the included manifests without extracting
the world. The stream is uncompressed, may be large, and needs an independently
provisioned destination. Do not publish an incomplete stream. Maintenance and
other server data still require a separate backup.

```sh
set -o pipefail
fiesta-tier-export -config /private/runtime.json -stream -execute -scratch-parent /private/scratch \
  | fiesta-tier-export -verify-stream
```

This example verifies and discards the stream. To retain it on a separately
provisioned backup host, run `-receive-stream` there with a new private output
path. It checks the size limit and free-space reserve while writing, syncs and
rereads the archive, verifies both manifests, and prints its SHA-256. It never
replaces an existing file. The transport must check both the exporter and
receiver exit statuses before accepting the backup. Keep the digest separately
on a trusted system. The receiving filesystem must have space for the whole
archive plus the reserve.

```sh
fiesta-tier-export -receive-stream -output /private/backups/new-snapshot.tar \
  -reserve-bytes 16106127360 -max-bytes 150000000000 < snapshot.tar
```

To recover a retained stream, use `-restore-stream` with a new output path
under an existing private directory. Set an explicit maximum total file size
and keep at least 15 GiB free on the destination filesystem. The tool stages
the files, verifies their hashes and metadata against both manifests, rereads
the staged files, then publishes the new directory without replacing anything.
Failed restores remove only their own staging directory. The result contains
`overworld`, `nether` and `end` in Paper's layout plus the two manifests. Copy
the worlds into a separately stopped test server for a gameplay restore check.
Ownership, ACLs and extended attributes require separate recovery. Store a
trusted checksum of the retained stream separately to detect replacement of
both the data and its manifests.

```sh
fiesta-tier-export -restore-stream -output /private/recovery/new-snapshot \
  -reserve-bytes 16106127360 -max-bytes 150000000000 < /private/backup/snapshot.tar
```
