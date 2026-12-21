# Implementation status

## Dedicated-volume transfer recovery — 2026-12-18

The dedicated volume now has an enforced 100,000,000,000-byte capacity.
The runtime uses a 95,000,000,000-byte high-water mark and retains a
15 GiB host reserve. It also measures allocated blocks in the account home
outside the volume before uploads and counts them against the budget.
Other writers can grow independently, so the combined budget is not enforced
by the filesystem. The volume cap alone remains enforced.

The final quota check measured approximately 62 GB outside the volume and
1.6 GB of volume usage. The isolated Paper/FUSE/SFTP test passed with a
10.74-second synthetic cold read. A previous run returned an I/O error, so
stable production recall and player latency remain unverified. The full Go
race suite and vet passed. Production offloading remains disabled.

A copied three-file world bundle stalled over the default TCP segment size.
Two pinned SSH probes sent the same 256 KiB payload to a discard sink. The
connection using a 1,200-byte maximum segment completed and the default
connection timed out. Dedicated-volume connections now use that smaller
segment size and a 60-second TCP unacknowledged-data timeout. The copied
2,465,792-byte bundle then uploaded and verified in
39.8 seconds and recalled and verified in 12.1 seconds. The test removed
only its synthetic remote object. The source world was read only.

The default-size test left an interrupted synthetic stage. Guarded recovery
verified the stage against its local copy before removing it. A subsequent
isolated Paper/FUSE run is recorded separately. Production eviction remains
disabled pending a reviewed rollout, tier-aware backup and recovery, and
real-client latency verification. The isolated Paper/FUSE test passed a
full guarded move and recall in 189.9 seconds, including a 10.25-second
synthetic cold read. An earlier attempt returned an I/O error, so this result
does not establish production readiness. The final configuration also passed
the full Go race suite, `go vet`, and another isolated Paper/FUSE/SFTP run on
2026-12-18 at 19:07 IST. Its synthetic cold read took 10.46 seconds.

## 100 GB volume and verified transfers — 2026-12-18

The dedicated offload volume was expanded to 100,000,000,000 bytes. Its
filesystem remains separate from the account and host quotas. The candidate
uses a 95 GB high-water mark and preserves 15 GiB of host free space, which
can limit actual allocation below 100 GB.

The candidate streams verified SFTP transfers with bounded concurrency. A
disposable Paper/FUSE test with a loopback Java client restored a target chunk
after login in about 18 seconds. This test used synthetic data and does not
measure a remote player's latency. Production eviction remains disabled.

Startup now rejects legacy remote markers in both visible and backing world
directories before recovery or mounting. Production rollout still requires
an independent tier-aware backup and a reviewed rollback procedure.

The full disposable runtime test exposed a restart rejection caused by Paper's
empty lease files. Startup now accepts only regular, single-link, empty files
with the expected lease names and still rejects remote markers. The corrected
Paper/FUSE/SFTP test passed transfer, recall and restart, with a synthetic
full-bundle recall of about 10.7 seconds. Go race tests and vet passed.

## Offline layout rehearsal — 2026-12-18

The isolated layout utility moves component directories by same-filesystem
rename under the stopped-service and writer guards. A private journal records
directory identities and permits resumption or rollback before the runtime
index exists. Tests interrupted and resumed every rename in both directions.
The disposable Paper/FUSE/SFTP test also completed forward, rollback and
forward moves before exercising guarded transfer and recall. No live world
layout was changed. Independent backup and reviewed deployment remain open.

## Startup inventory and copied-world sample — 2026-12-18

Startup now checks indexed regions and leaves unindexed regions ineligible for
eviction. Guarded discovery records new regions with the current access time,
so they must pass the full idle window before an offload. This avoids hashing
the entire unindexed world while the managed service is stopped. The optional
offline bootstrap still inventories and hashes all selected bundles.

A small, stable copy of terrain, entity and POI files completed a verified
round trip through the dedicated volume. The source files were read only.
The isolated Paper, FUSE and SFTP integration test also passed with the race
detector after the startup change. These tests do not establish live rollout
safety or player latency. Production eviction remains disabled.

## Dedicated offload volume — 2026-12-18

A private, account-owned 30,000,000,000-byte image now provides a separate
offload filesystem without changing system-wide or account-wide quotas. A
read-only pinned SSH check verified its mount, image size, service identity,
driver hash and available space. The cap applies only to files in the image.
Existing proxy, queue, backups and older offload data outside the image are
excluded. Host copy-on-write and snapshots can consume extra physical space.

The image is mounted with `fuse2fs` by an account-level systemd unit. Its
startup helper checks ownership, the exact image size and driver hash, and
runs `e2fsck -p` before mounting. If recovery cannot finish, startup fails.
Install the helper and unit with private permissions, verify the driver against
the distribution's signed package, and create the empty `regions` directory
only after the mount is confirmed. Never run `e2fsck` on a mounted image.
The runtime must use the mounted directory as both roots and pin the driver
hash. A configured image does not fall back to a shared filesystem quota.

A synthetic SFTP bundle was uploaded, verified, synced, held against deletion
and removed on the dedicated volume. A separate disposable image was tested
for full-disk rejection and recovery after killing the mount process. These
checks do not establish host power-loss durability or production gameplay latency.
Production world eviction and automatic offload remain disabled. Review the
exact candidate, validate an independent backup and test recovery and client
behavior before a monitored pilot. No production world files were moved.

## Dedicated-volume client recall — 2026-12-18

An isolated patched Paper server and FUSE mounts moved synthetic bundles through
the dedicated remote volume. A loopback protocol client received the restored
target chunk 15.820 seconds after login. Paper verified the seeded block in
10.592 seconds after requesting the teleport. A separate full-bundle FUSE
read took 9.690 seconds. The client and Paper ran locally, so these measurements
include the remote storage path and exclude a player's internet route. They
represent one small synthetic fixture and do not establish production latency.

The transfer gate now uses the fresh held OS quota proof after staging and
counts the larger of the indexed and measured usage. A slow upload can leave
the earlier index sample stale. Tests cover that case and reject a newly full
volume. The disposable test verifies preserved local copies before removing
its matching synthetic remote objects. Production eviction remains disabled.

The source now holds a verified remote bundle lease through local removal
and index commit. Other processes must share a writer barrier. Volume usage
is measured from the filesystem's usable space and includes its overhead.

At 17:57 IST on 2026-12-15, a read-only remote quota check authenticated with
the explicitly pinned Ed25519 host key, then rejected the account scope during
subvolume inspection. The shared filesystem separately reported quotas disabled.
The client now supports selecting the pinned host-key algorithm, with a
multi-key SSH regression test. Mounted FUSE tests also verified that removing
remote-only terrain restores sidecars first, and that an outage preserves the
remote marker and copy. The full race suite with FUSE enabled and `go vet` passed.
No live world data was transferred or deleted.

Updated 2026-12-15 14:24 IST. This repository is an isolated prototype. It is not installed on either game server and must not be mounted over a live world.

## Guarded scheduler and Paper fixture — 2026-12-17 10:05 IST

The isolated runtime now has an opt-in scheduler. It is disabled by default,
attempts at most one 64 MiB bundle per interval, and uses the same quota,
Paper, FUSE and Chunky guards as the manual pilot. Busy guards defer the
attempt. An uncertain transfer stops scheduling for review. Planning rotates
among bounded candidates. No production configuration or service was changed.

The exact Paper patch and daemon passed a disposable integration run with a
loopback SFTP host and a 30 GB Btrfs quota. The run checked that a busy Chunky
guard refused the move before staging and that a guarded move and recall
preserved terrain, entities, POI and oversized-chunk data. This does not
verify the live host quota or real-client latency.

## Present in the prototype

- A SQLite WAL index for region states, manifests, transfer phases, and atomic byte reservations. Tier 2 uses a 30,000,000,000-byte hard limit and a 28,000,000,000-byte high-water mark. Tier 2 and Tier 3 reservations fail closed without an external usage sample newer than 60 seconds. Tier 3 can atomically settle a transfer against measured bytes for its archive prefix and other account usage; no remote measurement caller exists yet. The application checks are supplemented by the dedicated volume described above.
- An external-usage scanner helper for configured staging directories. It has no live roots or periodic scheduler yet.
- A read-only SFTP account usage scan that separates logical Tier 2 file sizes from other files under a Fiesta account root, records filesystem free space, and rejects symlinks or changed entries. A helper can report the snapshot to the quota index; the runtime uses it when planning and preparing moves. No shared-writer barrier is connected, and logical sizes do not verify allocated disk usage or an OS quota.
- A Btrfs simple-quota parser that produces an immutable OS-quota proof only when `inspect-internal rootid`, `subvolume show`, the Btrfs subvolume-root inode, and the quota-status output path agree on the isolated target, quota status is enabled, consistent, not overridden, in simple-quota mode, and the exact referenced-size limit matches. The read-only collector is described below; it is not wired into eviction.
- A read-only Btrfs quota collector now runs fixed absolute `btrfs` and `stat` commands, requires a non-symlink subvolume root, captures the root ID/subvolume ID/device/inode before and after quota reads, and accepts only the exact quota status and limit for that path. It rechecks every path component after the external quota reads and rejects a path swapped to a symlink during collection. Its proof timestamp is taken after the command sequence completes. The configured subvolume must contain every Fiesta-managed file to prove the requested total cap. The collector is not wired into a daemon or run against Luna; Luna currently reports quotas disabled and `/home/fiesta` is not a subvolume.
- A whole-region scanner for terrain, entities, POI, and external `.mcc` chunk files. It checks stable file metadata, hashes, region headers, sidecar references, and canonical names.
- A local filesystem object store that stages and verifies complete bundles. Per-region fetch/verify/put/delete operations serialize within the daemon process so object cleanup cannot remove a bundle during recall. It does not connect to another host.
- A pinned-host-key SSH/SFTP client and Tier 2 store. It requires the OpenSSH `fsync` and POSIX rename extensions, uploads full region bundles to a unique staging directory, verifies every member before publication, and reads the published object back before returning. Fetch checks that estimated post-fetch free space stays above 15 GiB. This is a point-in-time check, not a reservation; concurrent restores or unrelated writes can consume the space. A loopback SSH test checks key pinning and fails closed when the SFTP server lacks `fsync`; bundle-transfer tests use a local filesystem adapter. A separate read-only check on 2026-12-12 confirmed SFTP `statvfs` works on Luna, but no prototype bundle upload or live quota enforcement has been tested.
- A SQLite local-space ledger reserves recall staging across cooperating processes. The ledger binds to one staging root and retains reservations across crashes for manual review. Local, SFTP and Tier 3 recalls require a ledger and release reservations after removing and syncing staging. The staging root and private ledger must be shared by all recall writers. Other filesystem writers can still consume space.
- A local Tier 3 archive codec that packs/restores a whole region bundle as a Zstd level-19 archive with an embedded manifest. It rechecks source stability, hashes restored members, rejects unexpected tar paths, and checks local free space before extraction. Round-trip tests include terrain, entities, POI, and `.mcc` sidecars. It does not upload to Drive or provide remote quota accounting.
- A FUSE prototype that favors durable remote markers over partial local restores, serializes operations by region, and requires a startup-recovery preflight before mounting. Remote-only unlinks restore the complete region before deleting the requested local member, then sync the parent directory; failed restores preserve the remote marker.
- An isolated Tier 1-to-Tier 2 transfer coordinator with retry paths for interrupted copies and removals. It revalidates the bundle under the guard, checks the access timestamp atomically when publishing the ready marker, verifies the complete Tier 2 bundle, and leaves the source authoritative until that marker is durable. Synthetic tests cover denied gates, staged-copy source changes, access races, and recovery after a partial unlink.
- A Chunky lock adapter that uses the same whole-file POSIX record lock as FiestaChunky's Java `FileChannel` task lock. `ChunkyGuard` holds this lock together with the player/FUSE guard through source removal. The Go lock was tested across processes and against a Java `FileChannel` probe.
- A quota guard adapter collects a fresh local Btrfs quota proof while the base permit is held. It requires a subvolume covering all Fiesta-managed files on that host. The remote collector checks the same proof over host-key-pinned SSH and binds it to the account and Tier 2 root. The transfer guard collects it before acquiring the Paper and Chunky barriers and rejects expired proofs.
- A Linux descriptor scanner reads both open descriptors and file mappings through a pidfd-protected process check. A guard adapter translates verified Paper-visible mount paths to backing paths while the base Paper permit is held. It fails on scan errors and requires the base guard to verify the process and mount topology. No live Paper guard or mount configuration is supplied.
- A side-effect-free eviction gate evaluator. It trusts caller-supplied snapshots; the caller must hold player movement, FUSE/Paper file-access, and Chunky-writer barriers while final validation and removal run. It now requires a fresh parsed OS-quota proof equal to the 30 GB hard cap with capacity for the candidate; the quota collector is not connected to a live daemon, so missing evidence blocks eviction.
- An index query that enumerates unfinished moves and a startup reconciler for Tier 1-to-Tier 2 moves and Tier 2 recalls before the FUSE mount preflight. Recovery requires an offline guard and a restorer for recalls. The mount-catalog wrapper fails closed on reconciliation errors and unresolved Tier 3 states.
- Tier 3 has no credentials or transport and is disabled in the index.

## Not implemented

- A production catalog that connects the SQLite index, FUSE, SFTP store, and transfer coordinator. Pinned SSH and a disposable remote Btrfs quota were tested over loopback. The dedicated volume was verified with synthetic data. Shared writer coordination and host power-loss durability remain unverified.
- Production catalog wiring for startup reconciliation and crash recovery across all transfer and restore phases. The helper handles Tier 1-to-Tier 2 moves and Tier 2 recalls when a restorer is supplied; Tier 3 states keep mount blocked.
- A daemon process, service unit, safe Paper helper plugin, player-movement IPC, live Chunky lock path/configuration, live proximity collection, verified Paper process/mount wiring, or production catalog wiring for the SFTP store.
- Production guard configuration and live-root wiring. The local source remover assumes caller-held player/FUSE/Chunky barriers and is only tested against temporary fixtures.
- Live staging-root configuration and coordination of all world writers. The dedicated volume bounds offload data only.
- A production configuration for the local-space ledger, startup recovery orchestration, Tier 3 source leasing, and coordination with other local filesystem and source writers.
- Integration with the existing Git world-archive staging process, the Tier 3 Drive uploader, remote quota reconciliation, and the enable script.
- Stock Paper compatibility, remote SFTP outage/restart/corruption/full-disk tests, or real-client cold-load and latency checks.

## Deployment gate

Do not enable production eviction or offload until a full baseline backup succeeds with the required free-space reserve, the dedicated offload volume is verified and all world writers are coordinated, startup recovery survives crash tests, exact-head Paper integration tests pass, and a small monitored client trial has a rollback path. No production pilot is authorized by this prototype or its unit tests.

## Checks

At 18:55 IST on 2026-12-12, `go test -race -count=1 ./...`, `go vet ./...`, and `git diff --check` passed, including the synthetic account-usage scan and quota-reporter fixtures. Gitleaks 8.30.1 scanned the current worktree and all 16 commits at 18:55 IST with no findings. Read-only capacity checks at 18:34–18:36 IST found limited headroom on Luna's shared filesystem after the 15 GiB reserve; they do not verify a Fiesta-specific quota. Tests use synthetic files, local Zstd archive round trips, quota settlement cases, a loopback SSH handshake, and local filesystem adapters; they do not establish successful SFTP bundle transfers, quota enforcement, remote crash durability, stock Paper compatibility, or production readiness. No production world data has been transferred or evicted.

On 2026-12-14 at 17:11 IST, `GOMAXPROCS=1 go test -p 1 -race -count=1 ./...`, `go vet ./...`, and `git diff --check` passed after adding an SFTP-store fetch/delete serialization regression. The specific race test also passed 25 repeated race-enabled runs. The SFTP test uses a local filesystem adapter; it does not establish behavior during a Luna network outage or on the live host. Production eviction remains disabled, and the shared Luna filesystem still has no verified Fiesta-specific OS quota.

On 2026-12-14 at 17:19 IST, the eviction gate was changed to accept only an immutable proof parsed from Btrfs simple-quota status and qgroup output. Parser fixtures cover disabled quotas, full qgroups, inconsistent or overridden state, wrong subvolume identity or limit, missing/duplicate rows, and malformed output. These are synthetic fixtures; Luna's current filesystem reports quotas disabled, and the parser is not wired to a live collector.

On 2026-12-14 at 17:24 IST, `GOMAXPROCS=1 go test -p 1 -race -count=1 ./...`, `go vet ./...`, and `git diff --check` passed with the typed quota proof and subvolume identity checks, including the root-inode check. No Btrfs quota setting or production service was changed.

On 2026-12-14 at 17:27 IST, the full race-enabled Go suite, `go vet ./...`, and `git diff --check` passed after binding the quota proof to the configured Tier 2 subvolume path. These remain synthetic parser and gate tests; there is no live Btrfs quota collector or production eviction wiring.

On 2026-12-14 at 17:37 IST, the full race-enabled Go suite and `go vet ./...` passed after the parser began requiring the `btrfs quota status` header path to match the target subvolume. A fixture verifies that output for another path is rejected.

On 2026-12-14 at 18:20 IST, `GOMAXPROCS=1 go test -p 1 -race -count=1 ./...`, `GOMAXPROCS=1 go vet ./...`, and `git diff --check` passed after adding the read-only Btrfs quota collector. Tests cover the success path, quota-disabled failure, command errors, symlink rejection, and subvolume identity change during measurement. This collector is not connected to production eviction and was not run on Luna.

On 2026-12-14 at 22:53 IST, the collector now rechecks each path component with `lstat` after reading quota status and qgroups. A synthetic race fixture swaps the configured path to a symlink during collection and verifies that no proof is returned. The full `GOMAXPROCS=1 go test -p 1 -race -count=1 ./...`, `GOMAXPROCS=1 go vet ./...`, and `git diff --check` passed. This narrows a path-replacement window in the isolated collector; it does not eliminate arbitrary hostile filesystem races and is not a live Luna quota check or production integration.

On 2026-12-15 at 05:54 IST, the full race-enabled Go suite, `go vet ./...`, and `git diff --check` passed after adding lost-acknowledgement retries for deletion of a bundle member, component directory, manifest, and object root. The synthetic tests verify retry cleanup and that Tier 1 source files remain unchanged. They use a local filesystem adapter; no live Luna data was removed and production eviction remains disabled.

On 2026-12-15 at 11:11 IST, the full race-enabled Go suite, `go vet ./...`, and `git diff --check` passed after adding the Linux descriptor scanner and guard adapter. Tests used real local processes and file mappings, including deleted files, and checked path translation and failed process scans. These tests do not establish Paper movement barriers or live FUSE topology. No production eviction was enabled.

On 2026-12-15 at 11:17 IST, the transfer quota adapter passed race-enabled tests and `go vet ./...`. Fixtures cover a valid proof, disabled quotas and cancellation. It is not connected to Luna or production eviction.

The guard-stack regression also composes the Chunky lock, descriptor scan and quota adapter with a test Paper permit. It verifies that an open region is denied and that the barriers are released. The Paper permit and quota command output are fixtures.

On 2026-12-15 at 11:29 IST, the full race-enabled Go suite, `go vet ./...`, and `git diff --check` passed after integrating the local-space ledger with all three recall paths. Tests cover concurrent reservations across SQLite connections, restart persistence, replaced staging roots, pinned-root cleanup, and local archive round trips. The ledger does not prevent uncoordinated writers from consuming disk space. It is not installed in production.

On 2026-12-15 at 11:39 IST, the recall recovery prototype added a shared/exclusive process lock and records source references and stage inodes. Recovery requires exclusive access and a held, verified source before removing an identified stage or clearing a missing-stage reservation. Local and SFTP store adapters hold their respective object locks. Tests cover cross-process exclusion, unavailable sources, replaced stages and interrupted cleanup. The SFTP tests use a local adapter. Other source writers still need a shared barrier, and Tier 3 source leasing is not implemented.

On 2026-12-15 at 14:24 IST, the remote quota collector passed the disposable Btrfs integration test over a pinned loopback SSH connection. The filesystem rejected writes beyond the test quota. The full race-enabled Go suite and vet passed. A read-only check of the shared USA host refused the unprovisioned quota scope. No production transfer or eviction was enabled.

On 2026-12-15 at 14:50 IST, the isolated catalog and Tier 2 recall installer passed the full race-enabled Go suite and a disposable mounted FUSE round trip. Integration fixtures cover negative coordinates, terrain, entities, POI and oversized chunks, concurrent recalls, cancellation, unavailable sources, conflicting local files, and recovery after an interrupted index commit. Access timestamps are recorded before opening and on release. No production mount or eviction was enabled.

On 2026-12-15 at 15:22 IST, the full race-enabled Go suite, disposable FUSE tests and vet passed with offline recovery and missing-manifest checks. The prototype journals retained remote copies after recall and blocks another move until guarded retirement succeeds. Retirement verifies the complete local bundle before removing its matching remote copy. A separate offline recovery guard holds the Paper startup and Chunky locks, checks the configured systemd service is stopped, and rejects FUSE-backed roots. Startup recovery rolls back unready moves after verifying the local copy or finishes ready moves after verifying the remote copy. Missing manifests are distinguished from absent object directories. These adapters require exclusive ownership of all other world writers and the opt-in patched Paper startup gate. They remain unwired to production.

On 2026-12-15 at 15:05 IST, an isolated retirement journal and guarded Tier 2 cleanup were added. Recall commits retain the remote identity and quota charge, and another move is blocked until retirement completes. Tests cover denied guards, changed local data, a lost removal acknowledgement, and quota-sample invalidation. Cleanup requires an exact local match. No live data was removed or transferred.

The offline guard now requires a held daemon lifecycle lock. A separate process cannot acquire the lock while recovery owns it, and closing the owner waits for outstanding leases. Tests cover replaced lock files, unsafe paths and a process exiting after source removal but before the index commit. The lock is advisory and must be shared by every daemon instance. No production daemon or world mount uses it yet.

At 15:49 IST, a disposable Paper/FUSE test exposed a handle-release deadlock under the eviction gate. The release path now records access while retaining the handle without waiting on that gate. The Paper test passed after the fix, including a loopback admission probe. Race tests cover failed access recording and unsafe object paths. SFTP locks now cover multiple store instances in one process and release unused entries. The full Go race suite and vet passed. No production eviction or transfer was enabled.

At 16:43 IST, the prototype added startup recovery for reservations left before a move begins. It verifies the unchanged local bundle before removing a matching published copy and releasing the reservation. Unrecognized reservations, changed source files and abandoned upload stages require review and block startup. The race suite, vet and a disposable loopback OpenSSH round trip passed. Production offload remains disabled. A read-only check found no enforced Fiesta-specific filesystem quota on the shared USA host.

## Offline index bootstrap — 2026-12-15

The isolated `fiesta-tier-bootstrap` command inventories all three dimensions and
atomically records each complete local region bundle. It requires a private
config, an explicit `-execute` flag, a stopped Paper service, the Paper startup
lock, the Chunky writer lock and the daemon lifecycle lock. It refuses unresolved
moves, missing indexed terrain, unsafe names and local files conflicting with a
remote marker. An interrupted run can resume without replacing existing rows.

Unknown access history is set to the observation time. Existing local rows
are marked observed again because Paper may have accessed them outside FUSE.
This does not establish a historical idle period. Keep all writers stopped
through reconciliation, bootstrap and verified FUSE mounting, and collect a
full idle window before considering eviction. The command does not mount,
transfer or remove world data. It has only been tested on disposable worlds.

The held Paper control lease now supplies fresh region access history and the
start of continuous healthy tracking. Both normal eviction and interrupted
removal require a full idle window across Paper and the index. A Paper restart
or tracking failure resets that window. The mover refreshes access evidence
after the final source scan. The companion Paper change is required.

## Guarded move and client recall — 2026-12-15

The disposable Paper/FUSE test now moves a complete synthetic bundle under the
Paper, descriptor and Chunky barriers, then verifies every restored member.
An optional loopback protocol client also joins a seeded world, receives the
restored target chunk, and checks the saved block through Paper. The race-enabled
run passed at 19:02 IST. The Paper teleport/block check took 207 ms and the
client received the chunk 3.899 seconds after login in that local run. The
object store was local and the quota collector was simulated. These timings
exclude Luna and internet latency and do not authorize production eviction.

At 19:19 IST the race-enabled disposable Paper/FUSE check also passed with a
real loopback OpenSSH SFTP store and a 30 GB Btrfs simple quota. An unavailable
SFTP endpoint left the remote marker intact, and six concurrent reads recovered
after the endpoint returned. A loopback client received the saved chunk 3.758 s
after login. This measured local test infrastructure, including the SSH server,
and does not establish real Luna latency or production readiness.

## Graceful restart and full runtime — 2026-12-17

The disposable test now starts the real runtime with nine FUSE mounts, moves a
complete synthetic region bundle through loopback OpenSSH under a Btrfs quota,
and checks every restored member. It stops Paper, checks that its control socket
is gone, remounts and starts Paper again with the same control directory. The
full runtime and Paper guard tests passed locally. The synthetic cold read took
about 86 ms on loopback.

The live host reported Btrfs quotas disabled at that check. The dedicated
offload volume described above was subsequently verified. Production offload
remains disabled pending rollout and recovery review.

## Guarded retirement — 2026-12-21

The disposable Paper/FUSE test passed with the pinned SFTP store and an
isolated filesystem. It verified a complete synthetic recall, guarded removal
of the retained remote copy, and restart. The cold read took about 10 seconds
in that run. This is host-side synthetic evidence and does not measure a
real player's connection or production load.

The optional scheduler can now consider one retained copy per interval when
remote headroom prevents a move. It uses the same guarded retirement as the
manual command, requires separate authorization, and retains changed or pinned
copies. Production eviction and automatic retirement remain disabled pending
review and rollout checks.

The disposable runtime fixture now checks that its synthetic remote object is
absent before starting and uses an initialized SFTP store to verify retirement
on both loopback and dedicated-volume runs. The loopback Paper/FUSE/SFTP run
passed with retirement enabled at 18:29 IST. The full Go race suite and vet
passed afterward. This test change does not enable production retirement.

## Remote recall checks — 2026-12-21

The SFTP read path now checks the store root once and reads the manifest and
directory listing concurrently. It still checks the object paths and verifies
the complete bundle hashes. The Go race suite and vet passed.

An isolated Paper/FUSE test moved and recalled a synthetic bundle through the
dedicated remote volume, retired the verified retained copy and restarted
successfully. The latest cold read took about 9.4 seconds. This single
host-side sample does not establish player latency or production readiness.
Production offload and eviction remain disabled.

A separate test copied three stable world files into an isolated sample,
uploaded and recalled them, and matched their hashes. The download took about
10.5 seconds. The source world was read only and the synthetic remote copy
was removed after verification.

## Streamed recall candidate — 2026-12-21

Dedicated-volume recalls can stream a checked bundle over one pinned SSH
channel. The remote reader is read-only and rejects symlinks and unexpected
members. The daemon validates the manifest against its index, hashes every
file and checks the remote process exit before installing the staged copy.
The stream is bounded to two minutes. Other quota modes retain SFTP reads.

The Go race suite and vet passed. An isolated Paper/FUSE test with the
dedicated remote volume passed recall, retained-copy retirement and restart.
Its synthetic cold read took 3.4 seconds in one run. A separate sample of
three copied world files passed hash verification after a 4.9-second download,
compared with 10.5 seconds for the earlier SFTP path. These are single
host-side samples and do not measure production player latency.

The isolated Paper/FUSE test also passed with a loopback Java client.
The client received the target chunk 22.5 seconds after login and Paper
verified the seeded block after 4.6 seconds of the restore request. The
client measurement includes login and other server processing. The SFTP
transport now closes the underlying SSH connection first and bounds session
lifetime. A stalled-server regression passed ten race-tested runs.

Production offload and eviction remain disabled. Independent review, a
stopped-writer layout migration, recovery validation and a monitored pilot
are still required before enabling them.

## Pre-generated cold-client fixture — 2026-12-22

An isolated Paper/FUSE test using the dedicated remote volume passed at
00:02 IST. The loopback client received the target chunk 7.681 seconds after
the teleport request, including 2.911 seconds after the target position.
Paper's send event preceded receipt by 10 ms. The fixture had pre-generated
a seven-by-seven chunk neighborhood. An earlier run with only the target
chunk seeded took 20.394 seconds from request to receipt.

The Go race suite and vet passed. These synthetic measurements exclude an
external player's network and do not establish production cold-load latency.
Production offload and eviction remain disabled.
