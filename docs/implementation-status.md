# Implementation status

Updated 2026-12-13 06:05 IST. This repository is an isolated prototype. It is not installed on either game server and must not be mounted over a live world.

## Present in the prototype

- A SQLite WAL index for region states, manifests, transfer phases, and atomic byte reservations. Tier 2 uses an 80,000,000,000-byte hard limit and a 75,000,000,000-byte high-water mark. Tier 2 and Tier 3 reservations fail closed without an external usage sample newer than 60 seconds. Tier 3 can atomically settle a transfer against measured bytes for its archive prefix and other account usage; no remote measurement caller exists yet. These application checks are not OS-enforced quotas, and no Fiesta-specific Luna quota has been verified.
- An external-usage scanner helper for configured staging directories. It has no live roots or periodic scheduler yet.
- A read-only SFTP account usage scan that separates logical Tier 2 file sizes from other files under a Fiesta account root, records filesystem free space, and rejects symlinks or changed entries. A helper can report the snapshot to the quota index; no scheduler or shared-writer barrier uses it yet, and logical sizes do not verify allocated disk usage or an OS quota.
- A whole-region scanner for terrain, entities, POI, and external `.mcc` chunk files. It checks stable file metadata, hashes, region headers, sidecar references, and canonical names.
- A local filesystem object store that stages and verifies complete bundles. Per-region fetch/verify/put/delete operations serialize within the daemon process so object cleanup cannot remove a bundle during recall. It does not connect to another host.
- A pinned-host-key SSH/SFTP client and Tier 2 store. It requires the OpenSSH `fsync` and POSIX rename extensions, uploads full region bundles to a unique staging directory, verifies every member before atomic publication, and checks the final object if publication reports an ambiguous rename error. Fetch checks that estimated post-fetch free space stays above 15 GiB. This is a point-in-time check, not a reservation; concurrent restores or unrelated writes can consume the space. A loopback SSH test checks key pinning and fails closed when the SFTP server lacks `fsync`. Earlier tagged Luna runs completed a synthetic bundle upload, verification, usage scan, fetch, hash check, and verified deletion in about 168 seconds and, in a later code iteration, about 134 seconds. Both used a roughly 37 KB fixture. The metadata-read changes in this update have passed local tests but have not been measured against Luna. The fixture used a unique temporary directory, which was removed. Its test-only local reserve override applies only before the tiny temporary fetch; separate unit coverage checks the 15 GiB reserve gate. No Fiesta-specific OS quota, remote crash durability, or production throughput has been verified.
- A local Tier 3 archive codec that packs/restores a whole region bundle as a Zstd level-19 archive with an embedded manifest. It rechecks source stability, hashes restored members, rejects unexpected tar paths, and checks local free space before extraction. Round-trip tests include terrain, entities, POI, and `.mcc` sidecars. It does not upload to Drive or provide remote quota accounting.
- A FUSE prototype that favors durable remote markers over partial local restores, serializes operations by region, and requires a startup-recovery preflight before mounting. Remote-only unlinks restore the complete region before deleting the requested local member, then sync the parent directory; failed restores preserve the remote marker.
- An isolated Tier 1-to-Tier 2 transfer coordinator with retry paths for interrupted copies and removals. It revalidates the bundle under the guard, checks the access timestamp atomically when publishing the ready marker, verifies the complete Tier 2 bundle, and leaves the source authoritative until that marker is durable. Synthetic tests cover denied gates, staged-copy source changes, access races, and recovery after a partial unlink.
- A Chunky lock adapter that uses the same whole-file POSIX record lock as FiestaChunky's Java `FileChannel` task lock. `ChunkyGuard` holds this lock together with the player/FUSE guard through source removal. The Go lock was tested across processes and against a Java `FileChannel` probe.
- A side-effect-free eviction gate evaluator. It trusts caller-supplied snapshots; the caller must hold player movement, FUSE/Paper file-access, and Chunky-writer barriers while final validation and removal run.
- An index query that enumerates unfinished moves and a startup reconciler that can finish interrupted Tier 1-to-Tier 2 operations before the FUSE mount preflight. The mount-catalog wrapper fails closed on reconciliation errors, and the reconciler deliberately blocks unresolved Tier 3 and recall states because those recovery paths are not implemented.
- Tier 3 has no credentials or transport and is disabled in the index.

## Not implemented

- A production catalog that connects the SQLite index, FUSE, SFTP store, and transfer coordinator. A pinned remote handshake and one synthetic SFTP round-trip have passed, but live host quota, shared staging accounting, and remote crash durability remain unverified.
- Production catalog wiring for startup reconciliation and crash recovery across all transfer and restore phases. The helper currently handles Tier 1-to-Tier 2 moves only; Tier 3 and recall states keep mount blocked.
- A daemon process, service unit, safe Paper helper plugin, player-movement IPC, live Chunky lock path/configuration, live proximity/file-descriptor collectors, or production catalog wiring for the SFTP store.
- A production guard, scheduler, and live-root wiring. The local source remover assumes caller-held player/FUSE/Chunky barriers and is only tested against temporary fixtures.
- Live staging-root configuration and scheduling, integration that makes every writer reserve from the same index, and an operating-system quota on the USA host. Until these pieces are in place, the shared hard cap is not enforced.
- A durable local-space reservation shared by concurrent region recalls.
- Integration with the existing Git world-archive staging process, the Tier 3 Drive uploader, remote quota reconciliation, and the enable script.
- Stock Paper compatibility, remote SFTP outage/restart/corruption/full-disk tests, or real-client cold-load and latency checks.

## Deployment gate

Do not enable production eviction or offload until a full baseline backup succeeds with the required free-space reserve, the USA allocation and shared hard quota are independently enforced, startup recovery survives crash tests, exact-head Paper integration tests pass, and a small monitored client trial has a rollback path. No production pilot is authorized by this prototype or its unit tests.

## Checks

The most recent previously measured Luna round-trip used only synthetic data and took about 134 seconds; the metadata-read changes in this update have not had a new remote timing run. On 2026-12-13 at about 06:02 IST, `GOMAXPROCS=2 go test -race -count=1 ./...` and `GOMAXPROCS=2 go vet ./...` passed. The current checks do not prove an OS-enforced quota, remote crash durability, stock Paper compatibility, or acceptable production cold-load latency. No production world data has been transferred or evicted, and production eviction remains disabled.
