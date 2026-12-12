# Implementation status

Updated 2026-12-12 10:57 IST. This repository is an isolated prototype. It is not installed on either game server and must not be mounted over a live world.

## Present in the prototype

- A SQLite WAL index for region states, manifests, transfer phases, and atomic byte reservations. Tier 2 uses the RFC's 200,000,000,000-byte ceiling and 185,000,000,000-byte high-water mark. Tier 2 and Tier 3 reservations fail closed without an external usage sample newer than 60 seconds. Tier 3 can atomically settle a transfer against measured bytes for its archive prefix and other account usage; no remote measurement caller exists yet. These application checks are not OS-enforced quotas, and the production Tier 2 allocation remains unresolved against the earlier 80–100 GB shared-use limit.
- An external-usage scanner helper for configured staging directories. It has no live roots or periodic scheduler yet.
- A whole-region scanner for terrain, entities, POI, and external `.mcc` chunk files. It checks stable file metadata, hashes, region headers, sidecar references, and canonical names.
- A local filesystem object store that stages and verifies complete bundles. Per-region fetch/verify/put/delete operations serialize within the daemon process so object cleanup cannot remove a bundle during recall. It does not connect to another host.
- A pinned-host-key SSH/SFTP client and Tier 2 store. It requires the OpenSSH `fsync` and POSIX rename extensions, uploads full region bundles to a unique staging directory, verifies every member before publication, and reads the published object back before returning. Fetch checks that estimated post-fetch free space stays above 15 GiB. This is a point-in-time check, not a reservation; concurrent restores or unrelated writes can consume the space. A loopback SSH test checks key pinning and fails closed when the SFTP server lacks `fsync`; bundle-transfer tests use a local filesystem adapter. No remote endpoint has been contacted.
- A local Tier 3 archive codec that packs/restores a whole region bundle as a Zstd level-19 archive with an embedded manifest. It rechecks source stability, hashes restored members, rejects unexpected tar paths, and checks local free space before extraction. Round-trip tests include terrain, entities, POI, and `.mcc` sidecars. It does not upload to Drive or provide remote quota accounting.
- A FUSE prototype that favors durable remote markers over partial local restores, serializes operations by region, and requires a startup-recovery preflight before mounting. Remote-only unlinks restore the complete region before deleting the requested local member, then sync the parent directory; failed restores preserve the remote marker.
- An isolated Tier 1-to-Tier 2 transfer coordinator with retry paths for interrupted copies and removals. It revalidates the bundle under the guard, checks the access timestamp atomically when publishing the ready marker, verifies the complete Tier 2 bundle, and leaves the source authoritative until that marker is durable. Synthetic tests cover denied gates, staged-copy source changes, access races, and recovery after a partial unlink.
- A Chunky lock adapter that uses the same whole-file POSIX record lock as FiestaChunky's Java `FileChannel` task lock. `ChunkyGuard` holds this lock together with the player/FUSE guard through source removal. The Go lock was tested across processes and against a Java `FileChannel` probe.
- A side-effect-free eviction gate evaluator. It trusts caller-supplied snapshots; the caller must hold player movement, FUSE/Paper file-access, and Chunky-writer barriers while final validation and removal run.
- An index query that enumerates unfinished moves and a startup reconciler that can finish interrupted Tier 1-to-Tier 2 operations before the FUSE mount preflight. The mount-catalog wrapper fails closed on reconciliation errors, and the reconciler deliberately blocks unresolved Tier 3 and recall states because those recovery paths are not implemented.
- Tier 3 has no credentials or transport and is disabled in the index.

## Not implemented

- A production catalog that connects the SQLite index, FUSE, SFTP store, and transfer coordinator. No remote handshake, live host quota, shared staging accounting, or remote crash durability has been tested.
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

At 10:57 IST on 2026-12-12, `go test -count=1 -race ./...`, `go vet ./...`, and `git diff --check` passed. Gitleaks 8.30.1 scanned the worktree and all 14 existing Git commits with no findings. Tests use synthetic files, local Zstd archive round trips, quota settlement cases, a loopback SSH handshake, and a local filesystem SFTP adapter; they do not establish successful SFTP or Drive transfers, quota enforcement, remote crash durability, stock Paper compatibility, or production readiness.
