# Fiesta Tiered Daemon

This is an isolated prototype for moving whole Minecraft region bundles between storage tiers while stock Paper keeps using normal region-file paths.

It is not connected to either live server. Do not mount it over a world or enable eviction.

## Current code

- `internal/regionfs` exposes marked remote files through FUSE and restores their full bundle before opening or unlinking a remote-only file. Remote markers take precedence over partial local copies, file operations for one region are serialized, and a successful unlink syncs the containing directory. A failed restore blocks that region until the bundle is verified and every remote marker is cleared. `internal/startup` wraps a catalog so transfer reconciliation runs before its mount preflight.
- `internal/index` stores region state in SQLite WAL mode. It tracks raw and stored hashes separately, records transfer phases, rejects invalid state changes, and lists every non-stable region for the player movement guard even if its bundle manifest is incomplete. Access timestamps are monotonic so an older delayed batch cannot make a region appear idle sooner.
- `internal/bundle` scans terrain, entity, POI, and oversized-chunk files for one region. It rejects symlinks, changing files, invalid region headers, missing `.mcc` files referenced by a region header, and non-canonical filenames.
- `internal/eviction` is a side-effect-free, deny-by-default gate evaluator for idle time, pins, fresh player/descriptor/quota evidence, a fresh Paper loaded-region snapshot under a held chunk-load barrier, held movement/FUSE and Chunky-writer barriers, validated bundles and headers, and Tier 2 high-water accounting including Git staging. It denies a move if the candidate region still has Paper-loaded chunks. It trusts those inputs; live evidence collectors are not implemented.
- `internal/transfer` contains an isolated Tier 1-to-Tier 2 coordinator. It stages and verifies a complete bundle, rechecks the source under held safety barriers, conditionally publishes a durable ready marker against the last-access timestamp, removes source files through an idempotent filesystem adapter, and resumes interrupted cleanup. Its startup reconciler can recover Tier 2 moves and explicitly wired Tier 2 or Tier 3 recalls before mount; unresolved states remain blocked. `internal/chunkylock` and `ChunkyGuard` hold a cross-process lock compatible with FiestaChunky's Java `FileChannel` task lock across the transfer guard. They are not wired to a production guard, scheduler, remote transport, or service.
- `internal/transfer.Tier3Mover` now coordinates an idle Tier 2-to-Tier 3 move: fetch and pack the full bundle, refresh remote quota, reserve the archive bytes, upload and verify the cold object, atomically publish the index marker against a fresh quota reading, then remove the Tier 2 bundle. Startup reconciliation can resume an interrupted Tier 3 move when this mover is injected. Tier 2 deletion is resumable after partial SFTP cleanup and refuses changed or unexpected remaining files. These are isolated components with fake-store tests; no scheduler, production catalog, daemon process, or live remote wiring calls them.
- `internal/objectstore` stages and verifies complete region bundles on a local filesystem, then publishes them by directory rename. Fetch returns a verified temporary bundle for a later installer. Fetch, verify, put, and delete serialize by region within the daemon process, preventing cleanup from removing an object while a recall copies it. It is not connected to SSH/SFTP or a remote host, and it does not independently enforce the shared Tier 2 quota.
- `internal/sftptransport` authenticates with a local SSH identity and a required pinned SHA-256 host-key fingerprint. It refuses servers without `fsync@openssh.com` and `posix-rename@openssh.com`. `internal/sftpstore` implements Tier 2 bundle put, verification, fetch, and verified removal over SFTP; uploads are read back and hashed before returning, and fetch rechecks the manifest and every member. Fetch checks for 15 GiB of free space after the bundle at its start, but concurrent restores and unrelated writes can still consume that space because there is no durable Tier 1 reservation system yet. These adapters are not wired to a daemon or live host.
- `internal/recall` restores a whole Tier 2 or Tier 3 bundle under a required Paper/file-writer guard. It checks the index, remote manifest, every staged file, and the final installed bundle; uses same-filesystem no-replace renames; and can retry after partial installation without replacing mismatched local data. Tier 3 requires both an enabled index and an injected fetch-and-unpack adapter. This is prototype code, not production wiring.
- `internal/tier3archive` packs and restores complete region bundles as Zstd level-19 archives with a checked manifest. It includes terrain, entities, POI, and referenced `.mcc` files, rejects unexpected archive paths and member hashes, and checks the local disk reserve before extraction.
- `internal/tier3remote` is an rclone command adapter for content-addressed archive upload/readback and fetch. It checks duplicate Drive object names, streams remote bytes through SHA-256, removes only its own verified staging object after confirming the final object, reads account quota plus prefix usage, and counts staging objects in the prefix. It has no OAuth credentials, no Drive account has been contacted, and its caller must hold a fresh quota reservation. The adapter never deletes a Tier 2 source. `config.example.json` keeps Tier 3 disabled; `scripts/enable-tier3-gdrive.sh` requires an explicit runtime-ready flag and a successful quota probe before changing a private local config.
- `internal/helperipc` implements the bounded v1 Unix-socket protocol used by the Paper helper for player and loaded-region snapshots, access batches, recall, status, and pin requests. It validates request size, timestamps, dimensions, coordinates, and socket permissions, and does not log request data. `internal/helperbackend` connects it to the SQLite index: it returns guarded regions intersecting a 15-second velocity projection plus a 1,200-block radius, queues idempotent recall requests with a cooldown, records monotonic access times, and permits pins only on active local regions. Loaded-region snapshots are informational and expire after five seconds; they do not acquire a Paper chunk-load barrier and cannot authorize eviction. The recall queue is injected; no daemon executable, worker, or socket service exists yet.
- The index includes byte reservations with a 200,000,000,000-byte Tier 2 hard limit and 185,000,000,000-byte high-water mark. It tracks externally measured bytes such as Git staging in the same arithmetic, and Tier 2 and Tier 3 reservations fail closed if that measurement is absent or more than 60 seconds old. `ReadyMoveExternal` settles Tier 3 usage from a fresh measurement, and a committed Tier 3 move releases its Tier 2 usage only after the caller has removed the verified warm source. No daemon caller is wired yet. Noncritical reservations stop at high water; critical recalls may use the remaining hard-limit space.
- `internal/quota` can measure configured staging roots and refresh the Tier 2 external-usage snapshot. The walk rejects symlinks, overlapping roots, filesystem-boundary crossings, and files that change during the scan.
- Tier 3 has no account connection or credentials. It remains unconfigured and disabled. The rclone adapter and local enable script are not connected to a daemon or production startup recovery; setting the sample runtime-ready flag is not authorization to enable production offload.

The index quota guard only works if every Tier 2 region write, archive staging write, and Git staging write uses the same quota index, and the external-usage scanner reports all existing staging files. No live roots are configured, no scheduled reporter or shared writer is connected, and no OS-enforced Tier 2 quota has been verified, so this code does not yet enforce the USA cap in production.

The SFTP store has only been exercised through a temporary local-filesystem adapter. No SFTP connection to the USA node or live quota has been tested. Remote directory durability after a host crash or power loss has not been verified, so this remains a transport prototype rather than a production mover.

## Transfer ordering

For a move to a remote tier, the caller must:

1. Scan the complete region bundle and reserve the destination bytes.
2. Copy the bundle and verify its file and manifest hashes while Tier 1 remains authoritative.
3. Acquire the movement, Paper/FUSE, and Chunky-writer barriers; take fresh player, descriptor, and quota snapshots; rescan the source; and recheck that it remains idle, unpinned, and unchanged.
4. Atomically publish the ready marker and account for the verified copy, conditional on the access timestamp still matching the one checked under the barrier.
5. Remove only source members that still match the durable manifest, sync their directories, then call `CommitMove`.

If the process stops before the ready marker, Tier 1 remains authoritative and a retry can resume or abandon the staged copy. After the marker is durable, retry verifies Tier 2 and finishes idempotent source cleanup before committing. Never remove the only verified copy.

For recall, reserve local space first, fetch the entire bundle to a temporary directory, verify every file and the bundle manifest, atomically install it, then call `CommitRecall`. Keep the remote copy until the restored local bundle has been checked.

The coordinator is only an isolated prototype: its production guard, remote transport, scheduler, and startup reconciler are not wired to a production catalog. The source remover requires caller-held barriers and has only been exercised against temporary fixtures. The Chunky lock adapter is tested against separate Go processes and Java `FileChannel`, but has no live lock path or production caller. These tests do not establish that transfers run today or that Paper, quota, player, and FUSE barriers can be safely acquired in production.

## Blockers before a production trial

- Earlier read-only checks reported little free space on the India node; this working session has not refreshed production capacity. Take no baseline or restore action until free space is measured.
- No retained check verifies a 200 GB Fiesta allocation on the USA node or a quota shared with Git staging.
- The current RFC sets a 200 GB Tier 2 cap, while the earlier Luna-use instruction capped all Fiesta use at 80–100 GB including proxy and staging. Treat that allocation as unresolved; neither prototype arithmetic nor available shared disk is an OS-enforced quota.
- No retained check verifies a WireGuard path between the India and USA nodes.
- The FUSE catalog is still a test interface. It is not connected to the SQLite index or a remote transport.
- Stock Paper 1.21.11 has not been exercised against this mount. The Paper helper plugin, movement guard, player proximity checks, backup restore test, and post-crash recovery are not implemented.
- Paper's live region-file cache remains at its existing value. Do not change it until a full backup and a controlled compatibility test are available.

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
