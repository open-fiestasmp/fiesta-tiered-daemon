# Fiesta Tiered Daemon

This is an isolated prototype for moving whole Minecraft region bundles between storage tiers while stock Paper keeps using normal region-file paths.

It is not connected to either live server. Do not mount it over a world or enable eviction.

## Current code

- `internal/regionfs` exposes marked remote files through FUSE and restores their full bundle before opening a file. Remote markers take precedence over partial local copies, and file operations for one region are serialized. A failed restore blocks that region until the bundle is verified and every remote marker is cleared. Mount requires a catalog startup-recovery check, but no production catalog or restart reconciliation exists yet; this must not be mounted over a live world.
- `internal/index` stores region state in SQLite WAL mode. It tracks raw and stored hashes separately, records transfer phases, and rejects invalid state changes.
- `internal/bundle` scans terrain, entity, POI, and oversized-chunk files for one region. It rejects symlinks, changing files, invalid region headers, missing `.mcc` files referenced by a region header, and non-canonical filenames.
- `internal/eviction` is a side-effect-free, deny-by-default gate evaluator for idle time, pins, fresh player/descriptor/quota evidence, a held movement/FUSE barrier, validated bundles and headers, and Tier 2 high-water accounting including Git staging. It trusts those inputs; the live evidence collectors and mover are not implemented. It is only a dry-run decision, cannot reserve storage or evict files, and a future mover must still make an atomic quota reservation and verify the copied bundle before removing any source.
- `internal/objectstore` stages and verifies complete region bundles on a local filesystem, then publishes them by directory rename. Fetch returns a verified temporary bundle for a later installer. It is not connected to SSH/SFTP, the index, a remote host, or an eviction path, and it does not enforce the shared Tier 2 quota.
- The index includes byte reservations with a 200,000,000,000-byte Tier 2 hard limit and 185,000,000,000-byte high-water mark. Noncritical reservations stop at high water; critical recalls may use the remaining hard-limit space.
- Tier 3 has no connection or credentials. It remains unconfigured and disabled.

The index quota guard only works if every Tier 2 region write, archive staging write, and Git staging write uses the same quota index. No live shared writer, OS-enforced allocation, or Tier 2 quota has been verified, so this code does not yet enforce the USA cap in production.

## Transfer ordering

For a move to a remote tier, the caller must:

1. Reserve the destination and staging bytes.
2. Copy the complete region bundle to staging and verify its raw and stored hashes.
3. Record the verified destination with `ReadyMove` while the source remains authoritative.
4. Acquire the eviction gate, confirm Paper has no open file handles for the bundle, publish durable markers, then unlink the source.
5. Call `CommitMove`; `ReadyMove` accounts the stored bytes and consumes the reservation.

If the process stops after the remote copy is verified, the source remains available or the ready marker points to the verified copy. Before `ReadyMove`, a failed attempt uses `AbortMove` and releases its reservation. After `ReadyMove`, keep the pending marker until the verified remote object has been removed, then use `AbortReadyMove` to release its accounted bytes. If remote cleanup fails, leave the ready marker in place. Never remove the only verified copy.

For recall, reserve local space first, fetch the entire bundle to a temporary directory, verify every file and the bundle manifest, atomically install it, then call `CommitRecall`. Keep the remote copy until the restored local bundle has been checked.

The code does not yet implement these callers or crash-recovery reconciliation. The sequence above is a contract for the next implementation stage, not a claim that transfers run today.

## Blockers before a production trial

- The current India filesystem is nearly full, so there is no room for the required full baseline backup or safe restore testing.
- The USA host does not have a verified 200 GB Fiesta allocation or a quota shared with Git staging.
- Oracle does not have a verified WireGuard path to the USA host.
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
