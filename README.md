# Fiesta Tiered Daemon

This is an isolated prototype for moving whole Minecraft region bundles between storage tiers while stock Paper keeps using normal region-file paths.

It is not connected to either live server. Do not mount it over a world or enable eviction.

## Current code

- `internal/regionfs` exposes marked remote files through FUSE and restores their full bundle before opening or unlinking a remote-only file. Remote markers take precedence over partial local copies, file operations for one region are serialized, and a successful unlink syncs the containing directory. A failed restore blocks that region until the bundle is verified and every remote marker is cleared. `internal/startup` wraps a catalog so transfer reconciliation runs before its mount preflight.
- `internal/index` stores region state in SQLite WAL mode. It tracks raw and stored hashes separately, records transfer phases and retained remote copies, and rejects invalid state changes. `transfer.Retirer` can remove a retained Tier 2 copy only after checking the local bundle under held safety barriers.
- `internal/bundle` scans terrain, entity, POI, and oversized-chunk files for one region. It rejects symlinks, changing files, invalid region headers, missing `.mcc` files referenced by a region header, and non-canonical filenames.
- `internal/osquota` validates that `btrfs inspect-internal rootid`, `btrfs subvolume show`, the subvolume-root inode, and the `btrfs quota status` path identify the same isolated target, then parses Btrfs simple-quota status and qgroup output for it. Its read-only collector uses fixed absolute command paths and checks subvolume identity before and after measurement. It rejects disabled or inconsistent quotas, other accounting modes, mismatched limits, and malformed data. It is not called by a live daemon. The quota proof must come from a dedicated subvolume containing all Fiesta-managed data, not only the world-region object directory.
- `internal/eviction` is a side-effect-free, deny-by-default gate evaluator for idle time, pins, fresh player/descriptor/quota evidence, held movement/FUSE and Chunky-writer barriers, validated bundles and headers, and Tier 2 high-water accounting including Git staging. Eviction also requires a fresh OS quota proof matching the configured hard limit and enough measured capacity for the candidate bundle. The caller must supply a proof for the dedicated subvolume that covers all Fiesta-managed storage.
- `internal/transfer` contains an isolated Tier 1-to-Tier 2 coordinator. It stages and verifies a complete bundle, rechecks the source under held safety barriers, conditionally publishes a durable ready marker against the last-access timestamp, removes source files through an idempotent filesystem adapter, and resumes interrupted cleanup. Its startup reconciler recovers interrupted Tier 2 moves and, when configured with the shared restorer, interrupted Tier 2 recalls before mount. Unsupported states fail closed. `internal/chunkylock` and `ChunkyGuard` hold a cross-process lock compatible with FiestaChunky's Java `FileChannel` lock across the transfer guard. The runtime assembles these guards for explicit pilots and an opt-in scheduler. No production service is configured.
- `internal/catalog` connects the durable index to each FUSE component. It validates remote markers and manifests before mount, records access on open and release, and recalls a whole region before creating a new member. `internal/recall` verifies the staged bundle and installs files without overwriting existing files, syncing file data and directories before publishing the local state. All component catalogs must share one restorer.
- `internal/objectstore` stages and verifies complete region bundles on a local filesystem, then publishes them by directory rename. Fetch returns a verified temporary bundle for a later installer. Fetch, verify, put, and delete serialize by region within the daemon process, preventing cleanup from removing an object while a recall copies it. It is not connected to SSH/SFTP or a remote host, and it does not independently enforce the shared Tier 2 quota.
- `internal/sftptransport` authenticates with a local SSH identity and a required pinned SHA-256 host-key fingerprint. It refuses servers without `fsync@openssh.com` and `posix-rename@openssh.com`. `internal/sftpstore` implements Tier 2 bundle put, verification, fetch, and verified removal over SFTP; uploads are read back and hashed before returning, and fetch rechecks the manifest and every member. Fetch uses the local-space ledger described below. Uncoordinated filesystem writers can still consume the reserve. The runtime can use the SFTP adapter after verifying the remote quota. It is not configured on a live host.
- `internal/tier3archive` packs and restores complete region bundles as Zstd level-19 archives with a checked manifest. It includes terrain, entities, POI, and referenced `.mcc` files, rejects unexpected archive paths and member hashes, and checks the local disk reserve before extraction. It only creates or reads local archive files; it has no rclone uploader, Google Drive authentication, remote quota reconciliation, or Tier 3 enable script.
- The index includes byte reservations with a 30,000,000,000-byte Tier 2 hard limit and a 28,000,000,000-byte high-water mark. It tracks externally measured bytes such as Git staging in the same arithmetic, and Tier 2 and Tier 3 reservations fail closed if that measurement is absent or more than 60 seconds old. Tier 3 can atomically settle a reservation with measured bytes for the Fiesta archive prefix and the rest of the Drive account; no remote measurement caller is wired yet. Noncritical reservations stop at high water; critical recalls may use the remaining hard-limit space.
- `internal/quota` can measure configured staging roots and refresh the Tier 2 external-usage snapshot. The walk rejects symlinks, overlapping roots, filesystem-boundary crossings, and files that change during the scan.
- `internal/sftpstore.MeasureAccountUsage` scans a configured Fiesta account root over pinned SFTP, separates logical Tier 2 file sizes from other account files, and reports shared-filesystem free space. It rejects symlinks and entries that change during the scan. `internal/quota.RefreshTier2AccountUsage` can report that snapshot to the index, and the runtime checks it before each planned move. It does not coordinate other writers, so it is measurement support rather than quota enforcement.
- Tier 3 has no connection or credentials. It remains unconfigured and disabled.

The index quota guard only works if every Tier 2 region write, archive staging write, and Git staging write uses the same quota index, and the external-usage scanner reports all existing staging files. No live roots are configured, no scheduled reporter or shared writer is connected, and no OS-enforced quota covering all Fiesta files has been verified. The eviction gate now blocks without quota evidence, but this code still does not enforce the USA cap in production.

The SFTP store has been exercised with local fixtures. A read-only check of the USA account confirmed that SFTP `statvfs` works and measured the shared filesystem. No current Fiesta-specific OS quota has been verified. The new pinned SSH quota collector was tested against a disposable Btrfs subvolume, not the live USA host. Remote directory durability after a host crash or power loss has not been verified, so this remains a transport prototype rather than a production mover.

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
-execute` requires a stopped managed Paper service, a bootstrapped index,
empty visible component directories, and a verified dedicated 30 GB remote
quota. Prepare and independently review the world layout and all writer
barriers before starting it. It does not move or reconfigure live worlds.
The backing and staging directories must share a filesystem. The state,
staging and control directories must be private. See the bootstrap command
and Paper integration instructions before preparing an isolated world.

The private JSON config takes `state_directory`, `staging_root`,
`control_directory`, `chunky_lock`, `paper_service`, `backing`, `visible`,
`min_free_bytes`, `allow_pilot`, and `remote`. Both directory maps contain
`overworld`, `nether`, and `end`. Each dimension has `region`, `entities`,
and `poi` directories. The remote object takes `address`, `username`,
`identity_file`, `host_key_sha256`, `host_key_algorithm`, `tier_root`, and
`account_root`. Keep the owned config file at mode 0600 outside Git. Use a
trusted host fingerprint and a minimum local reserve of 15 GiB.

After all mounts are ready, start the managed Paper service through its
patched startup gate. Keep `allow_pilot` false until a reviewed pilot is
approved. When explicitly enabled, the private same-user socket accepts
`pilot -state /absolute/state -dimension overworld -x REGION_X -z REGION_Z
-execute`. One request can move at most one 64 MiB bundle. It requires four
hours of idle evidence, a fresh quota proof, and the live Paper, descriptor,
FUSE and Chunky barriers. New regions are indexed during the next offline
startup. Local access timestamps are reset conservatively on startup. Failed staged moves require guarded recovery before mounting again.
Automatic transfers are disabled unless the private config explicitly sets
`allow_pilot` and an `automatic` object containing `target_free_bytes` and
`interval_seconds`. The interval must be 300–86400 seconds and the target must
cover the local reserve without exceeding filesystem capacity. Each pass
replans from current free space and shared remote usage, then attempts at most
one 64 MiB bundle through the same guards as the manual pilot. The current
Paper guard requires an empty server and can briefly reject logins. A busy
guard defers the attempt. An uncertain transfer stops scheduling for operator
review and may require offline recovery. No automatic remote retirement is
performed. Leave this option absent in production until the rollout gates
have been independently approved.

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

The coordinator requires a quota proof bound to the same pinned host, account, and Tier 2 root as the store before removing source files. The remote quota guard collects the proof before taking the Paper and Chunky barriers, and rejects it if it expires. The runtime connects the coordinator, remote transport, startup reconciler, catalog and opt-in scheduler. It has no production service configuration. The source remover requires caller-held barriers and has only been exercised against temporary fixtures. The Chunky lock adapter is tested against separate Go processes and Java `FileChannel`. These tests do not establish that transfers run today or that Paper, quota, player, and FUSE barriers can be safely acquired in production.

## Blockers before a production trial

- Read-only capacity checks on 2026-12-12 found limited headroom on the shared USA filesystem after preserving the 15 GiB free-space reserve. No Fiesta-specific allocation is verified; recheck before any transfer and require room for the complete candidate bundle.
- The prototype defaults to a 30 GB Tier 2 hard cap and a 28 GB high-water mark. Before each upload, the SFTP store requires the server's `statvfs` extension and preserves a 15 GiB free-space reserve; uploads are serialized within one store instance. The SFTP store also requires a fresh pinned SSH proof of the dedicated account subvolume and its configured hard limit before creating a stage. The OS quota must cover the shared Fiesta account's proxy, queue, backups, staging, and offload files together. The account must be configured to keep all those files in the subvolume.
- Before any transfer, the usage sample must cover all Fiesta-owned data sharing the USA disk, including proxy, queue, backups, object storage, and Git staging. The remote filesystem is shared and no Fiesta-specific OS quota has been verified, so production offload remains disabled.
- No retained check verifies a WireGuard path between the India and USA nodes.
- The catalog and recall installer are exercised with an isolated SQLite index, object store and disposable FUSE mount. They are not wired to a production process or live remote transport.
- The patched Paper 1.21.11 has been exercised against disposable FUSE mounts. Production integration, real-client latency and full crash/recovery testing remain unverified.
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

The account subvolume must contain all Fiesta-managed data, including proxy,
queue, backups and staging. Nested subvolumes and mounts are rejected. The
check cannot prove that services are configured to write only inside that
subvolume, so verify their paths with the host owner before any pilot.
The command does not enable quotas, transfer data or change services.
No production offload is enabled by this check.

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
