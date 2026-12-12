# Implementation status

Updated 2026-12-12. This repository is an isolated prototype. It is not installed on either game server and must not be mounted over a live world.

## Present in the prototype

- A SQLite WAL index for region states, manifests, transfer phases, and atomic Tier 2 byte reservations. The configured Tier 2 ceiling is 200,000,000,000 bytes and its high-water mark is 185,000,000,000 bytes. These application checks do not enforce a host-wide quota by themselves.
- A whole-region scanner for terrain, entities, POI, and external `.mcc` chunk files. It checks stable file metadata, hashes, region headers, sidecar references, and canonical names.
- A local filesystem object store that stages and verifies complete bundles. It does not connect to another host.
- A FUSE prototype that favors durable remote markers over partial local restores, serializes operations by region, and requires a startup-recovery preflight before mounting. Failed restores remain blocked in-process.
- A side-effect-free eviction gate evaluator. It trusts caller-supplied snapshots and reports reasons; it does not inspect Paper, players, descriptors, quota, or files and cannot move or delete anything.
- Tier 3 has no credentials or transport and is disabled in the index.

## Not implemented

- A production catalog that connects the SQLite index, FUSE, and object store.
- Durable startup reconciliation after a process crash. The current failed-restore barrier is in memory only.
- An SSH/SFTP transport, daemon process, service unit, safe Paper helper plugin, player-movement IPC, or live proximity/file-descriptor collectors.
- An operating-system quota shared by region objects, Git backups, and temporary staging on the USA host.
- Integration with the existing Git world-archive staging process, or the Tier 3 Drive uploader and enable script.
- Stock Paper compatibility, outage/restart/corruption/full-disk tests, or real-client cold-load and latency checks.

## Deployment gate

Do not enable production eviction or offload until a full baseline backup succeeds with the required free-space reserve, the USA allocation and shared hard quota are independently enforced, startup recovery survives crash tests, exact-head Paper integration tests pass, and a small monitored client trial has a rollback path. No production pilot is authorized by this prototype or its unit tests.

## Checks

Local `go test -race ./...` and `go vet ./...` pass. GitHub Actions also passed the race tests and vet for the current implementation commits. These results cover synthetic data and do not establish production readiness.
