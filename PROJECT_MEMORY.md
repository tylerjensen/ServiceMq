# Project Memory — ServiceMq fork (MPCoreDeveloper)

Internal operational notes for the MPCoreDeveloper fork of [tylerjensen/ServiceMq](https://github.com/tylerjensen/ServiceMq).
Last updated: 2026-11-29.

## Repos & remotes
- Workspace: `d:\repos\MPCoreDeveloper\ServiceMq` — main work branch `feature/sharpcoredb-provider`
- `fork`  = https://github.com/MPCoreDeveloper/ServiceMq.git (we can push here)
- `origin` = https://github.com/tylerjensen/ServiceMq.git (Tyler — **READ-only for us**, `push: false`)

## Sync status (2026-11-29)
- `origin/master` = `207bab4` "ignore local build artifacts", on top of `bec00d8` "Fix async queue reliability and prepare 7.4.0 release".
- `master` = `d2b67c4` = merge of `origin/master` into the fork master. **The only diff against upstream is `PROJECT_MEMORY.md`** — we carry everything from upstream master.
- `feature/sharpcoredb-provider` = `d2b67c4` (fast-forwarded onto `master`). PR #2 was already merged upstream, so the branch no longer holds unique code.
- `fork/master` and `fork/feature/sharpcoredb-provider` are pushed; `fork/dev` = `origin/dev` = `3546956` (untouched).
- Upstream has **no git tags** (`git ls-remote --tags origin` is empty), so the `v*` trigger of the publish workflow has never fired. Releases are cut from `master` commits.
- Local validation on `d2b67c4`: `dotnet build src/ServiceMq.slnx -c Release` OK (0 warnings / 0 errors) and `dotnet test src/ServiceMq.slnx -c Release` = **63 passed** (`ServiceMq.Tests`, net8.0) + **43 passed** (`ServiceMq.Tests.SharpCoreDb`, net10.0), 0 failed.

## NuGet status (verified 2026-11-29 via api.nuget.org)
- The complete **7.4.0 train is live**: `ServiceMq` 7.4.0, `ServiceMq.Sqlite` 7.4.0 and `ServiceMq.SharpCoreDb` 7.4.0.
- `ServiceMq.SharpCoreDb` versions on nuget.org: **7.1.0 and 7.4.0 only**. `7.1.1 / 7.2.0 / 7.3.0` were never published, so 7.4.0 is the first SharpCoreDB package carrying the 2.0.0.3 engine, the async API and **the logo** — the 7.4.0 nuspec contains `<icon>docs/images/servicemq-logo.png</icon>`.
- The 7.4.0 nuspec has `<repository type="git" commit="bec00d83…">` = upstream `bec00d8`, so it was packed from upstream `master` (which already contains our PR #2 work through merge `6d27109`). The fork `NUGET_API_KEY` workflow was not involved.
- nuget.org ownership of `ServiceMq`, `ServiceMq.Sqlite` and `ServiceMq.SharpCoreDb` is with **`tylerjensen`**; MPCoreDeveloper is only a **contributor** (see the release-route section below). A push from the fork workflow returns 401, and pushing an existing upstream version is pointless (`--skip-duplicate`).
- `ServiceMq` (core) shows the same gap: 7.0.0, 7.1.0, 7.4.0 — no 7.2.0 / 7.3.0.
- `Authors: MPCoreDeveloper` in the catalog is still only the csproj `<Authors>` tag, NOT ownership.

## Release route — ownership is Tyler's (confirmed by the fork owner, 2026-11-29)
- The nuget.org packages (`ServiceMq`, `ServiceMq.Sqlite`, `ServiceMq.SharpCoreDb`) are **owned by `tylerjensen`**. MPCoreDeveloper is only a **contributor**: contributor on the repository (`author_association: CONTRIBUTOR` on PR #2, which `tylerje` merged) and contributor to the packages, **not an owner**.
- Consequences: (a) we cannot merge a PR into `tylerjensen/ServiceMq` ourselves; (b) the fork `publish-nuget.yml` (`NUGET_API_KEY`) cannot publish these packages — nuget.org answers 401, and `--skip-duplicate` only hides that for versions that already exist.
- Only two release paths: **Tyler publishes** (how 7.1.0 and the complete 7.4.0 train shipped), or **Tyler adds MPCoreDeveloper as co-owner** on each package page (Manage owners → add), after which the fork workflow can push.
- Practical consequence for `ServiceMq.SharpCoreDb` **8.0.0** (`net11.0` + SharpCoreDB `2.2.0`, already on fork `master`): it only reaches nuget.org through a PR to `tylerjensen/ServiceMq` that Tyler merges and packs/publishes. It will never appear from our CI alone, so do not advertise 8.0.0 as installable before it is listed on nuget.org.

## Dependency baseline (2026-11-29)
- Pinned versions after the package sweep: `Newtonsoft.Json` 13.0.4 and `ServiceWire` 7.0.0 (both already newest), `Microsoft.Data.Sqlite` **10.0.15** (newest with a `netstandard2.0` group — 11.0.0 is `net10.0`-only and cannot be used while `ServiceMq.Sqlite` targets `netstandard2.0;net8.0`), `SharpCoreDB` **2.2.0**, `Microsoft.NET.Test.Sdk` **18.12.0**, `xunit.v3` **4.0.3**, `xunit.runner.visualstudio` **4.0.1**.
- **`ServiceMq.SharpCoreDb` now targets `net11.0`** (was `net10.0`) and is versioned **8.0.0** (was 7.4.0), because SharpCoreDB 2.1.0 and later ship a `net11.0` assembly only; the `net10.0` / C# 14 line stays on the 2.0.0.x packages. `ServiceMq.Benchmarks` and `ServiceMq.Tests.SharpCoreDb` follow to `net11.0`; `ServiceMq` and `ServiceMq.Sqlite` keep `netstandard2.0;net8.0`.
- Consequences: **8.0.0 is not on nuget.org** — 7.4.0 stays the newest published SharpCoreDb package and the last one that runs on .NET 10. CI `DOTNET_VERSION` is `11.0.x` in both workflows, and the Sonar workflow also installs `8.0.x` because `ServiceMq.Tests` is `net8.0`. Publishing 8.0.0 is Tyler's call: a PR to upstream plus his merge/publish, or co-ownership on nuget.org (see the release-route section above).
- Verified after the sweep: `dotnet build src/ServiceMq.slnx -c Release` = 0 warnings / 0 errors; `dotnet test` = 63 passed (net8.0) + 48 passed (net11.0); `dotnet pack` produces `ServiceMq.SharpCoreDb.8.0.0.nupkg` with `lib/net11.0` and a `SharpCoreDB 2.2.0` dependency.

## SharpCoreDB validation after the 2.2.0 / .NET 11 move (2026-11-29)
- Coverage audit of `src/ServiceMq.Tests.SharpCoreDb`: **48 tests** in three files — contract (`GetKeys` ordinal ordering, move/purge semantics, empty values, encryption at rest, concurrency), robustness (manifest tampering and format validation, exclusive ownership lock, fault-injected Move/Write/Delete/Purge, envelope tampering, tombstones and compaction generations, leftover generation cleanup) and storage (persistence across instances, append/overwrite, end-to-end sync and async through `MessageQueue`).
- **Gap found and closed:** no test ever passed a non-null `DatabaseConfig`, so `WithBatchEncryption`'s reflective copy of the init-only config — the one place where reflection meets the SharpCoreDB API, and the most likely thing to break silently on an engine bump — never executed. Added:
  - `ExplicitDatabaseConfig_IsAppliedAndSurvivesReopen` — the explicit config wins over the fast new-store marker (no `"engine": "fast"`) and the store round-trips across a reopen.
  - `ExplicitDatabaseConfig_CannotDisableAtRestEncryption` — a caller passing `EnableBatchEncryption = false` is overridden by the forced value and no plaintext reaches disk.
  - `AsyncSurface_HonorsCancellation_AndLeavesStoreUsable` — a pre-canceled token throws before mutating anything and the instance (and engine handle) stays usable.
  - `PageBasedEngine_SurvivesReopen` — an explicitly opted-in `StorageEngineType.PageBased` store keeps its keys, tombstones, moves and statistics across a reopen (see the doc correction below).
  - `PageBasedEngine_Compaction_SurvivesReopen` — compaction swaps the active table for a new generation on a PageBased store, survives the reopen that follows, and leaves no `queue_items.*` data file of the previous generation behind.
- **Stale doc corrected (2026-11-29):** the provider README and the `DefaultNewStoreConfig` comment claimed the PageBased engine's primary-key index "is not rebuilt on reopen — `FindByPrimaryKey` returns null". That was true of the 2.0.0.x engine but is **no longer true in 2.2.0**: a standalone probe (write → delete → move → dispose → reopen) showed correct keys, reads, statistics and post-reopen writes for PageBased, and the raw engine's `FindByPrimaryKey`/`Select` return the rows after a reopen. PageBased stays a non-default *for performance*, not correctness: the engine documents `UPDATE` at ~26K ops/sec versus ~245K on the fixed-width columnar path, and `StorageEngineType.Auto` no longer selects it.
- **Root cause of the "net11 is not faster" question, found 2026-11-29 (provider bug, fixed in 8.0.0):** `IQueueTable.Flush()` called `IDatabase.Flush()` for every `FlushToDisk` write/append/move/delete. SharpCoreDB's `Database.Flush()` calls `SaveMetadata()` **unconditionally** (`Database.Core.cs`, ignores `_metadataDirty`), which re-serializes every table's schema to JSON and rewrites `meta.dat` — on every row. Fix: the wrapper flushes only the table's storage engine, and the schema is persisted through a new `IQueueTable.SaveSchema()` at open and after compaction (plus the existing `database.Flush()` in `Dispose`). Effect: durable write 1,368 → **2,271** ops/sec, append 1,301 → **2,157**, move 669 → **1,102**, delete 1,346 → **2,182** (all NTFS); on ReFS the same change took durable writes from 184 → **2,127** ops/sec, because the per-row `meta.dat` overwrite was the 7× ReFS cliff.
- **Engine finding to raise upstream (SharpCoreDB):** `Database.Flush()` should honor `_metadataDirty` (or skip `SaveMetadata()` when no DDL happened) and/or serialize only changed tables. As it stands, any caller that flushes per operation pays a full metadata rewrite; on ReFS that is ~5-6 ms versus ~0.8 ms on NTFS. Also worth flagging: 2.2.0 flipped `EnableAtRestRecordEncryption` to `true` by default, which costs ~40 % of point-read throughput (84,296 → 139,825 reads/sec when off) and was undocumented in the release notes we could find.
- **Read regression explained and documented:** the 7.4.0 → 8.0.0 point-read drop (−23 %) is entirely the at-rest record-encryption default. Turning it off restores and exceeds 7.4.0 (139,825 vs 132,592 reads/sec). It is a real security trade (with it off, queue key names/areas/timestamps are plaintext in the data file), so the provider keeps the secure default and documents the opt-out instead of forcing it.
- **Engine issues filed upstream (2026-11-29):** [#532](https://github.com/MPCoreDeveloper/SharpCoreDB/issues/532) — `Database.Flush()` rewrites all table metadata unconditionally (`SaveMetadata()` ignores `_metadataDirty`), ~1.45 ms/op on NTFS and ~25 ms/op on ReFS; and [#531](https://github.com/MPCoreDeveloper/SharpCoreDB/issues/531) — `EnableAtRestRecordEncryption` flipped to `true` in 2.2.0 (was `false` in 2.0.0.x), costing ~40 % of point-read throughput and undocumented. Both are cross-linked and contain the measurements, the code locations and a reproduction; #532 additionally records that the `ITable.Flush()` durability path survived a hard `Process.Kill()` with 100/100 rows.
- **Engine A/B + upgrade A/B on 2.2.0 (2026-11-29, all runs on a local NTFS volume, after the metadata fix):** the benchmark app gained `--sharpcoredb-engine=default|columnar|pagebased` and prints its `App volume`. Median-of-3, 5,000 ops per sample — 7.4.0 (net10.0/2.0.0.3) vs 8.0.0 default vs PageBased: durable write **1,238 / 2,271 / 2,138** ops/sec, buffered 1,926 / 2,278 / **120,980**, read 132,592 / 101,616 / **490,099**, contains 4.51M / 4.88M / **6.62M**, append 1,334 / **2,157** / 1,807, move 659 / **1,102** / 1,051, delete 1,375 / **2,182** / 2,142, purge 2,202 / 2,202 / **250,250** rows/sec, GetStatistics 3,772 / 4,342 / **4,955**. So 8.0.0 is **1.6–1.8× faster than 7.4.0 on every durable operation** (that is the upgrade story), and PageBased is now near-parity on durable ops with 53× buffered writes, 4.8× reads and 114× purge — still opt-in (engine says not-OLTP-ready, needs a second manifest marker, crash consistency unverified).
- **ReFS trap found while measuring (2026-11-29):** the first 8.0.0 runs reported ~171 durable writes/sec instead of ~1,368 and looked like a 7× regression. Root cause: the workspace is on **D:, which is ReFS** (`C:` is NTFS). SharpCoreDB 2.2.0 does a metadata save on every durable flush, which costs ~5-6 ms on ReFS versus ~0.8 ms on NTFS; the 2.0.0.3 build is not affected. Proof: the identical benchmark binary copied to `C:` reports 1,238 ops/sec (app on ReFS: 184). **Always run the benchmark (and durable-write-heavy queues) from NTFS**, and treat an `App volume: D: (ReFS)` line in the benchmark header as a warning, not a result.
- Results: **48/48 passed in three consecutive runs** (no flakiness in the disk/IO tests); full solution **63 + 48 = 111 passed**; clean rebuild (`bin`/`obj` deleted, `dotnet restore --no-cache --force`) with `-warnaserror` = 0 warnings / 0 errors; `dotnet format --verify-no-changes` exit 0 on both SharpCoreDB projects; test temp directories are fully cleaned up.
- End-to-end: `ServiceMq.Benchmarks` on .NET 11 completed every operation (5,000 writes / 5,000 reads / 5,000 contains / 1,000 appends / 500 moves / 500 deletes / 500-row purge, median of 3 samples) with empty stderr and no exceptions, on both the 7.4.0 worktree build and 8.0.0. The provider README now carries the three-column (7.4.0 / 8.0.0 default / PageBased) table above; its older 7.1.0-era table stays as measured.
- Benchmark temp dirs: SharpCoreDB stores are deleted cleanly on dispose. The leftover `sqlite-*` directories in `%TEMP%\ServiceMq.Benchmarks` are the benchmark's best-effort cleanup racing Microsoft.Data.Sqlite connection pooling (deletable once the process exits) — pre-existing, not a provider leak.

## Releases & PRs
- **PR #2** — https://github.com/tylerjensen/ServiceMq/pull/2 (`MPCoreDeveloper:feature/sharpcoredb-provider` → `master`): **MERGED** by `tylerje` on 2026-09-13T13:14:50Z as `6d27109` "Merge pull request #2 from MPCoreDeveloper/feature/sharpcoredb-provider" (8 commits, 38 files, +2317 / −384). It carried:
  - `0001e37` SharpCoreDB **2.0.0.2** engine (package 7.1.1)
  - `78b4d05` perf: default stores to fastest correct engine mode
  - `979b84e` SharpCoreDB → **2.0.0.3**, SonarCloud high-severity fixes, package 7.2.0
  - `620fab4` async API (`IAsyncMessageStore` + async `MessageQueue` methods), package 7.3.0
  - `4622a6b` docs/comments synced to pin 2.0.0.3
  - `b4960f2` **logo**: `docs/images/servicemq-logo.png` wired as `<PackageIcon>`
  - `613e1ab` / `db7eb1d` CI workflows + `sonar-project.properties`
- Upstream then shipped `bec00d8` (**7.4.0**): async receive cancellation, acknowledgement lease retention, async capacity accounting, `FlushToDisk` for async writes and appends (see `docs/release-notes-7.4.md`), plus `207bab4` ignoring `artifacts/` and `.sonarqube/`.
- No open PRs on `tylerjensen/ServiceMq` or on the fork as of 2026-11-29. New work should branch from `master` (= upstream) again.

## Branches
- `master` = `d2b67c4` = upstream `207bab4` + `PROJECT_MEMORY.md`; the older fork commits `6096a34` / `547d341` are ancestors inside that merge.
- `feature/sharpcoredb-provider` = `d2b67c4` (identical to `master`).
- `fork/dev` = `origin/dev` = `3546956`.
- Historical gotcha: GitHub showed the fork default branch "behind" Tyler because fork `master` was never updated; fixed by fast-forwarding to `cb0acee`, and again on 2026-11-29 by merging `origin/master` (see below).

## Merge & build gotchas
- Merging `origin/master` into fork `master` conflicts **add/add** on `.github/workflows/publish-nuget.yml`: the fork added that file in `6096a34`, while upstream got its own copy through the PR #2 merge and changed it in `bec00d8` / `207bab4`.
  Resolution: take the upstream version (`git checkout origin/master -- .github/workflows/publish-nuget.yml`) — it is a strict superset (8.0.x + 10 SDKs, `dotnet test` before packing, packs all three packages and pushes them one by one). `sonarcloud.yml` and `sonar-project.properties` are identical on both sides.
- The **first** `dotnet build src/ServiceMq.slnx -c Release` right after a fast-forward can fail with ~68 `CS0246` errors in `ServiceMq.SharpCoreDb` (`IMessageStore`, `IAsyncMessageStore`, `StorageArea`, `DurabilityMode`, … not found) because stale `obj` assets are reused. Re-running the same build succeeds — not a source problem.
- Every local build prints `Sonar: (…csproj) The analysis targets file not found: <repo>\.sonarqube\bin\targets\SonarQube.Integration.targets`. Harmless leftover of the Sonar scanner env hook; `.sonarqube/` is git-ignored.

## CI / GitHub Actions (on fork `master` and feature branch)
- `.github/workflows/publish-nuget.yml` — uses `NUGET_API_KEY`; triggers `workflow_dispatch` + `v*` tags. Since the 2026-11-29 sync it runs `dotnet test` on the solution, packs `ServiceMq`, `ServiceMq.Sqlite` and `ServiceMq.SharpCoreDb` into `artifacts/`, and pushes each with `--skip-duplicate`. Gated by a `check-nuget-key` job.
- `.github/workflows/sonarcloud.yml` — uses `SONAR_TOKEN`; triggers `pull_request` (base master), `push` master, `workflow_dispatch`. Scanner: org `mpcoredeveloper`, projectKey `MPCoreDeveloper_ServiceMq` (settings in the root `sonar-project.properties`).
- Workflow gotcha: **GitHub Actions does not allow `secrets` in job-level `if`** ("Unrecognized named-value: 'secrets'", run fails with 0 jobs / no logs). Fixed with a check-job → `needs.<id>.outputs` gate (commit `db7eb1d`).

## Current incidents / service status
- SonarCloud is **healthy again** (verified 2026-11-29: `https://sonarcloud.io/api/server/version` → `8.0.0.118423`), so the 2026-09-13 503 outage is over; the scanner configuration was never changed because of it.
- No tag-driven release has ever run on the fork, and no fork publish run is needed while upstream ships versions from its own `master`.
