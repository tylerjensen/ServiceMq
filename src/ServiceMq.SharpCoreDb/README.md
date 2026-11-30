# ServiceMq.SharpCoreDb

A [SharpCoreDB](https://github.com/MPCoreDeveloper/SharpCoreDB) storage provider for [ServiceMq](https://github.com/tylerjensen/ServiceMq).

ServiceMq stores queue state behind `IMessageStore`, and ships several implementations: files (the default), memory, SQLite, and this one. They are interchangeable — pick whichever fits your deployment. This package exists so SharpCoreDB is available as a choice; it is not a recommended replacement for the SQLite or file providers.

> **Requires .NET 11.0.** The SharpCoreDB NuGet package (currently `2.2.1`) targets `net11.0` (C# 15) only. Use `ServiceMq.Sqlite` or the built-in file store for `netstandard2.0` / `net8.0` consumers, and stay on package 7.4.0 (SharpCoreDB `2.0.0.3`) if you must run on .NET 10.

## Upgrade: .NET 11 and SharpCoreDB 2.2.x (package 8.0.0)

`ServiceMq.SharpCoreDb` **8.0.0** targets `net11.0` and pins SharpCoreDB **2.2.1**, because
SharpCoreDB 2.1.0 and later ship a `net11.0` assembly only — the net10.0 / C# 14 line stays on
the 2.0.0.x packages. It is a major version because .NET 10 support is dropped; applications
that must stay on .NET 10 keep using 7.4.0 with SharpCoreDB 2.0.0.3. No public API, store
format (`v1`), or durability behavior changed, and stores written by earlier releases open
unmodified.

## Upgrade: SharpCoreDB 2.0.0.2 engine (package 7.1.1)

`ServiceMq.SharpCoreDb` **7.1.1** moves the provider from the SharpCoreDB **1.9.3** engine to
**2.0.0.2**, the **performance-first 2.x rewrite**. It is a drop-in, backwards-compatible engine
swap — no code, store, or configuration changes are required — and it ships the engine's
documented 2.x improvements with it:

- **No per-operation debug I/O on the hot paths.** SharpCoreDB 2.0 removed the debug file
  logging that 1.9.x performed on every SELECT, parameterized `ExecuteSQL`, batch transaction,
  and INSERT — logging that forced extra disk I/O and throttled point reads, updates, deletes,
  and inserts.
- **Faster commit and overwrite writes.** Commit/overwrite writes are batched per storage page
  (one write per touched page instead of one or two per row), and new primary-key tables default
  to the fixed-width columnar record layout.
- **Durable, cheaper deletes.** Row removals are recorded with commit-time tombstone markers
  instead of a full-file rewrite, and legacy variable-length tables purge stale row versions on
  delete so rows cannot resurrect after a reopen.
- **Faster bulk paths and safer reopen.** Ascending-PK batches resolve in one sequential decode
  pass, duplicate-key hash removal is no longer quadratic, and the reopen round-trip sweep fixed
  three silent-data-loss edge cases (empty TEXT/BLOB values, single-file overflow arenas, legacy
  delete resurrection).

SharpCoreDB's own release notes report the engine-level numbers, e.g. the fair-PK harness in
`docs/2.0.0.2_WHAT_CHANGED.md` measures the 2.x columnar path at ~106–172K deletes/sec,
~125–152K inserts/sec, and ~72–110K reads/sec on the same machine where SQLite measures
~353–420K / ~186–190K / ~95–107K — the v1.x benchmark gap is closed or beaten. **Those are
SharpCoreDB engine numbers, not `IMessageStore` numbers.** This provider drives the engine
through the same direct `ITable` API and keeps its own durable-write and payload-encryption
conventions, so per-operation gains depend on workload; the `ServiceMq.Benchmarks` table below
was measured on the 7.1.0 / 1.9.3 engine and is deliberately kept unchanged in this release so
the provider's published measurements stay continuous.

The upgrade is **fully backwards compatible**:

- The `ITable` / `IDatabase` surface this provider uses and every `SharpCoreDbMessageStore`
  constructor are unchanged — **no code changes and no reconfiguration are required** to take
  the new engine.
- Existing stores created by the 7.1.0 / SharpCoreDB 1.9.3 package **open and run
  unmodified**: the store manifest format (`v1`), the AES-256-GCM payload envelopes, and the
  provider's `area = -1` tombstone convention are all untouched, and the 2.x engine reads
  legacy 1.9.x database files.
- Downgrading a store that has been written under 2.0.0.2 back to a pre-2.0 engine is **not**
  supported (the engine documents the same policy for databases that contain commit-time
  tombstone markers), so back up before rolling back a deployment.
- At 7.1.1 the package still targeted `net10.0` only and still requires a master password.

### Engine mode used for new stores

SharpCoreDB 2.x exposes several storage modes (fixed-width columnar default, legacy
variable-length, page-based, plus `DatabaseConfig` presets). This provider drives the engine
with single-row point inserts/updates/deletes through the direct `ITable` API, so the modes
were measured on that workload (same machine/environment as the benchmark below). Findings:

- The 2.x **fixed-width columnar default is slower than 1.9.3 for this access pattern**
  (~600 vs ~1,900 buffered writes/sec; ~300 vs ~2,300 purge rows/sec on the reference machine).
- The **legacy variable-length record layout** (`AutoFixedWidthRecords = false`) keeps the
  record format this provider was written for and was the fastest *correct* mode on the 2.0
  engine: buffered writes ~2,300/sec, purge ~1,100 rows/sec, reads ~150K/sec — back at or above
  the 1.9.3 numbers. It was the new-store default up to 8.0.0; from 8.0.0 PageBased is the
  default (see the measurement below), and this layout stays for existing stores and as an
  explicit opt-in.
- The **page-based** engine is the fastest mode for batched and read-mostly work (buffered writes,
  point reads, purge) but slower than the variable-length layout on every single-row durable
  operation — see the measurement below. Earlier releases documented a broken reopen —
  `ITable.FindByPrimaryKey` returned `null` after a restart while a full scan still saw the rows —
  but **SharpCoreDB 2.2.x rebuilds the primary-key index on reopen**, and
  `PageBasedEngine_SurvivesReopen` now pins that.

Re-measured for **8.0.0** on the reference machine (12 logical cores, .NET 11.0.0, local NTFS
volume, median of 3 samples, `dotnet run --project src/ServiceMq.Benchmarks -- --sharpcoredb-engine=…`).
The 7.4.0 column is the same benchmark built from the previous release (net10.0, SharpCoreDB
2.0.0.3), so the upgrade comparison is apples to apples:

| Operation | 7.4.0 (net10.0, SharpCoreDB 2.0.0.3) | 8.0.0 default (net11.0, SharpCoreDB 2.2.0) | 8.0.0 PageBased (opt-in) |
|---|---|---|---|
| Write (`FlushToDisk`) | 1,238 ops/sec | **2,271 ops/sec** | 2,138 ops/sec |
| Write (buffered + 1 flush) | 1,926 ops/sec | 2,278 ops/sec | **120,980 ops/sec** |
| Read | **132,592 ops/sec** | 101,616 ops/sec | **490,099 ops/sec** |
| Contains | 4.51M ops/sec | 4.88M ops/sec | **6.62M ops/sec** |
| Append to existing (`FlushToDisk`) | 1,334 ops/sec | **2,157 ops/sec** | 1,807 ops/sec |
| Move (Outgoing → DeadLetter) | 659 ops/sec | **1,102 ops/sec** | 1,051 ops/sec |
| Delete | 1,375 ops/sec | **2,182 ops/sec** | 2,142 ops/sec |
| Purge (per row) | 2,202 rows/sec | 2,202 rows/sec | **250,250 rows/sec** |
| GetStatistics | 3,772 ops/sec | 4,342 ops/sec | **4,955 ops/sec** |

**Re-verified on SharpCoreDB 2.2.1 (2026-11-30).** The engine bump 2.2.0 → 2.2.1 keeps the same
`net11.0` assembly, package graph and public API, and required no provider change. The same benchmark
re-run on this machine (this time from the ReFS workspace volume, which the provider no longer
penalises) reported for the provider default (PageBased) 2,161 durable writes/sec, 127,422 buffered
writes/sec, 403,138 reads/sec, 6.62M `Contains`/sec, 1,851 appends/sec, 1,072 moves/sec, 2,158
deletes/sec, 254,712 purge rows/sec and 4,960 `GetStatistics`/sec; the legacy variable-length layout
reported 2,474 / 2,481 / 104,525 / 4.88M / 2,306 / 1,201 / 2,442 / 2,460 / 5,015. Every number sits
within run-to-run noise of the 2.2.0 table above, and both layouts pass the 54-test SharpCoreDB
suite including the process-kill crash tests.

**Where the 8.0.0 win comes from: the provider stopped rewriting the database metadata per
operation.** Up to 7.4.0 the table wrapper's `Flush()` called `IDatabase.Flush()`, and SharpCoreDB's
`Database.Flush()` serializes the schema of every table to JSON and rewrites `meta.dat`
*unconditionally* — on every `DurabilityMode.FlushToDisk` write, append, move and delete. 8.0.0
flushes only the table's storage engine for row durability and persists the schema
(`IDatabase.Flush()`) once at open and once per compaction. That is why every durable operation is
~1.6–1.8× faster than 7.4.0 while the data path is unchanged — and it also removed a filesystem
cliff (see the note below). SharpCoreDB 2.2.1 fixed the same problem engine-side (issue #532,
PR #533): `Database.Flush()` now saves metadata only when DDL changed the schema, so the per-row
metadata cost is gone upstream too. The provider keeps its table-level flush — it remains the
narrower barrier, and the two now cost the same.

**Page reads are the one regression, and it is a deliberate engine default.** SharpCoreDB 2.2.x
turns `DatabaseConfig.EnableAtRestRecordEncryption` **on** (2.0.0.x defaulted to off), so every read
decrypts the record envelope. Measured in isolation on the same store: 84,296 reads/sec with it on
versus **139,825 reads/sec** with it off — the 40 % gap. It is not free protection to drop: with the
engine's record encryption on, the queue key names, areas and timestamps are encrypted too; with it
off they are plaintext on disk (payloads stay sealed by this provider either way). Callers who want
the 7.x posture and the read throughput pass
`new DatabaseConfig { AutoFixedWidthRecords = false, EnableAtRestRecordEncryption = false }`.

**PageBased is the default for brand-new stores from 8.0.0.** It is at parity with the legacy
variable-length layout on single-row durable work and far ahead on everything batched or
read-mostly (buffered writes 53×, point reads 4.8×, purge 114×, `Contains` 1.36×), and its crash
consistency is covered by the process-kill tests below. SharpCoreDB itself still labels PageBased
"not yet OLTP-ready" and no longer auto-selects it, so this is a deliberate provider decision,
recorded per store in the manifest as `"engine": "pagebased"`; pass an explicit `DatabaseConfig`
to choose another layout. Existing stores are unaffected — see the next section.

> **Benchmark environment still matters for the engine itself.** SharpCoreDB's `IDatabase.Flush()`
> (the full metadata save) is roughly 7× more expensive on ReFS than on NTFS, and so is any workload
> that calls it in a loop — the engine's own SQL/metadata benchmarks included. 8.0.0 no longer pays
> that cost per queue operation, so ServiceMq is fine on ReFS, but run the benchmark binary from a
> local NTFS volume when comparing engine numbers (it prints its `App volume`).

Every store records the layout that created it in the manifest, and each reopen reuses that recorded
layout — the engine is chosen from the configuration at open, so a mismatched reopen would silently
read an empty table:

| Manifest `engine` | Written by | Reopens with |
|---|---|---|
| `"pagebased"` | 8.0.0 and later, new store directories | the PageBased engine |
| `"fast"` | the 7.x line and the pre-switch 8.0.0 builds | the legacy variable-length layout |
| absent | 7.1.0 / SharpCoreDB 1.9.3, or any store opened with an explicit `DatabaseConfig` | the neutral engine defaults, so the persisted layout decides |

Upgrading an existing 7.x store therefore keeps its exact on-disk layout and behaviour. The mode is
**configurable**: pass an explicit `DatabaseConfig` to any constructor to override it (new and
existing stores alike) — that is also how a *new* store stays on the legacy layout:

```csharp
// 8.0.0 default for new stores (explicit form of passing no config at all).
var store = new SharpCoreDbMessageStore(path, masterPassword,
    new DatabaseConfig { StorageEngineType = StorageEngineType.PageBased });

// The previous default: legacy variable-length records.
var legacyStore = new SharpCoreDbMessageStore(path, masterPassword,
    new DatabaseConfig { AutoFixedWidthRecords = false });
```

> If you supply a custom `DatabaseConfig` that changes the storage mode, pass the **same
> config when reopening** that store: SharpCoreDB's engine selection is config-driven at open,
> and a mismatched reopen can silently read an empty table.

## Usage

```csharp
using var store = new SharpCoreDbMessageStore("queue-data", "your-master-password");

var queue = new MessageQueue(new MessageQueueOptions
{
    Name = "receiver",
    Address = new Address("receiver"),
    Storage = new StorageOptions
    {
        Durability = DurabilityMode.FlushToDisk,
        Provider = store
    }
});
```

The master password is required and has no default. It opens the SharpCoreDB database and derives the payload encryption key, so the same password must be supplied to reopen an existing store.

## What is in the store directory

| File | Purpose |
|---|---|
| `servicemq-store.json` | Store manifest: format version, key-derivation parameters, the per-store salt, the active table generation, and the engine-mode marker (`pagebased` / `fast`, see "Engine mode used for new stores"). **Losing it loses every payload** — back it up with the data. |
| `servicemq.lock` | Ownership lock, held open for the life of the store. |
| `queue_items*.dat`, `meta.dat`, `.salt` | SharpCoreDB's own files. |

A store directory has **one owner at a time**. Opening a second `SharpCoreDbMessageStore` on the same directory — in the same process or another — throws `IOException` naming the directory. This matches how `MessageQueue` owns `StorageOptions.Provider`, and it is what lets the provider keep an in-memory key index that is authoritative for `Contains`, `GetKeys`, and `GetStatistics`. The lock is `FileShare.None`: mandatory on Windows, an advisory `flock` on Unix that .NET processes honor among themselves.

### Format and compatibility

Format **v1** is the first shipped format (7.1.0). A directory that holds rows but no manifest was created by the unreleased pre-manifest commit; it is rejected with `InvalidDataException` rather than silently re-keyed. Recreate it. A manifest with an unknown `formatVersion` is rejected with `NotSupportedException`.

## Encryption

SharpCoreDB 2.0.0.2 (like the 1.9.x default) encrypts database metadata with the master password but leaves table payloads in `*.dat` in the clear unless the engine's opt-in per-record at-rest encryption flag is enabled. This provider therefore seals every payload itself:

- **AES-256-GCM**, envelope `version(1) | nonce(12) | tag(16) | ciphertext`, Base64-encoded.
- Key derived with **PBKDF2-HMAC-SHA256** (210,000 iterations; the count is recorded in the manifest so it can be raised for new stores later) over a random 16-byte per-store salt.
- The row's composite `area:key` is authenticated as associated data, so a ciphertext cannot be relocated to another row or storage area undetected.
- A wrong password, a tampered payload, or an unrecognized envelope raises `CryptographicException` (or its `AuthenticationTagMismatchException` subclass) rather than returning data, and is recorded in `LastException`.

This is independent of `StorageOptions.Protector`. ServiceMq's `AesStorageProtector` works with every provider and takes a real key rather than a password; if you configure both, payloads are simply encrypted twice.

## How deletes work (and why)

SharpCoreDB's directory-mode storage is append-oriented. Under SharpCoreDB 1.9.x, a row removed with `ITable.DeleteByPrimaryKey`, SQL `DELETE`, or `Table.Delete(where)` was applied to the in-memory table only and reappeared after a reopen — whether or not `Flush()`, `ForceSave()`, or `VacuumAsync()` had been called — and `Table.CompactStorage()` was not yet consistent enough in our runs for a message queue to rely on. **SharpCoreDB 2.0.0.2 fixes that at the engine level**: deletes are recorded with durable commit-time tombstone markers and the reopen-integrity edge cases are locked in by the engine's reopen round-trip test matrix.

Even so, this provider keeps its own deletion convention in 7.1.1, so an existing store upgrades with **zero data migration** and no store written by 7.1.1 depends on file markers that pre-2.0 engines cannot read:

- **Deletes are tombstones.** `Delete`, `Purge`, and the source side of `Move` rewrite the row with `area = -1` and an empty value. That is an update, which SharpCoreDB persists, and tombstoned rows are invisible to every read API. Re-writing a tombstoned key updates the row in place (the primary key is still held, so an insert would be rejected).
- **Space is reclaimed by generational compaction.** Once tombstones number at least 4,096 *and* outnumber live rows, live rows are copied into a fresh table (`queue_items_g1`, `_g2`, …), the copy is flushed, the manifest's `table` is switched (the commit point), the old generation's file handle is released and its data file deleted. Because a table that has been written to in the current session is best left for the next open to drop, its catalogue entry is removed then. A crash at any point leaves a readable store: before the commit the new generation is an orphan, after it the old one is, and either is cleaned up at the next open.

This is a provider-level convention, not a change to the on-disk format SharpCoreDB owns. The next provider release is expected to give it up and return to physical deletes — SharpCoreDB 2.0.0.2 records those durably — behind the same manifest format, recognising existing `area = -1` rows during a one-time compaction so no data migration is needed.

## Benchmark: SQLite vs SharpCoreDB

In-process `IMessageStore` numbers from the `ServiceMq.Benchmarks` console app, both providers measured sequentially in one process. Each operation is the **median of 3 samples** on fixtures rebuilt per sample, so no sample benefits from an earlier one having emptied the table or created the rows it touches: appends hit rows that already exist, each purge removes 500 freshly written rows, each move and delete sample has its own key range. Treat them as shape, not spec — they vary by hardware and disk.

**SharpCoreDB encrypts every payload here and SQLite does not**, so the write-side rows are not comparing equivalent work.

> The numbers below were measured with **package 7.1.0**, which shipped the SharpCoreDB **1.9.3** engine. Package 7.1.1 upgrades the engine to **2.0.0.2** (see the upgrade notes above); the table is deliberately left as measured so the provider's published figures stay continuous from the 7.1.0 release.

Environment for the table below: Windows 11 (10.0.26200) x64, .NET 10.0.11, 12 logical processors; Release build; 5,000 writes / 5,000 reads / 1,000 appends / 500 moves / 500 deletes / 500-row purges.

| Operation | SQLite (net8.0, unencrypted) | SharpCoreDB (net10.0, AES-256-GCM) |
|---|---|---|
| Write (FlushToDisk) | 1,374 ops/sec | 119 ops/sec |
| Write (Buffered + one Flush) | 1,361 ops/sec | 1,539 ops/sec |
| Append to existing row (FlushToDisk) | 1,430 ops/sec | 119 ops/sec |
| Read | 50,801 ops/sec | 74,296 ops/sec |
| Contains | 70,135 ops/sec | 2,712,379 ops/sec |
| GetStatistics | 235 ops/sec | 3,641 ops/sec |
| Move (Outgoing → DeadLetter) | 1,252 ops/sec | 60 ops/sec |
| Delete | 1,407 ops/sec | 127 ops/sec |
| Purge (500 rows, per row) | 247,463 rows/sec | 2,120 rows/sec |

What the numbers say:

- **Durable point writes are roughly an order of magnitude slower** (119 vs 1,374 ops/sec). SharpCoreDB flushes per operation and this provider encrypts per payload. If your queue does thousands of `FlushToDisk` writes per second, SQLite is the better fit.
- **Buffered writes erase that gap.** With `DurabilityMode.Buffered` and one flush at the end, SharpCoreDB's 1,539 ops/sec edges out SQLite's 1,361 — the SQLite provider runs `synchronous=FULL` per statement regardless of durability mode, so it gains nothing from buffering. The usual durability trade-off applies.
- **Reads, key lookups, and statistics are faster.** Point reads go through the direct `ITable` B-tree rather than the SQL parser; `Contains` and `GetStatistics` are served from the provider's in-memory index and never touch the table.
- **Deletes, moves, and purges are much slower.** Each is a tombstone rewrite (an encrypted-row update) plus a flush; a move also flushes the destination before touching the source, so it pays two. SQLite's one-statement `DELETE ... WHERE` purge is two orders of magnitude faster per row. These are the dead-letter, cleanup, and retention paths, not the hot path, but a queue with very high churn will feel it.

## Implementation notes

- A single table holds all six storage areas; the primary key is namespaced `"<area>:<key>"`.
- Because the area is only a key prefix, the provider maintains an in-memory per-area index of key → (length, created, modified). This supplies the ordinal `GetKeys` ordering that `IMessageStore` implementations are expected to provide (`SqliteMessageStore` gets it from `ORDER BY key`, the file and memory stores from an ordinal sort), keeps `Purge`/`GetStatistics` off the table scan path, and decides insert-vs-update. It is rebuilt by one full scan at open, updated after every successful mutation, and re-probed from the table for the affected key when a mutation fails part-way.
- SharpCoreDB exposes no multi-statement transaction, so `Move` writes and **flushes** the destination row before tombstoning the source. A crash in between leaves a recoverable duplicate rather than a lost message, regardless of how the engine orders unflushed writes.
- `Database.Load()` used to fail to repopulate `DefaultExpressions` / `ColumnCheckExpressions` after deserialization, so a reopened table threw from `Table.Insert`; SharpCoreDB fixed that upstream in 1.9.4. `RepairTableSchemaLists` still normalizes those per-column lists at open as cheap insurance for tables written by the 1.9.3 engine the 7.1.0 package shipped, and can be dropped once the provider no longer needs to support such stores.

## Building and testing

The projects are `net11.0`-only, so the .NET 11 SDK is required to build `src/ServiceMq.slnx`. It still compiles the `netstandard2.0` / `net8.0` targets of ServiceMq and ServiceMq.Sqlite normally — shipped package targets are unchanged.

```
dotnet build src/ServiceMq.slnx -c Release
dotnet test src/ServiceMq.Tests.SharpCoreDb -c Release
dotnet run --project src/ServiceMq.Benchmarks -c Release
dotnet run --project src/ServiceMq.Benchmarks -c Release -- --sharpcoredb-engine=legacy
dotnet run --project src/ServiceMq.Benchmarks -c Release -- --sharpcoredb-engine=pagebased
```

The crash-consistency tests launch `src/ServiceMq.Tests.SharpCoreDb.CrashHost` as a child process:
the host writes durable rows and then waits, and the test kills it. That is deliberate — an
in-process test cannot prove durability, because `Process.Kill()` would take the test runner with
it. The host is a build dependency of the test project, so `dotnet test` on the solution is enough.

Both test projects use xunit.v3 through the VSTest adapter, so plain `dotnet test` works. That is deliberate: xunit.v3 defaults to the Microsoft Testing Platform runner, and on the .NET 11 SDK MTP requires a repository-wide `global.json` opt-in that applies to every test project at once. Setting `IsTestingPlatformApplication` to `false` in each test `.csproj` keeps the choice per project and leaves the .NET 11 requirement scoped to this package.

The SharpCoreDB test project includes fault-injection tests: an internal `IQueueTable` seam (visible via `InternalsVisibleTo`) lets tests throw at exact points inside `Move`, `Delete`, `Purge`, and `Write`, tamper with stored envelopes, and force compaction on small tables.

## Links

- **SharpCoreDB repository:** <https://github.com/MPCoreDeveloper/SharpCoreDB>
- **SharpCoreDB 2.0.0.2 release notes (engine changes & numbers):** [`docs/2.0.0.2_WHAT_CHANGED.md`](https://github.com/MPCoreDeveloper/SharpCoreDB/blob/master/docs/2.0.0.2_WHAT_CHANGED.md)
- **NuGet package:** [`SharpCoreDB`](https://www.nuget.org/packages/SharpCoreDB) — pinned to `2.2.1` (package 8.0.0; 7.2.0–7.4.0 shipped against `2.0.0.3`, 7.1.1 against `2.0.0.2`, 7.1.0 against `1.9.3`). Update the version in the `.csproj` when a newer release ships.
- **Engine issues found during implementation:** [`docs/sharpcoredb-known-issues.md`](https://github.com/MPCoreDeveloper/SharpCoreDB/blob/master/docs/sharpcoredb-known-issues.md)
