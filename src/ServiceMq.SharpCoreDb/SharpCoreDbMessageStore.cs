#nullable enable

using System;
using System.Collections.Generic;
using System.Globalization;
using System.IO;
using System.Reflection;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.DependencyInjection;
using SharpCoreDB;
using SharpCoreDB.Interfaces;

namespace ServiceMq
{
    /// <summary>
    /// SharpCoreDB storage provider for ServiceMq. Requires .NET 11.0 because the
    /// SharpCoreDB NuGet package (2.2.0) targets net11.0 only.
    /// <para>
    /// Uses SharpCoreDB <b>directory mode</b> with the direct <c>ITable</c> API. A single
    /// table holds all storage areas; the primary key is namespaced
    /// <c>"&lt;area&gt;:&lt;key&gt;"</c> so the same logical key can exist in several areas
    /// (incoming, outgoing, dead-letter, ...).
    /// </para>
    /// <para>
    /// <b>Why directory mode and the direct ITable API?</b> Per the SharpCoreDB benchmark
    /// documentation, the direct <c>ITable</c> primary-key lookups (B-tree) are the fastest
    /// path and avoid the SQL parser overhead; single-file (.scdb) tables however use a
    /// no-op B-tree index, so directory mode is required for correct point operations.
    /// </para>
    /// <para>
    /// <b>Deletes are tombstones.</b> SharpCoreDB 1.9.x's append-oriented storage applied row
    /// removals (via <c>DeleteByPrimaryKey</c> or SQL <c>DELETE</c>, with or without <c>Flush</c>,
    /// <c>ForceSave</c>, or <c>Vacuum</c>) in memory only, so they were present again on the next
    /// open. The 2.0.0.2 engine now records deletes durably with commit-time tombstone markers,
    /// but this provider keeps its own deletion convention (below) so stores written by the
    /// 7.1.0 / 1.9.3 package keep working with zero migration and nothing written by this version
    /// depends on 2.x-only file markers. A deleted row is rewritten with <c>area = -1</c> and an
    /// empty value, which is durable, and space is reclaimed by periodically rewriting live rows
    /// into a fresh generation of the table (see <see cref="Compact"/>). Tombstoned rows are
    /// invisible to every read API. A later release is expected to give way to physical deletes;
    /// see the package README.
    /// </para>
    /// <para>
    /// <b>Ownership.</b> A store directory has exactly one open <see cref="SharpCoreDbMessageStore"/>
    /// at a time, enforced with an exclusive lock file. The provider keeps an in-memory per-area
    /// key index that is authoritative for <see cref="Contains"/>, <see cref="GetKeys"/>, and
    /// <see cref="GetStatistics"/>; a second instance would not see this one's writes. This
    /// matches how <see cref="MessageQueue"/> owns <see cref="StorageOptions.Provider"/>.
    /// </para>
    /// <para>
    /// <b>Payload encryption.</b> SharpCoreDB 2.0.0.2 (like the 1.9.x default) leaves table
    /// payloads unencrypted in <c>*.dat</c> unless the engine's opt-in per-record at-rest
    /// encryption flag is enabled, so this provider encrypts every payload itself with
    /// AES-256-GCM. The key is derived with PBKDF2-HMAC-SHA256 from the caller-supplied master
    /// password and a random per-store salt recorded in the store manifest
    /// (<c>servicemq-store.json</c>) alongside the data. This is independent of, and composes
    /// with, <see cref="StorageOptions.Protector"/>: configuring an <see cref="IStorageProtector"/>
    /// as well simply encrypts the payload twice.
    /// </para>
    /// </summary>
    public sealed class SharpCoreDbMessageStore : IMessageStore, IAsyncMessageStore
    {
        private const string DefaultTableName = "queue_items";
        private const string GenerationSuffix = "_g";
        private const string ManifestFileName = "servicemq-store.json";
        private const string LockFileName = "servicemq.lock";
        private const int CurrentFormatVersion = 1;
        private const string KeyDerivationFunction = "PBKDF2-HMAC-SHA256";
        private const int SaltLength = 16;
        private const int DefaultKeyDerivationIterations = 210000;
        private const byte EnvelopeVersion = 1;
        private const int NonceLength = 12;
        private const int TagLength = 16;
        private const int TombstoneArea = -1;

        private static readonly JsonSerializerOptions ManifestJson = new()
        {
            PropertyNamingPolicy = JsonNamingPolicy.CamelCase,
            PropertyNameCaseInsensitive = true,
            WriteIndented = true
        };

        private readonly Lock syncRoot = new();
        private readonly FileStream lockStream;
        private readonly ServiceProvider serviceProvider;
        private readonly IDatabase database;
        private readonly AesGcm payloadCipher;
        private readonly Func<IQueueTable, IQueueTable>? tableDecorator;
        private readonly StoreManifest manifest;

        // Swapped by Compact(), which moves live rows into a new generation of the table.
        // rawTable is kept so the old generation's file handle can be released before it is
        // dropped (SharpCoreDB holds a table's .dat open once it has been written to).
        private IQueueTable table;
        private ITable rawTable;
        private string tableName;

        /// <summary>
        /// Per-area key metadata, ordinally sorted. The area is only a primary-key prefix in
        /// SharpCoreDB, so without this index every key listing, purge, and statistics call
        /// would scan and materialize the whole table across all six areas. Keeping it also
        /// satisfies the <see cref="IMessageStore"/> ordering contract that
        /// <see cref="GetKeys"/> returns keys in ordinal order. It is updated immediately after
        /// every successful table mutation and re-probed from the table when one fails.
        /// </summary>
        private readonly Dictionary<StorageArea, SortedDictionary<string, RowMetadata>> index = new();

        /// <summary>
        /// Composite keys of rows that physically exist in the table as tombstones. A write to
        /// one of these must update rather than insert (the primary key is still taken).
        /// </summary>
        private readonly HashSet<string> tombstones = new(StringComparer.Ordinal);

        private Exception? lastException;
        private bool disposed;

        public Exception LastException { get { return lastException!; } }
        public string DatabasePath { get; private set; } = string.Empty;

        /// <summary>
        /// Tombstones are rewritten away once at least this many exist and they outnumber
        /// live rows, so compaction cost stays proportional to live data. Internal so tests
        /// can force compaction on a small table.
        /// </summary>
        internal int CompactionMinimumTombstones { get; set; } = 4096;

        /// <summary>
        /// Engine configuration used for <b>brand-new</b> store directories when the caller does not
        /// pass a <see cref="DatabaseConfig"/>: the <b>PageBased</b> engine.
        /// <para>
        /// Measured on this provider's workload (5,000 ops, median of 3, NTFS, SharpCoreDB 2.2.0,
        /// package 8.0.0): PageBased is at parity with the legacy variable-length layout on
        /// single-row durable work (2,138 vs 2,271 writes/sec, 1,807 vs 2,157 appends, 1,051 vs
        /// 1,102 moves, 2,142 vs 2,182 deletes) and far ahead on everything batched or read-mostly
        /// (120,980 vs 2,278 buffered writes, 490,099 vs 101,616 point reads, 250,250 vs 2,202
        /// purge rows/sec, 6.62M vs 4.88M contains). Crash consistency for this engine is covered by
        /// the process-kill tests.
        /// </para>
        /// <para>
        /// Existing store directories keep whatever layout created them: the <c>"pagebased"</c>
        /// marker reopens with this config, the legacy <c>"fast"</c> marker (written by the
        /// unreleased 8.0.0 builds before this switch) reopens with the variable-length layout, and
        /// a store without a marker (created by 7.1.0 / SharpCoreDB 1.9.3) keeps the neutral engine
        /// defaults. Callers can always override by passing an explicit <see cref="DatabaseConfig"/>.
        /// </para>
        /// </summary>
        private static DatabaseConfig DefaultNewStoreConfig() => new()
        {
            StorageEngineType = StorageEngineType.PageBased
        };

        /// <summary>
        /// The new-store default of the 7.x line and of the 8.0.0 builds before the PageBased
        /// switch: the legacy variable-length record layout this provider was written for.
        /// </summary>
        private static DatabaseConfig LegacyVariableLengthConfig() => new()
        {
            AutoFixedWidthRecords = false
        };

        /// <summary>Manifest marker for stores created on the legacy variable-length default.</summary>
        private const string EngineMarkerFast = "fast";

        /// <summary>Manifest marker for stores created on the PageBased default.</summary>
        private const string EngineMarkerPageBased = "pagebased";

        /// <param name="databasePath">Directory that holds the SharpCoreDB database.</param>
        /// <param name="masterPassword">
        /// Master password. It opens the SharpCoreDB database and, via PBKDF2, derives the
        /// payload encryption key. There is deliberately no default: a shipped constant would
        /// be public knowledge and the resulting encryption at rest would protect nothing.
        /// The same password must be supplied to reopen an existing store.
        /// </param>
        /// <param name="config">
        /// Optional SharpCoreDB engine configuration. When <see langword="null"/>, a brand-new
        /// store directory uses the provider default (the PageBased engine — see
        /// <see cref="DefaultNewStoreConfig"/>) and an existing store reopens with whatever layout
        /// created it (recorded in the store manifest). Pass an explicit
        /// <see cref="DatabaseConfig"/> (for instance
        /// <c>new DatabaseConfig { AutoFixedWidthRecords = false }</c> for the legacy
        /// variable-length layout) to choose a different engine mode; the value is applied to new
        /// and existing stores alike.
        /// </param>
        public SharpCoreDbMessageStore(string databasePath, string masterPassword)
            : this(databasePath, masterPassword, null, null)
        {
        }

        public SharpCoreDbMessageStore(string databasePath, string masterPassword, DatabaseConfig? config)
            : this(databasePath, masterPassword, config, null)
        {
        }

        /// <summary>
        /// Test seam. <paramref name="tableDecorator"/> wraps the production
        /// <see cref="IQueueTable"/> so tests can inject faults or tampered rows.
        /// </summary>
        internal SharpCoreDbMessageStore(string databasePath, string masterPassword, DatabaseConfig? config,
            Func<IQueueTable, IQueueTable>? tableDecorator)
        {
            if (string.IsNullOrWhiteSpace(databasePath)) throw new ArgumentException("A database path is required.", nameof(databasePath));
            if (string.IsNullOrWhiteSpace(masterPassword)) throw new ArgumentException("A master password is required for SharpCoreDB encryption.", nameof(masterPassword));

            DatabasePath = Path.GetFullPath(databasePath);
            Directory.CreateDirectory(DatabasePath);
            this.tableDecorator = tableDecorator;

            // Everything owned is built into locals and only promoted to fields once the whole
            // open succeeds, so a failure part-way (wrong password, unsupported manifest, a
            // SharpCoreDB fault) can release exactly what was acquired, in reverse order.
            FileStream? lockFile = null;
            ServiceProvider? provider = null;
            IDatabase? db = null;
            AesGcm? cipher = null;
            try
            {
                lockFile = AcquireLock(DatabasePath);
                var loaded = TryLoadManifest(DatabasePath);

                provider = new ServiceCollection()
                    .AddSharpCoreDB()
                    .BuildServiceProvider();

                var factory = new DatabaseFactory(provider);

                // Engine mode: an explicit DatabaseConfig always wins. Otherwise the layout the
                // store was created with must be reused on every open (SharpCoreDB's storage
                // engine selection is driven by the config, so a mismatched reopen can silently
                // read an empty table). A brand-new store directory gets the current default
                // (PageBased) and records it in the manifest; a store whose manifest carries a
                // marker reopens with that marker's layout ("pagebased" or the legacy "fast");
                // stores created by 7.1.0 / SharpCoreDB 1.9.3 (no marker) keep the neutral engine
                // defaults so the persisted legacy layout decides.
                var (effectiveConfig, engineMarker) = ResolveEngineConfig(config, loaded, DatabasePath);

                // Directory mode. EnableBatchEncryption MUST be true: SharpCoreDB append
                // storage only encrypts table data files when this flag is set
                // (Storage.Append.cs). Payloads are additionally sealed by this provider.
                db = factory.Create(DatabasePath, masterPassword, false, WithBatchEncryption(effectiveConfig));

                tableName = loaded?.Table ?? DefaultTableName;
                DropLeftoverGenerations(db, DatabasePath, tableName);
                table = OpenTable(db, tableName, out rawTable);

                // The index needs only keys and metadata, not the cipher, so it is built before
                // the manifest decision: an unversioned directory is only rejected if it holds rows.
                RebuildIndex();
                manifest = ResolveManifest(DatabasePath, loaded, IndexedRowCount() + tombstones.Count, engineMarker);

                var payloadKey = DerivePayloadKey(masterPassword, manifest);
                cipher = new AesGcm(payloadKey, TagLength);
                CryptographicOperations.ZeroMemory(payloadKey);

                // Persists meta.dat once, so a reopen can find the table. Per-operation durability
                // uses table.Flush() (storage engine only) and must not rewrite the metadata.
                table.SaveSchema();

                lockStream = lockFile;
                serviceProvider = provider;
                database = db;
                payloadCipher = cipher;
            }
            catch (Exception ex)
            {
                // Each resource is released best-effort so a partial open failure leaks nothing.
                try { db?.DisposeAsync().AsTask().GetAwaiter().GetResult(); } catch { /* best-effort */ }
                try { cipher?.Dispose(); } catch { /* best-effort */ }
                try { provider?.Dispose(); } catch { /* best-effort */ }
                try { lockFile?.Dispose(); } catch { /* best-effort */ }
                lastException = ex;
                throw;
            }

            // Reclaim space left by a previous session if it is due. A failure here leaves a
            // consistent store (see Compact) and must not fail the open.
            try { MaybeCompact(); }
            catch (Exception ex) { lastException = ex; }
        }

        private static (DatabaseConfig? Config, string? EngineMarker) ResolveEngineConfig(
            DatabaseConfig? config, StoreManifest? loaded, string databasePath)
        {
            // An explicit config always wins: the caller owns the engine choice for new and existing
            // stores alike.
            if (config != null) return (config, null);

            // Otherwise the layout the store was created with has to be reused, because SharpCoreDB
            // selects its engine from the config at open and a mismatched reopen can silently read an
            // empty table.
            if (string.Equals(loaded?.Engine, EngineMarkerPageBased, StringComparison.Ordinal))
                return (DefaultNewStoreConfig(), null);

            if (string.Equals(loaded?.Engine, EngineMarkerFast, StringComparison.Ordinal))
                return (LegacyVariableLengthConfig(), null);

            // A brand-new directory gets the current default and records it.
            if (loaded == null && IsNewStoreDirectory(databasePath))
                return (DefaultNewStoreConfig(), EngineMarkerPageBased);

            // A store from the 7.1.0 / SharpCoreDB 1.9.3 line has no marker: keep the neutral engine
            // defaults so the persisted legacy layout decides.
            return (null, null);
        }

        public IReadOnlyList<string> GetKeys(StorageArea area)
        {
            lock (syncRoot)
            {
                try { return new List<string>(index[area].Keys); }
                catch (Exception ex) { lastException = ex; throw; }
            }
        }

        public bool Contains(StorageArea area, string key)
        {
            lock (syncRoot)
            {
                try { return index[area].ContainsKey(key); }
                catch (Exception ex) { lastException = ex; throw; }
            }
        }

        public StorageEntry Read(StorageArea area, string key)
        {
            lock (syncRoot)
            {
                try
                {
                    var rowId = CompositeKey(area, key);
                    var row = table.FindByPrimaryKey(rowId);
                    if (row == null || IsTombstone(row)) throw new KeyNotFoundException(key);

                    var metadata = index[area].TryGetValue(key, out var known)
                        ? known
                        : RowMetadata.FromRow(row);

                    return new StorageEntry
                    {
                        Key = key,
                        Value = Unprotect(GetValue(row, "value") ?? string.Empty, rowId),
                        Length = metadata.Length,
                        CreatedUtc = new DateTime(metadata.CreatedTicks, DateTimeKind.Utc),
                        LastModifiedUtc = new DateTime(metadata.ModifiedTicks, DateTimeKind.Utc)
                    };
                }
                // A missing key is ordinary control flow, not a storage fault. Recording it in
                // LastException would leave the owning queue permanently Cautioned.
                catch (KeyNotFoundException) { throw; }
                catch (Exception ex) { lastException = ex; throw; }
            }
        }

        public void Write(StorageArea area, string key, string value, DurabilityMode durability)
        {
            lock (syncRoot)
            {
                try
                {
                    var now = DateTime.UtcNow.Ticks;
                    var normalized = value ?? string.Empty;
                    var length = (long)Encoding.UTF8.GetByteCount(normalized);
                    var rowId = CompositeKey(area, key);
                    var areaIndex = index[area];
                    var stored = Protect(normalized, rowId);

                    if (areaIndex.TryGetValue(key, out var existing))
                    {
                        table.UpdateByPrimaryKey(rowId, new()
                        {
                            ["area"] = (int)area,
                            ["value"] = stored,
                            ["length"] = length,
                            ["modified_ticks"] = now
                        });
                        areaIndex[key] = new RowMetadata(length, existing.CreatedTicks, now);
                    }
                    else
                    {
                        Upsert(rowId, area, stored, length, now, now);
                        areaIndex[key] = new RowMetadata(length, now, now);
                    }
                    if (durability == DurabilityMode.FlushToDisk) table.Flush();
                }
                catch (Exception ex) { ResyncIndex(area, key); lastException = ex; throw; }
            }
        }

        public void Append(StorageArea area, string key, string value, DurabilityMode durability)
        {
            lock (syncRoot)
            {
                try
                {
                    var normalized = value ?? string.Empty;
                    var areaIndex = index[area];
                    var rowId = CompositeKey(area, key);

                    Dictionary<string, object>? existingRow = null;
                    if (areaIndex.TryGetValue(key, out var existing)) existingRow = table.FindByPrimaryKey(rowId);
                    if (existingRow == null || IsTombstone(existingRow))
                    {
                        Write(area, key, normalized, durability);
                        return;
                    }

                    var now = DateTime.UtcNow.Ticks;
                    var combined = Unprotect(GetValue(existingRow, "value") ?? string.Empty, rowId) +
                        Environment.NewLine + normalized;
                    var length = (long)Encoding.UTF8.GetByteCount(combined);

                    table.UpdateByPrimaryKey(rowId, new()
                    {
                        ["area"] = (int)area,
                        ["value"] = Protect(combined, rowId),
                        ["length"] = length,
                        ["modified_ticks"] = now
                    });
                    areaIndex[key] = new RowMetadata(length, existing.CreatedTicks, now);
                    if (durability == DurabilityMode.FlushToDisk) table.Flush();
                }
                catch (Exception ex) { ResyncIndex(area, key); lastException = ex; throw; }
            }
        }

        public void Delete(StorageArea area, string key)
        {
            lock (syncRoot)
            {
                try
                {
                    if (!index[area].ContainsKey(key)) return;
                    Tombstone(area, key, DateTime.UtcNow.Ticks);
                    table.Flush();
                    MaybeCompact();
                }
                catch (Exception ex) { ResyncIndex(area, key); lastException = ex; throw; }
            }
        }

        public void Move(StorageArea source, StorageArea destination, string key)
        {
            lock (syncRoot)
            {
                try
                {
                    if (source == destination) return;
                    var sourceRowId = CompositeKey(source, key);
                    var destinationRowId = CompositeKey(destination, key);
                    var row = table.FindByPrimaryKey(sourceRowId);
                    if (row == null || IsTombstone(row)) return;

                    var metadata = index[source].TryGetValue(key, out var known)
                        ? known
                        : RowMetadata.FromRow(row);
                    var now = DateTime.UtcNow.Ticks;

                    // The composite key is authenticated into the ciphertext, so a moved
                    // payload has to be re-sealed under the destination row id.
                    var payload = Unprotect(GetValue(row, "value") ?? string.Empty, sourceRowId);

                    // Mirror the SQLite provider semantics: any pre-existing destination entry
                    // is replaced. SharpCoreDB exposes no multi-statement transaction, so the
                    // destination is written and flushed before the source is removed: a crash
                    // anywhere in between leaves a recoverable duplicate, never a lost message,
                    // regardless of how SharpCoreDB orders unflushed writes. The index is
                    // updated after each step so a failure part-way leaves it matching the table.
                    if (index[destination].ContainsKey(key))
                    {
                        table.UpdateByPrimaryKey(destinationRowId, new()
                        {
                            ["area"] = (int)destination,
                            ["value"] = Protect(payload, destinationRowId),
                            ["length"] = metadata.Length,
                            ["created_ticks"] = metadata.CreatedTicks,
                            ["modified_ticks"] = now
                        });
                    }
                    else
                    {
                        Upsert(destinationRowId, destination, Protect(payload, destinationRowId),
                            metadata.Length, metadata.CreatedTicks, now);
                    }
                    index[destination][key] = new RowMetadata(metadata.Length, metadata.CreatedTicks, now);
                    table.Flush();

                    Tombstone(source, key, now);
                    table.Flush();
                    MaybeCompact();
                }
                catch (Exception ex)
                {
                    ResyncIndex(source, key);
                    ResyncIndex(destination, key);
                    lastException = ex;
                    throw;
                }
            }
        }

        public void Purge(StorageArea area, DateTime olderThanUtc)
        {
            lock (syncRoot)
            {
                try
                {
                    var areaIndex = index[area];
                    List<string> expired = [];
                    foreach (var pair in areaIndex)
                    {
                        if (pair.Value.ModifiedTicks < olderThanUtc.Ticks) expired.Add(pair.Key);
                    }
                    if (expired.Count == 0) return;

                    var now = DateTime.UtcNow.Ticks;
                    foreach (var key in expired) Tombstone(area, key, now);
                    table.Flush();
                    MaybeCompact();
                }
                catch (Exception ex)
                {
                    // Many keys may have been touched; re-derive the whole index from the table.
                    // Rebuilding is best-effort; the purge failure is what gets reported.
                    try { RebuildIndex(); } catch { /* best-effort; the purge failure is what gets reported */ }
                    lastException = ex;
                    throw;
                }
            }
        }

        public StorageAreaStatistics GetStatistics(StorageArea area)
        {
            lock (syncRoot)
            {
                try
                {
                    var areaIndex = index[area];
                    if (areaIndex.Count == 0) return new StorageAreaStatistics { Count = 0, Bytes = 0, OldestUtc = null };

                    long bytes = 0;
                    var oldest = long.MaxValue;
                    foreach (var metadata in areaIndex.Values)
                    {
                        bytes += metadata.Length;
                        if (metadata.CreatedTicks < oldest) oldest = metadata.CreatedTicks;
                    }

                    return new StorageAreaStatistics
                    {
                        Count = areaIndex.Count,
                        Bytes = bytes,
                        OldestUtc = new DateTime(oldest, DateTimeKind.Utc)
                    };
                }
                catch (Exception ex) { lastException = ex; throw; }
            }
        }

        public void Flush()
        {
            lock (syncRoot)
            {
                try { table.Flush(); }
                catch (Exception ex) { lastException = ex; throw; }
            }
        }

        public void ClearException() { lastException = null; }

        public void Dispose()
        {
            lock (syncRoot)
            {
                if (disposed) return;
                disposed = true;
                // Each owned resource is released even if an earlier one throws; the lock file
                // goes last so the directory is only handed back once everything else is closed.
                try
                {
                    // Best-effort flush; disposal proceeds even if the flush fails.
                    try { database.Flush(); } catch { /* best-effort; disposal proceeds */ }
                    database.DisposeAsync().AsTask().GetAwaiter().GetResult();
                }
                finally
                {
                    try { payloadCipher.Dispose(); }
                    finally
                    {
                        try { serviceProvider.Dispose(); }
                        finally { lockStream.Dispose(); }
                    }
                }
            }
        }

        // IAsyncMessageStore — SharpCoreDB's direct ITable point operations are fast and already
        // serialized on syncRoot, so the async surface offloads the synchronous work to the thread
        // pool, keeping the caller's thread free without changing the storage semantics.
        public Task<IReadOnlyList<string>> GetKeysAsync(StorageArea area, CancellationToken cancellationToken = default)
        {
            cancellationToken.ThrowIfCancellationRequested();
            return Task.Run(() => GetKeys(area), cancellationToken);
        }

        public Task<bool> ContainsAsync(StorageArea area, string key, CancellationToken cancellationToken = default)
        {
            cancellationToken.ThrowIfCancellationRequested();
            return Task.Run(() => Contains(area, key), cancellationToken);
        }

        public Task<StorageEntry> ReadAsync(StorageArea area, string key, CancellationToken cancellationToken = default)
        {
            cancellationToken.ThrowIfCancellationRequested();
            return Task.Run(() => Read(area, key), cancellationToken);
        }

        public Task WriteAsync(StorageArea area, string key, string value, DurabilityMode durability, CancellationToken cancellationToken = default)
        {
            cancellationToken.ThrowIfCancellationRequested();
            return Task.Run(() => Write(area, key, value, durability), cancellationToken);
        }

        public Task AppendAsync(StorageArea area, string key, string value, DurabilityMode durability, CancellationToken cancellationToken = default)
        {
            cancellationToken.ThrowIfCancellationRequested();
            return Task.Run(() => Append(area, key, value, durability), cancellationToken);
        }

        public Task DeleteAsync(StorageArea area, string key, CancellationToken cancellationToken = default)
        {
            cancellationToken.ThrowIfCancellationRequested();
            return Task.Run(() => Delete(area, key), cancellationToken);
        }

        public Task MoveAsync(StorageArea source, StorageArea destination, string key, CancellationToken cancellationToken = default)
        {
            cancellationToken.ThrowIfCancellationRequested();
            return Task.Run(() => Move(source, destination, key), cancellationToken);
        }

        public Task PurgeAsync(StorageArea area, DateTime olderThanUtc, CancellationToken cancellationToken = default)
        {
            cancellationToken.ThrowIfCancellationRequested();
            return Task.Run(() => Purge(area, olderThanUtc), cancellationToken);
        }

        public Task<StorageAreaStatistics> GetStatisticsAsync(StorageArea area, CancellationToken cancellationToken = default)
        {
            cancellationToken.ThrowIfCancellationRequested();
            return Task.Run(() => GetStatistics(area), cancellationToken);
        }

        public Task ClearExceptionAsync(CancellationToken cancellationToken = default)
        {
            cancellationToken.ThrowIfCancellationRequested();
            ClearException();
            return Task.CompletedTask;
        }

        public Task FlushAsync(CancellationToken cancellationToken = default)
        {
            cancellationToken.ThrowIfCancellationRequested();
            return Task.Run(() => Flush(), cancellationToken);
        }

        // ----- rows, tombstones, compaction ----------------------------------------------

        /// <summary>
        /// Inserts a row, or updates it if the primary key is held by a tombstone (SharpCoreDB
        /// raises a primary key violation on insert even though the row is logically gone).
        /// </summary>
        private void Upsert(string rowId, StorageArea area, string storedValue, long length, long createdTicks, long modifiedTicks)
        {
            if (tombstones.Remove(rowId))
            {
                table.UpdateByPrimaryKey(rowId, new()
                {
                    ["area"] = (int)area,
                    ["value"] = storedValue,
                    ["length"] = length,
                    ["created_ticks"] = createdTicks,
                    ["modified_ticks"] = modifiedTicks
                });
            }
            else
            {
                table.Insert(new()
                {
                    ["key"] = rowId,
                    ["area"] = (int)area,
                    ["value"] = storedValue,
                    ["length"] = length,
                    ["created_ticks"] = createdTicks,
                    ["modified_ticks"] = modifiedTicks
                });
            }
        }

        /// <summary>
        /// Logically deletes a row by rewriting it as a tombstone, which SharpCoreDB does
        /// persist, then drops it from the index.
        /// </summary>
        private void Tombstone(StorageArea area, string key, long now)
        {
            var rowId = CompositeKey(area, key);
            table.UpdateByPrimaryKey(rowId, new()
            {
                ["area"] = TombstoneArea,
                ["value"] = string.Empty,
                ["length"] = 0L,
                ["modified_ticks"] = now
            });
            index[area].Remove(key);
            tombstones.Add(rowId);
        }

        private static bool IsTombstone(Dictionary<string, object> row) => GetInt64(row, "area") == TombstoneArea;

        private void MaybeCompact()
        {
            if (tombstones.Count < CompactionMinimumTombstones || tombstones.Count < IndexedRowCount()) return;
            Compact();
        }

        /// <summary>
        /// Reclaims the space held by tombstones by copying live rows into a new generation of
        /// the table and dropping the old one. Each step is durable before the next, and the
        /// manifest update is the commit point, so a crash at any point leaves a readable store:
        /// before the commit the new generation is an orphan that the next open drops; after it
        /// the old generation is. Payloads are copied sealed, so the cipher is not involved.
        /// </summary>
        private void Compact()
        {
            var nextName = NextGenerationName(tableName);
            var next = OpenTable(database, nextName, out var nextRaw);
            try
            {
                foreach (var row in table.Select())
                {
                    if (IsTombstone(row)) continue;
                    var composite = GetValue(row, "key");
                    if (composite == null) continue;
                    next.Insert(new()
                    {
                        ["key"] = composite,
                        ["area"] = (int)GetInt64(row, "area"),
                        ["value"] = GetValue(row, "value") ?? string.Empty,
                        ["length"] = GetInt64(row, "length"),
                        ["created_ticks"] = GetInt64(row, "created_ticks"),
                        ["modified_ticks"] = GetInt64(row, "modified_ticks")
                    });
                }
                next.SaveSchema();
            }
            catch
            {
                // Best-effort rollback of the new generation; the compaction failure is rethrown.
                try { DropTable(database, nextName); } catch { /* best-effort; the compaction failure is rethrown */ }
                throw;
            }

            var previousName = tableName;
            var previousRaw = rawTable;
            manifest.Table = nextName;
            WriteManifest(DatabasePath, manifest);   // commit point

            table = next;
            rawTable = nextRaw;
            tableName = nextName;
            tombstones.Clear();

            // The previous generation cannot be dropped in this session: SharpCoreDB keeps a
            // written table's .dat open, DROP TABLE against that open file de-catalogues the
            // table but orphans the file, and DROP after disposing the table throws. So the
            // handle is released and the data file deleted here to reclaim the space now; the
            // catalogue entry is removed by DropLeftoverGenerations at the next open, where a
            // fileless table drops cleanly. The store is already consistent either way.
            try
            {
                (previousRaw as IDisposable)?.Dispose();
                File.Delete(Path.Combine(DatabasePath, previousName + ".dat"));
            }
            catch
            {
                // Best-effort space reclamation; the store is already consistent if this fails.
            }
        }

        private IQueueTable OpenTable(IDatabase db, string name, out ITable raw)
        {
            EnsureSchema(db, name);
            if (!db.TryGetTable(name, out raw))
                throw new InvalidOperationException("Failed to initialize the " + name + " table in SharpCoreDB.");
            RepairTableSchemaLists(raw);
            IQueueTable queueTable = new SharpCoreDbQueueTable(db, raw);
            return tableDecorator == null ? queueTable : tableDecorator(queueTable);
        }

        /// <summary>
        /// Drops table generations other than the active one, and deletes generation data files
        /// that no catalogued table owns. Either can only exist if a previous compaction was
        /// interrupted, or its final DROP failed, on either side of the manifest commit. Nothing
        /// here has been written in this session, so the engine holds no handle on it yet.
        /// </summary>
        private static void DropLeftoverGenerations(IDatabase db, string databasePath, string activeName)
        {
            var catalogued = new HashSet<string>(StringComparer.Ordinal);
            List<string> leftovers = [];
            foreach (var info in db.GetTables())
            {
                var name = info.Name;
                catalogued.Add(name);
                if (string.Equals(name, activeName, StringComparison.Ordinal)) continue;
                if (IsGenerationName(name)) leftovers.Add(name);
            }
            foreach (var name in leftovers) DropTable(db, name);
            if (leftovers.Count > 0) db.Flush();

            foreach (var file in Directory.GetFiles(databasePath, DefaultTableName + "*.dat"))
            {
                var stem = Path.GetFileNameWithoutExtension(file);
                if (!IsGenerationName(stem) || catalogued.Contains(stem)) continue;
                // Best-effort delete; a file still open elsewhere is retried at the next open.
                try { File.Delete(file); } catch (IOException) { /* best-effort; retried at the next open */ }
            }
        }

        private static bool IsGenerationName(string name) =>
            string.Equals(name, DefaultTableName, StringComparison.Ordinal) ||
            name.StartsWith(DefaultTableName + GenerationSuffix, StringComparison.Ordinal);

        private static void DropTable(IDatabase db, string name) => db.ExecuteSQL("DROP TABLE " + name);

        private static string NextGenerationName(string current)
        {
            var generation = 0;
            var marker = current.LastIndexOf(GenerationSuffix, StringComparison.Ordinal);
            if (marker >= 0) int.TryParse(current.AsSpan(marker + GenerationSuffix.Length), NumberStyles.Integer, CultureInfo.InvariantCulture, out generation);
            return DefaultTableName + GenerationSuffix + (generation + 1).ToString(CultureInfo.InvariantCulture);
        }

        /// <summary>
        /// Returns a copy of <paramref name="source"/> with
        /// <see cref="DatabaseConfig.EnableBatchEncryption"/> forced on, which SharpCoreDB
        /// requires in order to encrypt table data files at rest. The copy is reflective so
        /// options added by a future SharpCoreDB release carry over instead of being silently
        /// reset to their defaults.
        /// </summary>
        private static DatabaseConfig WithBatchEncryption(DatabaseConfig? source)
        {
            var clone = new DatabaseConfig { EnableBatchEncryption = true };
            if (source == null) return clone;

            // DatabaseConfig properties are init-only, so the copy goes through reflection
            // (PropertyInfo.SetValue invokes an init accessor the same way a serializer does).
            // EnableBatchEncryption is deliberately not copied: it is forced on above.
            foreach (var property in typeof(DatabaseConfig).GetProperties(BindingFlags.Public | BindingFlags.Instance))
            {
                if (!property.CanRead || !property.CanWrite || property.GetIndexParameters().Length != 0) continue;
                if (property.Name == nameof(DatabaseConfig.EnableBatchEncryption)) continue;
                property.SetValue(clone, property.GetValue(source));
            }
            return clone;
        }

        private static void EnsureSchema(IDatabase db, string name)
        {
            // NOTE: BIGINT (DataType.Long/Int64) is required for length/created_ticks/
            // modified_ticks because DateTime.Ticks (~6.4e17) overflows DataType.Integer
            // (Int32). area stays INTEGER (Int32); -1 marks a tombstone.
            db.ExecuteSQL("CREATE TABLE IF NOT EXISTS " + name + " (" +
                "key TEXT PRIMARY KEY, " +
                "area INTEGER NOT NULL, " +
                "value TEXT NOT NULL, " +
                "length BIGINT NOT NULL, " +
                "created_ticks BIGINT NOT NULL, " +
                "modified_ticks BIGINT NOT NULL)");
        }

        /// <summary>
        /// SharpCoreDB <c>Database.Load()</c> fills IsAuto/IsNotNull/DefaultValues/
        /// ColumnCollations after deserialization but NOT DefaultExpressions or
        /// ColumnCheckExpressions. A reopened table then throws ArgumentOutOfRangeException
        /// from Table.Insert/Update. This normalizes all per-column lists to the column count
        /// (mirroring the pattern SharpCoreDB uses itself).
        /// </summary>
        private static void RepairTableSchemaLists(ITable table)
        {
            if (table is not SharpCoreDB.DataStructures.Table concrete) return;

            var count = concrete.Columns.Count;
            while (concrete.IsAuto.Count < count) concrete.IsAuto.Add(false);
            while (concrete.IsNotNull.Count < count) concrete.IsNotNull.Add(false);
            while (concrete.DefaultValues.Count < count) concrete.DefaultValues.Add(null);
            while (concrete.DefaultExpressions.Count < count) concrete.DefaultExpressions.Add(null);
            while (concrete.ColumnCheckExpressions.Count < count) concrete.ColumnCheckExpressions.Add(null);
            while (concrete.ColumnCollations.Count < count) concrete.ColumnCollations.Add(CollationType.Binary);
        }

        // ----- index ------------------------------------------------------------------------

        /// <summary>
        /// Reads every row and rebuilds the per-area key index and tombstone set from scratch.
        /// Called once at open and again if a multi-key mutation (<see cref="Purge"/>) fails
        /// part-way.
        /// </summary>
        private void RebuildIndex()
        {
            foreach (StorageArea area in Enum.GetValues<StorageArea>())
                index[area] = new SortedDictionary<string, RowMetadata>(StringComparer.Ordinal);
            tombstones.Clear();

            foreach (var row in table.Select())
            {
                var composite = GetValue(row, "key");
                if (composite == null) continue;
                if (IsTombstone(row)) { tombstones.Add(composite); continue; }
                if (!TrySplitCompositeKey(composite, out var area, out var key)) continue;
                index[area][key] = RowMetadata.FromRow(row);
            }
        }

        /// <summary>
        /// Re-derives one index entry from the table after a mutation failed, so the index
        /// reflects whatever the table actually holds. Never throws: it runs inside catch
        /// blocks and must not mask the original failure.
        /// </summary>
        private void ResyncIndex(StorageArea area, string key)
        {
            try
            {
                var rowId = CompositeKey(area, key);
                var row = table.FindByPrimaryKey(rowId);
                if (row == null)
                {
                    index[area].Remove(key);
                    tombstones.Remove(rowId);
                }
                else if (IsTombstone(row))
                {
                    index[area].Remove(key);
                    tombstones.Add(rowId);
                }
                else
                {
                    index[area][key] = RowMetadata.FromRow(row);
                    tombstones.Remove(rowId);
                }
            }
            catch
            {
                // Never throws: this runs inside catch blocks and must not mask the original failure.
            }
        }

        private long IndexedRowCount()
        {
            long count = 0;
            foreach (var areaIndex in index.Values) count += areaIndex.Count;
            return count;
        }

        private static string CompositeKey(StorageArea area, string key) =>
            ((int)area).ToString(CultureInfo.InvariantCulture) + ":" + key;

        private static bool TrySplitCompositeKey(string composite, out StorageArea area, out string key)
        {
            area = default;
            key = string.Empty;
            var separator = composite.IndexOf(':');
            if (separator <= 0) return false;
            if (!int.TryParse(composite.AsSpan(0, separator), NumberStyles.Integer, CultureInfo.InvariantCulture, out var value)) return false;
            if (!Enum.IsDefined(typeof(StorageArea), value)) return false;
            area = (StorageArea)value;
            key = composite.Substring(separator + 1);
            return true;
        }

        // ----- lock and manifest ------------------------------------------------------------

        /// <summary>
        /// Takes the exclusive ownership lock for the store directory. Acquired before
        /// SharpCoreDB opens so a second opener fails here with a clear message rather than
        /// somewhere inside the engine. <c>FileShare.None</c> is a mandatory lock on Windows
        /// and an advisory <c>flock</c> on Unix, which .NET processes honor among themselves.
        /// </summary>
        private static FileStream AcquireLock(string databasePath)
        {
            var lockPath = Path.Combine(databasePath, LockFileName);
            try
            {
                return new FileStream(lockPath, FileMode.OpenOrCreate, FileAccess.ReadWrite, FileShare.None);
            }
            catch (IOException ex)
            {
                throw new IOException(
                    "The SharpCoreDB store at '" + databasePath + "' is already open in this or another process. " +
                    "SharpCoreDbMessageStore requires exclusive ownership of its directory.", ex);
            }
        }

        /// <summary>
        /// Returns true when the directory has no SharpCoreDB database yet (no directory-mode
        /// <c>meta.dat</c>) and no ServiceMq store manifest — i.e. this open is creating a brand
        /// new store. The engine default described on <see cref="DefaultNewStoreConfig"/> is applied
        /// only in that case.
        /// </summary>
        private static bool IsNewStoreDirectory(string databasePath) =>
            !File.Exists(Path.Combine(databasePath, "meta.dat")) &&
            !File.Exists(Path.Combine(databasePath, ManifestFileName));

        /// <summary>
        /// Loads <c>servicemq-store.json</c> if present. Returns null when the directory has no
        /// manifest yet; the caller decides whether that means "new store" or "unsupported".
        /// </summary>
        private static StoreManifest? TryLoadManifest(string databasePath)
        {
            var manifestPath = Path.Combine(databasePath, ManifestFileName);
            if (!File.Exists(manifestPath)) return null;

            StoreManifest? manifest;
            try { manifest = JsonSerializer.Deserialize<StoreManifest>(File.ReadAllBytes(manifestPath), ManifestJson); }
            catch (JsonException ex)
            {
                throw new InvalidDataException("The ServiceMq store manifest at " + manifestPath + " is not valid JSON.", ex);
            }
            if (manifest == null)
                throw new InvalidDataException("The ServiceMq store manifest at " + manifestPath + " is empty.");
            return manifest;
        }

        /// <summary>
        /// Validates an existing manifest, or creates one for a directory that has no rows yet.
        /// A directory with rows but no manifest predates the manifest (the unreleased
        /// pre-7.1.0 layout) and is rejected rather than silently re-keyed: every payload in it
        /// would fail authentication under a freshly generated salt.
        /// </summary>
        private static StoreManifest ResolveManifest(string databasePath, StoreManifest? existing, long rowCount, string? engineMarker)
        {
            var manifestPath = Path.Combine(databasePath, ManifestFileName);
            if (existing != null)
            {
                if (existing.FormatVersion != CurrentFormatVersion)
                    throw new NotSupportedException(
                        "The ServiceMq store at '" + databasePath + "' uses formatVersion " + existing.FormatVersion +
                        ", which is not supported by this version of ServiceMq.SharpCoreDb (supports " + CurrentFormatVersion + ").");
                if (!string.Equals(existing.Kdf, KeyDerivationFunction, StringComparison.Ordinal))
                    throw new NotSupportedException(
                        "The ServiceMq store at '" + databasePath + "' uses key derivation '" + existing.Kdf +
                        "', which is not supported by this version of ServiceMq.SharpCoreDb.");
                if (existing.Iterations <= 0)
                    throw new InvalidDataException("The ServiceMq store manifest at " + manifestPath + " has an invalid iteration count.");
                if (existing.DecodeSalt().Length != SaltLength)
                    throw new InvalidDataException("The ServiceMq store manifest at " + manifestPath + " has an invalid salt; expected " + SaltLength + " bytes.");
                if (existing.Engine is not null &&
                    existing.Engine != EngineMarkerFast &&
                    existing.Engine != EngineMarkerPageBased)
                    throw new NotSupportedException(
                        "The ServiceMq store at '" + databasePath + "' was created with engine '" + existing.Engine +
                        "', which is not supported by this version of ServiceMq.SharpCoreDb.");
                existing.Table ??= DefaultTableName;
                return existing;
            }

            if (rowCount > 0)
                throw new InvalidDataException(
                    "The ServiceMq store at '" + databasePath + "' holds " + rowCount + " row(s) but has no " + ManifestFileName + ". " +
                    "It was created by a pre-release layout that this version cannot read; there is no migration. " +
                    "Recreate the store in a new directory.");

            var manifest = new StoreManifest
            {
                FormatVersion = CurrentFormatVersion,
                Kdf = KeyDerivationFunction,
                Iterations = DefaultKeyDerivationIterations,
                PayloadEnvelopeVersion = EnvelopeVersion,
                Salt = Convert.ToBase64String(RandomNumberGenerator.GetBytes(SaltLength)),
                Table = DefaultTableName,
                Engine = engineMarker
            };
            WriteManifest(databasePath, manifest);
            return manifest;
        }

        /// <summary>
        /// Writes the manifest atomically (temp file, flush to disk, rename over). Losing this
        /// file makes every stored payload undecryptable, so a crash mid-write must leave the
        /// previous copy intact. The exclusive lock is already held, so there is no writer race.
        /// </summary>
        private static void WriteManifest(string databasePath, StoreManifest manifest)
        {
            var manifestPath = Path.Combine(databasePath, ManifestFileName);
            var temporaryPath = manifestPath + ".tmp";
            using (var stream = new FileStream(temporaryPath, FileMode.Create, FileAccess.Write, FileShare.None))
            {
                stream.Write(JsonSerializer.SerializeToUtf8Bytes(manifest, ManifestJson));
                stream.Flush(true);
            }
            File.Move(temporaryPath, manifestPath, overwrite: true);
        }

        private static byte[] DerivePayloadKey(string masterPassword, StoreManifest manifest) =>
            Rfc2898DeriveBytes.Pbkdf2(Encoding.UTF8.GetBytes(masterPassword), manifest.DecodeSalt(),
                manifest.Iterations, HashAlgorithmName.SHA256, 32);

        // ----- envelope ---------------------------------------------------------------------

        /// <summary>
        /// Seals a payload with AES-256-GCM. Envelope: version(1) | nonce(12) | tag(16) |
        /// ciphertext, Base64-encoded. The composite row key is authenticated as associated
        /// data, so a ciphertext cannot be moved between rows or areas undetected.
        /// </summary>
        private string Protect(string plaintext, string associatedData)
        {
            var plain = Encoding.UTF8.GetBytes(plaintext);
            var nonce = RandomNumberGenerator.GetBytes(NonceLength);
            var cipher = new byte[plain.Length];
            var tag = new byte[TagLength];
            payloadCipher.Encrypt(nonce, plain, cipher, tag, Encoding.UTF8.GetBytes(associatedData));

            var buffer = new byte[1 + NonceLength + TagLength + cipher.Length];
            buffer[0] = EnvelopeVersion;
            Buffer.BlockCopy(nonce, 0, buffer, 1, NonceLength);
            Buffer.BlockCopy(tag, 0, buffer, 1 + NonceLength, TagLength);
            Buffer.BlockCopy(cipher, 0, buffer, 1 + NonceLength + TagLength, cipher.Length);
            return Convert.ToBase64String(buffer);
        }

        /// <summary>
        /// Opens an envelope produced by <see cref="Protect"/>. Throws
        /// <see cref="CryptographicException"/> on a wrong master password, a tampered
        /// payload, or an unrecognized envelope.
        /// </summary>
        private string Unprotect(string storedValue, string associatedData)
        {
            byte[] buffer;
            try { buffer = Convert.FromBase64String(storedValue); }
            catch (FormatException ex)
            {
                throw new CryptographicException("The stored ServiceMq payload is not a valid encrypted envelope.", ex);
            }

            if (buffer.Length < 1 + NonceLength + TagLength || buffer[0] != EnvelopeVersion)
                throw new CryptographicException("The stored ServiceMq payload is not a recognized encrypted envelope.");

            var cipher = buffer.AsSpan(1 + NonceLength + TagLength);
            var plain = new byte[cipher.Length];
            payloadCipher.Decrypt(buffer.AsSpan(1, NonceLength), cipher,
                buffer.AsSpan(1 + NonceLength, TagLength), plain, Encoding.UTF8.GetBytes(associatedData));
            return Encoding.UTF8.GetString(plain);
        }

        // ----- row helpers ------------------------------------------------------------------

        private static string? GetValue(Dictionary<string, object> row, string name)
        {
            foreach (var kvp in row)
            {
                if (string.Equals(kvp.Key, name, StringComparison.OrdinalIgnoreCase))
                    return kvp.Value?.ToString();
            }
            return null;
        }

        private static long GetInt64(Dictionary<string, object> row, string name)
        {
            foreach (var kvp in row)
            {
                if (string.Equals(kvp.Key, name, StringComparison.OrdinalIgnoreCase))
                    return ToInt64(kvp.Value);
            }
            return 0;
        }

        private static long ToInt64(object value)
        {
            if (value == null) return 0;
            if (value is long l) return l;
            if (value is int i) return i;
            if (value is double d) return (long)d;
            if (value is decimal m) return (long)m;
            return Convert.ToInt64(value);
        }

        private readonly struct RowMetadata(long length, long createdTicks, long modifiedTicks)
        {
            public long Length { get; } = length;
            public long CreatedTicks { get; } = createdTicks;
            public long ModifiedTicks { get; } = modifiedTicks;

            public static RowMetadata FromRow(Dictionary<string, object> row) =>
                new(GetInt64(row, "length"), GetInt64(row, "created_ticks"), GetInt64(row, "modified_ticks"));
        }

        /// <summary>
        /// On-disk description of how payloads in this store are protected and which table
        /// generation is live. Versioned so a later release can recognise and migrate older
        /// layouts instead of failing authentication.
        /// </summary>
        private sealed class StoreManifest
        {
            public int FormatVersion { get; set; }
            public string Kdf { get; set; } = string.Empty;
            public int Iterations { get; set; }
            public int PayloadEnvelopeVersion { get; set; }
            public string Salt { get; set; } = string.Empty;
            /// <summary>Active table name; compaction advances it through generations.</summary>
            public string? Table { get; set; }

            /// <summary>
            /// Optional engine marker recording which layout created the store: <c>"pagebased"</c>
            /// for the current new-store default, <c>"fast"</c> for the legacy variable-length
            /// default the 7.x line and the pre-switch 8.0.0 builds used. Absent on stores created
            /// by 7.1.0 / SharpCoreDB 1.9.3 or when the caller supplied an explicit
            /// <see cref="DatabaseConfig"/>. Reopening must use the same configuration the store
            /// was created with, so a null <see cref="DatabaseConfig"/> maps back through this field.
            /// </summary>
            public string? Engine { get; set; }

            public byte[] DecodeSalt()
            {
                try { return Convert.FromBase64String(Salt); }
                catch (FormatException) { return []; }
            }
        }
    }
}
