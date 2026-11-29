#nullable enable

using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.IO;
using System.Linq;
using System.Runtime.InteropServices;
using ServiceMq;
using SharpCoreDB;
using SharpCoreDB.Interfaces;

namespace ServiceMq.Benchmarks
{
    /// <summary>
    /// In-process IMessageStore comparison: SQLite provider vs SharpCoreDB provider.
    /// Each operation is measured over several samples on freshly prepared fixtures and the
    /// median is reported, so no sample benefits from an earlier one having emptied the table
    /// or created the rows it is supposed to touch.
    /// </summary>
    internal static class Program
    {
        private const int Samples = 3;
        private const int WriteCount = 5000;
        private const int ReadCount = 5000;
        private const int ContainsCount = 5000;
        private const int AppendCount = 1000;
        private const int MoveCount = 500;
        private const int DeleteCount = 500;
        private const int PurgeRows = 500;
        private const string BenchmarkPassword = "servicemq-benchmark-master-password";
        private const string SharpEngineOption = "--sharpcoredb-engine=";

        public static void Main(string[] args)
        {
            var sharpConfig = ResolveSharpConfig(args);
            Console.WriteLine("ServiceMq Storage Provider Benchmark (SQLite vs SharpCoreDB)");
            Console.WriteLine($"  OS:        {RuntimeInformation.OSDescription} ({RuntimeInformation.OSArchitecture})");
            Console.WriteLine($"  Runtime:   {RuntimeInformation.FrameworkDescription} ({RuntimeInformation.ProcessArchitecture})");
            Console.WriteLine($"  CPU:       {Environment.ProcessorCount} logical processors");
            Console.WriteLine($"  Method:    median of {Samples} samples per operation, fixtures rebuilt per sample,");
            Console.WriteLine($"             both providers run sequentially in this one process");
            Console.WriteLine($"  SharpCoreDB engine: {DescribeSharpConfig(sharpConfig)}");
            var appVolume = new DriveInfo(Path.GetPathRoot(AppContext.BaseDirectory)!);
            Console.WriteLine($"  App volume: {appVolume.Name.TrimEnd('\\')} ({appVolume.DriveFormat})" +
                (string.Equals(appVolume.DriveFormat, "NTFS", StringComparison.OrdinalIgnoreCase)
                    ? string.Empty
                    : "  <-- non-NTFS: SharpCoreDB's IDatabase.Flush() metadata save is ~7x slower here; ServiceMq no longer calls it per operation, but engine-level numbers are skewed"));
            Console.WriteLine();

            var sqliteRoot = Path.Combine(Path.GetTempPath(), "ServiceMq.Benchmarks", "sqlite-" + Guid.NewGuid().ToString("N"));
            var sharpRoot = Path.Combine(Path.GetTempPath(), "ServiceMq.Benchmarks", "sharpcoredb-" + Guid.NewGuid().ToString("N"));
            Directory.CreateDirectory(sqliteRoot);
            Directory.CreateDirectory(sharpRoot);

            try
            {
                using (var sqlite = new SqliteMessageStore(Path.Combine(sqliteRoot, "queue.db")))
                {
                    Run("SQLite (net8.0 provider, unencrypted)", sqlite);
                }

                using (var sharp = sharpConfig == null
                    ? new SharpCoreDbMessageStore(sharpRoot, BenchmarkPassword)
                    : new SharpCoreDbMessageStore(sharpRoot, BenchmarkPassword, sharpConfig))
                {
                    Run("SharpCoreDB (net11.0, " + DescribeSharpConfig(sharpConfig) + ", AES-256-GCM payload encryption)", sharp);
                }
            }
            finally
            {
                try { if (Directory.Exists(sqliteRoot)) Directory.Delete(sqliteRoot, true); }
                catch { /* best-effort temp cleanup; nothing to do on failure */ }
                try { if (Directory.Exists(sharpRoot)) Directory.Delete(sharpRoot, true); }
                catch { /* best-effort temp cleanup; nothing to do on failure */ }
            }

            Console.WriteLine();
            Console.WriteLine("Note: SharpCoreDB performs provider-level AES-256-GCM encryption on every");
            Console.WriteLine("payload (Write/Append/Move), which SQLite does not offer out of the box. The");
            Console.WriteLine("encryption overhead is included in these numbers, so write-side rows are not");
            Console.WriteLine("comparing equivalent work.");
        }

        /// <summary>
        /// Optional engine selection for A/B runs:
        /// <c>--sharpcoredb-engine=default|columnar|pagebased</c>. With no argument the provider's
        /// own default is used (PageBased), so the reported numbers stay
        /// comparable with earlier releases. <c>legacy</c> selects the variable-length layout the
        /// 7.x line used, <c>pagebased</c> needs an explicit
        /// <see cref="DatabaseConfig"/> because SharpCoreDB's <c>Auto</c> no longer selects it.
        /// </summary>
        private static DatabaseConfig? ResolveSharpConfig(string[] args)
        {
            var option = args.FirstOrDefault(a => a.StartsWith(SharpEngineOption, StringComparison.OrdinalIgnoreCase));
            if (option == null) return null;

            var value = option.Substring(SharpEngineOption.Length).Trim();
            switch (value.ToLowerInvariant())
            {
                case "default": return null;
                case "legacy": return new DatabaseConfig { AutoFixedWidthRecords = false };
                case "columnar": return new DatabaseConfig();
                case "pagebased": return new DatabaseConfig { StorageEngineType = StorageEngineType.PageBased };
                default:
                    throw new ArgumentException(
                        "Unknown " + SharpEngineOption + "'" + value + "'. Use default, legacy, columnar or pagebased.", nameof(args));
            }
        }

        private static string DescribeSharpConfig(DatabaseConfig? config) =>
            config == null
                ? "provider default (pagebased)"
                : config.StorageEngineType == StorageEngineType.PageBased
                    ? "pagebased engine"
                    : config.AutoFixedWidthRecords
                        ? "columnar fixed-width (engine default)"
                        : "legacy variable-length";

        private static void Run(string title, IMessageStore store)
        {
            Console.WriteLine($"=== {title} ===");

            // Warm-up
            store.Write(StorageArea.Outgoing, "warmup", "warmup", DurabilityMode.FlushToDisk);
            store.Flush();

            MeasureWrite(store);
            MeasureBufferedWrite(store);
            MeasureContains(store);
            MeasureRead(store);
            MeasureAppend(store);
            MeasureStatistics(store);
            MeasureMove(store);
            MeasurePurge(store);
            MeasureDelete(store);

            store.Flush();
            Console.WriteLine();
        }

        // Durable point writes. Each sample writes a distinct key range so every write is an
        // insert, not an overwrite of the previous sample.
        private static void MeasureWrite(IMessageStore store)
        {
            Measure("Write (FlushToDisk)", WriteCount, sample =>
            {
                for (int i = 0; i < WriteCount; i++)
                    store.Write(StorageArea.Outgoing, WriteKey(sample, i), BuildPayload(i), DurabilityMode.FlushToDisk);
            });
        }

        // Buffered writes, with the flush that makes them durable included in the timing.
        private static void MeasureBufferedWrite(IMessageStore store)
        {
            Measure("Write (Buffered + 1 Flush)", WriteCount, sample =>
            {
                for (int i = 0; i < WriteCount; i++)
                    store.Write(StorageArea.Incoming, $"buf-s{sample}-{i}", BuildPayload(i), DurabilityMode.Buffered);
                store.Flush();
            });
        }

        // Point lookups over the rows written by sample 0 of the durable-write run.
        private static void MeasureContains(IMessageStore store)
        {
            Measure("Contains", ContainsCount, _ =>
            {
                for (int i = 0; i < ContainsCount; i++)
                {
                    if (!store.Contains(StorageArea.Outgoing, WriteKey(0, i))) throw new InvalidOperationException("missing");
                }
            });
        }

        private static void MeasureRead(IMessageStore store)
        {
            Measure("Read", ReadCount, _ =>
            {
                for (int i = 0; i < ReadCount; i++)
                {
                    var e = store.Read(StorageArea.Outgoing, WriteKey(0, i));
                    if (e.Value == null) throw new InvalidOperationException("null value");
                }
            });
        }

        // Append to rows that already exist, so the measured path is read-decrypt-concat-
        // encrypt-update, not the missing-key shortcut that simply performs a Write.
        private static void MeasureAppend(IMessageStore store)
        {
            Measure("Append to existing (FlushToDisk)", AppendCount,
                setup: sample =>
                {
                    for (int i = 0; i < AppendCount; i++)
                        store.Write(StorageArea.Sent, $"audit-s{sample}-{i}", BuildPayload(i), DurabilityMode.FlushToDisk);
                },
                action: sample =>
                {
                    for (int i = 0; i < AppendCount; i++)
                        store.Append(StorageArea.Sent, $"audit-s{sample}-{i}", BuildPayload(i), DurabilityMode.FlushToDisk);
                });
        }

        private static void MeasureStatistics(IMessageStore store)
        {
            Measure("GetStatistics", 100, _ =>
            {
                for (int i = 0; i < 100; i++) store.GetStatistics(StorageArea.Outgoing);
            });
        }

        // Each sample moves its own key range, so every Move finds a source row.
        private static void MeasureMove(IMessageStore store)
        {
            Measure("Move (Outgoing → DeadLetter)", MoveCount,
                setup: sample =>
                {
                    for (int i = 0; i < MoveCount; i++)
                    {
                        if (!store.Contains(StorageArea.Outgoing, WriteKey(sample, i)))
                            store.Write(StorageArea.Outgoing, WriteKey(sample, i), BuildPayload(i), DurabilityMode.FlushToDisk);
                    }
                },
                action: sample =>
                {
                    for (int i = 0; i < MoveCount; i++)
                        store.Move(StorageArea.Outgoing, StorageArea.DeadLetter, WriteKey(sample, i));
                });
        }

        // One purge that removes PurgeRows rows, freshly written per sample. Reported per row.
        private static void MeasurePurge(IMessageStore store)
        {
            Measure($"Purge ({PurgeRows} rows, per row)", PurgeRows,
                setup: sample =>
                {
                    for (int i = 0; i < PurgeRows; i++)
                        store.Write(StorageArea.Read, $"purge-s{sample}-{i}", BuildPayload(i), DurabilityMode.Buffered);
                    store.Flush();
                },
                action: _ => store.Purge(StorageArea.Read, DateTime.UtcNow.AddSeconds(1)));
        }

        // Deletes the rows the Move run placed in DeadLetter for the same sample.
        private static void MeasureDelete(IMessageStore store)
        {
            Measure("Delete (DeadLetter)", DeleteCount,
                setup: sample =>
                {
                    for (int i = 0; i < DeleteCount; i++)
                    {
                        if (!store.Contains(StorageArea.DeadLetter, WriteKey(sample, i)))
                            store.Write(StorageArea.DeadLetter, WriteKey(sample, i), BuildPayload(i), DurabilityMode.FlushToDisk);
                    }
                },
                action: sample =>
                {
                    for (int i = 0; i < DeleteCount; i++)
                        store.Delete(StorageArea.DeadLetter, WriteKey(sample, i));
                });
        }

        private static string WriteKey(int sample, int i) => $"msg-s{sample}-{i}";

        private static string BuildPayload(int i) => $"payload-{i}-" + new string('x', 64);

        private static void Measure(string name, int iterations, Action<int> action) =>
            Measure(name, iterations, null, action);

        private static void Measure(string name, int iterations, Action<int>? setup, Action<int> action)
        {
            var elapsed = new List<double>(Samples);
            for (int sample = 0; sample < Samples; sample++)
            {
                setup?.Invoke(sample);
                PrepareForMeasurement();

                var sw = Stopwatch.StartNew();
                action(sample);
                sw.Stop();
                elapsed.Add(sw.Elapsed.TotalMilliseconds);
            }

            elapsed.Sort();
            var median = elapsed[elapsed.Count / 2];
            var opsPerSec = (long)(iterations / (median / 1000.0));
            Console.WriteLine($"  {name,-34} median {median,9:F1} ms  ({opsPerSec,10:N0} ops/sec)   min {elapsed[0],8:F1}  max {elapsed[elapsed.Count - 1],8:F1} ms");
        }

        private static void PrepareForMeasurement()
        {
            // Forcing a full GC before each timed sample is deliberate benchmark methodology:
            // it isolates the provider under test from prior allocations so the median reflects
            // steady-state work rather than GC noise carried over from the previous sample.
            GC.Collect(); // NOSONAR(S1215): intentional benchmark isolation
            GC.WaitForPendingFinalizers();
            GC.Collect(); // NOSONAR(S1215): intentional benchmark isolation
        }
    }
}
