using System;
using System.Threading;
using ServiceMq;
using SharpCoreDB;
using SharpCoreDB.Interfaces;

namespace ServiceMq.Tests.SharpCoreDb.CrashHost
{
    /// <summary>
    /// Child process for <c>SharpCoreDbCrashConsistencyTests</c>. Opens a store, writes durable
    /// rows, announces readiness and then waits to be killed — so the parent can prove that a
    /// completed <see cref="DurabilityMode.FlushToDisk"/> operation survives an abrupt process
    /// death (no Dispose, no graceful close, no finalizers).
    /// <para>
    /// Usage: <c>ServiceMq.Tests.SharpCoreDb.CrashHost &lt;storePath&gt; &lt;complete|looping&gt; &lt;default|legacy|pagebased&gt; [rows]</c>
    /// </para>
    /// <para>
    /// Keep <see cref="Key"/> and <see cref="Payload"/> in sync with the test that reads the store
    /// back; the test duplicates the two format strings deliberately, because it must not link the
    /// host assembly (it only needs the executable).
    /// </para>
    /// </summary>
    internal static class Program
    {
        /// <summary>Must match <c>SharpCoreDbCrashConsistencyTests.Password</c>.</summary>
        internal const string Password = "servicemq-crash-consistency-password";

        private static int Main(string[] args)
        {
            if (args.Length < 3)
            {
                Console.Error.WriteLine("usage: <storePath> <complete|looping> <default|pagebased> [rows]");
                return 2;
            }

            var storePath = args[0];
            var mode = args[1];
            var engine = args[2];
            var rows = args.Length > 3 ? int.Parse(args[3], System.Globalization.CultureInfo.InvariantCulture) : 200;

            var config = engine switch
            {
                "legacy" => new DatabaseConfig { AutoFixedWidthRecords = false },
                "pagebased" => new DatabaseConfig { StorageEngineType = StorageEngineType.PageBased },
                _ => null   // provider default
            };

            var store = config == null
                ? new SharpCoreDbMessageStore(storePath, Password)
                : new SharpCoreDbMessageStore(storePath, Password, config);

            if (mode == "complete")
            {
                for (var i = 0; i < rows; i++)
                    store.Write(StorageArea.Outgoing, Key(i), Payload(i), DurabilityMode.FlushToDisk);

                Console.WriteLine("READY");
                Console.Out.Flush();
                Thread.Sleep(Timeout.Infinite);   // the parent kills us here
                return 0;
            }

            // looping: keep writing until the parent kills us mid-stream, so the reopen has to cope
            // with a half-finished write rather than a tidy shutdown. Announce readiness only after
            // a batch has completed, so the test always has rows to verify.
            const int MinimumRows = 20;
            for (var i = 0; i < MinimumRows; i++)
                store.Write(StorageArea.Outgoing, Key(i), Payload(i), DurabilityMode.FlushToDisk);

            Console.WriteLine("STARTED");
            Console.Out.Flush();
            for (var i = MinimumRows; ; i++)
                store.Write(StorageArea.Outgoing, Key(i), Payload(i), DurabilityMode.FlushToDisk);
        }

        /// <summary>Key format shared with the crash-consistency test.</summary>
        internal static string Key(int index) => "k" + index.ToString("D5") + ".omq";

        /// <summary>Payload format shared with the crash-consistency test.</summary>
        internal static string Payload(int index) => "payload-" + index;
    }
}
