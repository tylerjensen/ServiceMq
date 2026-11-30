#nullable enable

using System;
using System.Diagnostics;
using System.IO;
using System.Threading.Tasks;
using SharpCoreDB;
using SharpCoreDB.Interfaces;
using Xunit;

namespace ServiceMq.Tests.SharpCoreDb
{
    /// <summary>
    /// Crash consistency: does a completed <see cref="DurabilityMode.FlushToDisk"/> operation
    /// survive an abrupt process death, and is the store still readable when the process is killed
    /// mid-write? A real kill is required — an in-process test would take the test runner with it —
    /// so these run <c>ServiceMq.Tests.SharpCoreDb.CrashHost</c> as a child process and kill it.
    /// </summary>
    public class SharpCoreDbCrashConsistencyTests
    {
        /// <summary>Must match <c>CrashHost.Program.Password</c>.</summary>
        private const string Password = "servicemq-crash-consistency-password";

        private const int Rows = 200;
        private const int MinimumLoopingRows = 20;

        public static TheoryData<string> Engines => new() { "default", "legacy" };

        /// <summary>
        /// Every row whose durable write returned must be present after the process is killed
        /// without a Dispose, a Flush or a graceful close.
        /// </summary>
        [Theory]
        [MemberData(nameof(Engines))]
        public async Task CompletedDurableWrites_SurviveAProcessKill(string engine)
        {
            var root = SharpCoreDbStorageTests.NewRoot();
            try
            {
                var exitCode = await RunCrashHostAsync(root, "complete", engine, expectOutput: "READY", killDelay: TimeSpan.Zero);
                Assert.NotEqual(0, exitCode);   // the host was killed, it did not exit cleanly

                using var store = Open(root, engine);
                Assert.Equal(Rows, store.GetStatistics(StorageArea.Outgoing).Count);
                Assert.Equal(Rows, store.GetKeys(StorageArea.Outgoing).Count);
                for (var i = 0; i < Rows; i++)
                {
                    Assert.True(store.Contains(StorageArea.Outgoing, Key(i)), "missing key " + Key(i));
                    Assert.Equal(Payload(i), store.Read(StorageArea.Outgoing, Key(i)).Value);
                }
            }
            finally { SharpCoreDbStorageTests.Cleanup(root); }
        }

        /// <summary>
        /// Killed while writing (no clean shutdown, a write may have been in flight): the reopened
        /// store must be usable, its index must agree with the table, and every row it does report
        /// must carry a complete payload — no torn or half-written record.
        /// </summary>
        [Theory]
        [MemberData(nameof(Engines))]
        public async Task KilledMidWrite_LeavesAReadableStoreWithoutTornRows(string engine)
        {
            var root = SharpCoreDbStorageTests.NewRoot();
            try
            {
                var exitCode = await RunCrashHostAsync(root, "looping", engine, expectOutput: "STARTED", killDelay: TimeSpan.FromMilliseconds(400));
                Assert.NotEqual(0, exitCode);

                using var store = Open(root, engine);

                var keys = store.GetKeys(StorageArea.Outgoing);
                Assert.True(keys.Count >= MinimumLoopingRows,
                    "expected at least " + MinimumLoopingRows + " durable rows to have completed, found " + keys.Count);

                // The in-memory index is rebuilt from the data file on open; it must not disagree with
                // GetStatistics, which walks the same rebuild.
                Assert.Equal(keys.Count, store.GetStatistics(StorageArea.Outgoing).Count);

                foreach (var key in keys)
                {
                    var index = ParseIndex(key);
                    var value = store.Read(StorageArea.Outgoing, key).Value;
                    Assert.Equal(Payload(index), value);   // a torn record would fail here or throw above
                }

                // The crash must not poison the instance: it keeps accepting durable writes.
                store.Write(StorageArea.Outgoing, "after-crash.omq", "still works", DurabilityMode.FlushToDisk);
                Assert.Equal("still works", store.Read(StorageArea.Outgoing, "after-crash.omq").Value);
            }
            finally { SharpCoreDbStorageTests.Cleanup(root); }
        }

        private static SharpCoreDbMessageStore Open(string root, string engine) =>
            engine switch
            {
                "legacy" => new SharpCoreDbMessageStore(root, Password, new DatabaseConfig { AutoFixedWidthRecords = false }),
                "pagebased" => new SharpCoreDbMessageStore(root, Password, new DatabaseConfig { StorageEngineType = StorageEngineType.PageBased }),
                _ => new SharpCoreDbMessageStore(root, Password)   // provider default (PageBased)
            };

        // Must match CrashHost.Program.Key/Payload. Duplicated on purpose: the test only needs the
        // host executable and does not link its assembly.
        private static string Key(int index) => "k" + index.ToString("D5") + ".omq";

        private static string Payload(int index) => "payload-" + index;

        private static int ParseIndex(string key) =>
            int.Parse(key.Substring(1, 5), System.Globalization.CultureInfo.InvariantCulture);

        /// <summary>
        /// Starts the crash host, waits for its readiness line, kills the whole process tree, and
        /// returns the exit code. Fails with the host's output when it never becomes ready.
        /// </summary>
        private static async Task<int> RunCrashHostAsync(string storePath, string mode, string engine, string expectOutput, TimeSpan killDelay)
        {
            var startInfo = new ProcessStartInfo(ResolveDotnetPath())
            {
                RedirectStandardOutput = true,
                RedirectStandardError = true,
                UseShellExecute = false,
                CreateNoWindow = true
            };
            startInfo.ArgumentList.Add(ResolveCrashHostPath());
            startInfo.ArgumentList.Add(storePath);
            startInfo.ArgumentList.Add(mode);
            startInfo.ArgumentList.Add(engine);
            startInfo.ArgumentList.Add(Rows.ToString(System.Globalization.CultureInfo.InvariantCulture));

            using var process = Process.Start(startInfo)!;
            var errorDrain = process.StandardError.ReadToEndAsync();
            try
            {
                var ready = await WaitForLineAsync(process, expectOutput, TimeSpan.FromSeconds(60)).ConfigureAwait(false);
                if (!ready)
                {
                    var error = await errorDrain.ConfigureAwait(false);
                    Assert.Fail("crash host did not report '" + expectOutput + "' (exit " + SafeExitCode(process) +
                        "). stderr: " + error);
                }

                if (killDelay > TimeSpan.Zero) await Task.Delay(killDelay).ConfigureAwait(false);

                process.Kill(entireProcessTree: true);
                using var timeout = new System.Threading.CancellationTokenSource(TimeSpan.FromSeconds(30));
                await process.WaitForExitAsync(timeout.Token).ConfigureAwait(false);
                return process.ExitCode;
            }
            finally
            {
                if (!process.HasExited) process.Kill(entireProcessTree: true);
            }
        }

        private static async Task<bool> WaitForLineAsync(Process process, string expected, TimeSpan timeout)
        {
            var deadline = DateTime.UtcNow + timeout;
            while (DateTime.UtcNow < deadline)
            {
                var readLine = process.StandardOutput.ReadLineAsync();
                var completed = await Task.WhenAny(readLine, Task.Delay(deadline - DateTime.UtcNow)).ConfigureAwait(false);
                if (completed != readLine) return false;

                var line = await readLine.ConfigureAwait(false);
                if (line == null) return false;                        // host exited before reporting
                if (string.Equals(line.Trim(), expected, StringComparison.Ordinal)) return true;
            }
            return false;
        }

        private static int SafeExitCode(Process process)
        {
            try { return process.HasExited ? process.ExitCode : int.MinValue; }
            catch (InvalidOperationException) { return int.MinValue; }
        }

        /// <summary>
        /// Locates the crash host's assembly next to the test build (same configuration and TFM) by
        /// walking up to the repository root that holds <c>src/ServiceMq.slnx</c>.
        /// </summary>
        private static string ResolveCrashHostPath()
        {
            var testOutput = new DirectoryInfo(AppContext.BaseDirectory.TrimEnd(
                Path.DirectorySeparatorChar, Path.AltDirectorySeparatorChar));
            var targetFramework = testOutput.Name;
            var configuration = testOutput.Parent?.Name ?? "Release";

            for (var directory = testOutput; directory != null; directory = directory.Parent)
            {
                if (!File.Exists(Path.Combine(directory.FullName, "src", "ServiceMq.slnx"))) continue;

                var hostPath = Path.Combine(directory.FullName, "src", "ServiceMq.Tests.SharpCoreDb.CrashHost",
                    "bin", configuration, targetFramework, "ServiceMq.Tests.SharpCoreDb.CrashHost.dll");
                if (File.Exists(hostPath)) return hostPath;

                throw new InvalidOperationException(
                    "The crash host was not found at '" + hostPath + "'. Build the solution first (the test " +
                    "project references it as a build dependency).");
            }

            throw new InvalidOperationException(
                "Could not locate the repository root (src/ServiceMq.slnx) from '" + AppContext.BaseDirectory + "'.");
        }

        /// <summary>
        /// Runs the host through the same muxer that owns the current process, so a test run from a
        /// self-contained or side-by-side install uses the matching runtime.
        /// </summary>
        private static string ResolveDotnetPath() =>
            Environment.GetEnvironmentVariable("DOTNET_HOST_PATH") is { Length: > 0 } hostPath ? hostPath : "dotnet";
    }
}
