using System.Diagnostics;

namespace Rechunk.Chaos.Tests;

public sealed class WorkerSupervisorTests
{
    private static readonly TimeSpan ReadyTimeout = TimeSpan.FromSeconds(15);
    private static readonly TimeSpan ExitTimeout = TimeSpan.FromSeconds(15);
    private static readonly string ChaosAssemblyPath = Path.Combine(AppContext.BaseDirectory, "Rechunk.Chaos.dll");

    [Fact]
    public async Task Clean_exit_captures_stdout_and_reports_success()
    {
        Assert.True(File.Exists(ChaosAssemblyPath), ChaosAssemblyPath);
        await using var supervisor = new WorkerSupervisor();
        var worker = supervisor.Start(WorkerStartOptions.ForChaosBinary(ChaosAssemblyPath, ["--echo", "chaos-ok"]));

        var result = await worker.WaitForExitAsync(ExitTimeout, CancellationToken.None);

        Assert.Equal(worker.ProcessId, result.ProcessId);
        Assert.Equal(0, result.ExitCode);
        Assert.False(result.WasKilled);
        Assert.Contains("chaos-ok", result.StandardOutput, StringComparison.Ordinal);
        Assert.Equal(string.Empty, result.StandardError);
        Assert.True(result.Elapsed >= TimeSpan.Zero);
        AssertProcessGone(result.ProcessId);
    }

    [Fact]
    public async Task Hard_kill_stops_a_ready_child_and_reaps_it()
    {
        await using var supervisor = new WorkerSupervisor();
        var worker = supervisor.Start(WorkerStartOptions.ForChaosBinary(ChaosAssemblyPath, ["--sleep-ms", "60000"]));
        var ready = await worker.WaitForOutputLineAsync(
            line => line == "ready",
            ReadyTimeout,
            CancellationToken.None);

        Assert.Equal("ready", ready);
        await worker.KillAsync(CancellationToken.None);
        var result = await worker.WaitForExitAsync(ExitTimeout, CancellationToken.None);

        Assert.True(result.WasKilled);
        Assert.NotEqual(0, result.ExitCode);
        Assert.Contains("ready", result.StandardOutput, StringComparison.Ordinal);
        AssertProcessGone(result.ProcessId);
    }

    [Fact]
    public async Task Supervisor_dispose_kills_every_tracked_child()
    {
        int firstId;
        int secondId;
        await using (var supervisor = new WorkerSupervisor())
        {
            var first = supervisor.Start(WorkerStartOptions.ForChaosBinary(ChaosAssemblyPath, ["--sleep-ms", "60000"]));
            var second = supervisor.Start(WorkerStartOptions.ForChaosBinary(ChaosAssemblyPath, ["--sleep-ms", "60000"]));
            firstId = first.ProcessId;
            secondId = second.ProcessId;
            await first.WaitForOutputLineAsync(line => line == "ready", ReadyTimeout, CancellationToken.None);
            await second.WaitForOutputLineAsync(line => line == "ready", ReadyTimeout, CancellationToken.None);
            Assert.NotEqual(firstId, secondId);
        }

        AssertProcessGone(firstId);
        AssertProcessGone(secondId);
    }

    [Fact]
    public async Task WaitForOutputLineAsync_throws_when_the_line_never_arrives()
    {
        await using var supervisor = new WorkerSupervisor();
        var worker = supervisor.Start(WorkerStartOptions.ForChaosBinary(ChaosAssemblyPath, ["--sleep-ms", "8000"]));
        await worker.WaitForOutputLineAsync(line => line == "ready", ReadyTimeout, CancellationToken.None);

        var error = await Assert.ThrowsAsync<TimeoutException>(() =>
            worker.WaitForOutputLineAsync(
                line => line == "never-appears",
                TimeSpan.FromMilliseconds(400),
                CancellationToken.None));

        Assert.Contains("Timed out", error.Message, StringComparison.Ordinal);
        AssertProcessAlive(worker.ProcessId);
    }

    private static void AssertProcessGone(int processId)
    {
        try
        {
            using var process = Process.GetProcessById(processId);
            Assert.True(process.HasExited, "Process " + processId + " is still running.");
        }
        catch (ArgumentException)
        {
        }
        catch (InvalidOperationException)
        {
        }
    }

    private static void AssertProcessAlive(int processId)
    {
        using var process = Process.GetProcessById(processId);
        Assert.False(process.HasExited);
    }
}
