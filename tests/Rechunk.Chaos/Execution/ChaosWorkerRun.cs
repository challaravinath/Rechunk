using System.Globalization;
using System.Runtime.ExceptionServices;

namespace Rechunk.Chaos;

/// <summary>Inputs for one parent-driven worker run. The store prefix must already be resolved.</summary>
public sealed record ChaosWorkerRunOptions
{
    public required ChaosStoreConfig Store { get; init; }
    public required FaultScheduleOptions Schedule { get; init; }
    public string Scope { get; init; } = WorkerDocuments.DefaultScope;
    public TimeSpan Timeout { get; init; } = TimeSpan.FromSeconds(30);
    public string Workload { get; init; } = WorkerWorkloads.Documents;
}

/// <summary>One document a worker wrote a chaos-op line for.</summary>
public readonly record struct AcknowledgedOperation(int WorkerIndex, int OperationIndex);

/// <summary>What the worker processes acknowledged and which scheduled kills actually fired.</summary>
public sealed record ChaosWorkerRunResult(
    FaultSchedule Schedule,
    int KillsFired,
    int OperationsCompleted,
    IReadOnlyList<AcknowledgedOperation> Acknowledged);

/// <summary>
/// Starts one process per worker, hard-kills on a matching kill line, and starts a replacement at the
/// next operation so later kills for that worker still happen. Child processes are always cleaned up.
/// </summary>
public static class ChaosWorkerRun
{
    /// <summary>Runs every worker to completion, applying the generated kill schedule.</summary>
    public static async Task<ChaosWorkerRunResult> RunAsync(ChaosWorkerRunOptions options, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(options);
        ArgumentNullException.ThrowIfNull(options.Store);
        ArgumentNullException.ThrowIfNull(options.Schedule);
        options.Store.Validate();
        if (options.Timeout <= TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(options), "Timeout has to be positive.");
        }

        if (string.IsNullOrWhiteSpace(options.Scope))
        {
            throw new ArgumentException("Scope can not be blank.", nameof(options));
        }

        var schedule = FaultSchedule.Generate(options.Schedule);
        var assembly = ResolveAssembly();
        await using var supervisor = new WorkerSupervisor();
        using var linked = CancellationTokenSource.CreateLinkedTokenSource(ct);
        var tasks = new Task<WorkerDriveResult>[options.Schedule.WorkerCount];
        for (var worker = 0; worker < tasks.Length; worker++)
        {
            tasks[worker] = DriveWorkerAsync(supervisor, options, schedule, assembly, worker, linked.Token);
        }

        ExceptionDispatchInfo? failure = null;
        var driven = new WorkerDriveResult[tasks.Length];
        try
        {
            var pending = tasks.ToList();
            while (pending.Count > 0)
            {
                var finished = await Task.WhenAny(pending).ConfigureAwait(false);
                pending.Remove(finished);
                var result = await finished.ConfigureAwait(false);
                driven[result.WorkerIndex] = result;
            }
        }
        catch (Exception ex)
        {
            failure = ExceptionDispatchInfo.Capture(ex);
        }

        if (failure is not null)
        {
            // Stop the other workers now. Their later errors are discarded so the first one stays.
            linked.Cancel();
            try { await supervisor.KillAllAsync(CancellationToken.None).ConfigureAwait(false); } catch (Exception) { }
            try { await Task.WhenAll(tasks).ConfigureAwait(false); } catch (Exception) { }
            failure.Throw();
        }

        var acknowledged = driven.SelectMany(result => result.Acknowledged).ToArray();
        return new ChaosWorkerRunResult(
            schedule,
            driven.Sum(result => result.KillsFired),
            acknowledged.Length,
            acknowledged);
    }

    private static async Task<WorkerDriveResult> DriveWorkerAsync(
        WorkerSupervisor supervisor,
        ChaosWorkerRunOptions options,
        FaultSchedule schedule,
        string assembly,
        int workerIndex,
        CancellationToken ct)
    {
        var acknowledged = new List<AcknowledgedOperation>();
        var killsFired = 0;
        var start = 0;
        while (start < options.Schedule.OperationsPerWorker)
        {
            ct.ThrowIfCancellationRequested();
            var worker = Start(supervisor, options, assembly, workerIndex, start);
            var cursor = new LineCursor();
            var killedAt = -1;
            while (killedAt < 0)
            {
                var line = await ReadLineAsync(worker, cursor, workerIndex, options.Timeout, ct).ConfigureAwait(false);
                if (KillPointVectorSink.TryParseKillSignal(line, out var signal))
                {
                    VerifyKill(schedule, workerIndex, signal);
                    await worker.KillAsync(ct).ConfigureAwait(false);
                    var killed = await worker.WaitForExitAsync(options.Timeout, ct).ConfigureAwait(false);
                    if (!killed.WasKilled)
                    {
                        throw Fail(workerIndex, "exited without a hard kill after a kill line.", killed.StandardError);
                    }

                    killsFired++;
                    killedAt = signal.OperationIndex;
                    break;
                }

                if (TryParseOperation(line, out var opWorker, out var operation))
                {
                    if (opWorker != workerIndex || operation < start)
                    {
                        throw Fail(workerIndex, "wrote an operation line that does not belong to this process: " + line, string.Empty);
                    }

                    acknowledged.Add(new AcknowledgedOperation(workerIndex, operation));
                    continue;
                }

                if (line.StartsWith(WorkerCommand.DonePrefix + " ", StringComparison.Ordinal))
                {
                    var done = await worker.WaitForExitAsync(options.Timeout, ct).ConfigureAwait(false);
                    if (done.WasKilled || done.ExitCode != 0)
                    {
                        throw Fail(workerIndex, "exited with code " + done.ExitCode.ToString(CultureInfo.InvariantCulture) + ".", done.StandardError);
                    }

                    return new WorkerDriveResult(workerIndex, killsFired, acknowledged);
                }
            }

            start = killedAt + 1;
        }

        return new WorkerDriveResult(workerIndex, killsFired, acknowledged);
    }

    private static SupervisedWorker Start(
        WorkerSupervisor supervisor, ChaosWorkerRunOptions options, string assembly, int workerIndex, int start)
    {
        var workerOptions = new WorkerCommandOptions
        {
            Store = options.Store,
            WorkerIndex = workerIndex,
            Schedule = options.Schedule,
            StartOperation = start,
            Scope = options.Scope,
            ConnectionEnvironmentVariable = WorkerCommandOptions.DefaultConnectionEnvironmentVariable,
            WrappingKeyEnvironmentVariable = WorkerWrappingKey.EnvironmentName(options.Store, null),
            Workload = options.Workload,
        };
        return supervisor.Start(WorkerStartOptions.ForChaosBinary(
            assembly,
            WorkerArguments.ToArguments(workerOptions),
            WorkerWrappingKey.ProcessEnvironment(options.Store)));
    }

    private static async Task<string> ReadLineAsync(
        SupervisedWorker worker, LineCursor cursor, int workerIndex, TimeSpan timeout, CancellationToken ct)
    {
        try
        {
            cursor.BeginScan();
            return await worker.WaitForOutputLineAsync(cursor.Accept, timeout, ct).ConfigureAwait(false);
        }
        catch (OperationCanceledException)
        {
            throw;
        }
        catch (TimeoutException ex)
        {
            await worker.KillAsync(CancellationToken.None).ConfigureAwait(false);
            var timedOut = await worker.WaitForExitAsync(TimeSpan.FromSeconds(5), CancellationToken.None).ConfigureAwait(false);
            throw Fail(workerIndex, "timed out.", timedOut.StandardError, ex);
        }
        catch (InvalidOperationException ex)
        {
            var exited = await worker.WaitForExitAsync(timeout, ct).ConfigureAwait(false);
            throw Fail(
                workerIndex,
                "exited with code " + exited.ExitCode.ToString(CultureInfo.InvariantCulture) + " before finishing.",
                exited.StandardError,
                ex);
        }
    }

    private static void VerifyKill(FaultSchedule schedule, int workerIndex, KillSignal signal)
    {
        if (signal.WorkerIndex != workerIndex)
        {
            throw Fail(workerIndex, "wrote a kill line for worker " + signal.WorkerIndex.ToString(CultureInfo.InvariantCulture) + ".", string.Empty);
        }

        if (!schedule.TryGetFault(signal.WorkerIndex, signal.OperationIndex, out var fault) || fault.Kind != signal.Kind)
        {
            throw Fail(
                workerIndex,
                "wrote a kill line that is not on the schedule: "
                    + KillPointVectorSink.FormatKillSignal(signal.WorkerIndex, signal.OperationIndex, signal.Kind),
                string.Empty);
        }
    }

    private static bool TryParseOperation(string line, out int worker, out int operation)
    {
        worker = 0;
        operation = 0;
        if (!line.StartsWith(WorkerCommand.OperationPrefix + " ", StringComparison.Ordinal))
        {
            return false;
        }

        var parts = line.Split(' ');
        return parts.Length >= 3
            && TryField(parts[1], "worker=", out worker)
            && TryField(parts[2], "operation=", out operation);
    }

    private static bool TryField(string part, string prefix, out int value)
    {
        value = 0;
        return part.StartsWith(prefix, StringComparison.Ordinal)
            && int.TryParse(part[prefix.Length..], NumberStyles.None, CultureInfo.InvariantCulture, out value);
    }

    private static string ResolveAssembly()
    {
        var location = typeof(WorkerCommand).Assembly.Location;
        if (!string.IsNullOrWhiteSpace(location) && File.Exists(location))
        {
            return location;
        }

        var fallback = Path.Combine(AppContext.BaseDirectory, "Rechunk.Chaos.dll");
        return File.Exists(fallback)
            ? fallback
            : throw new InvalidOperationException("The chaos worker assembly was not found.");
    }

    private static InvalidOperationException Fail(int workerIndex, string detail, string standardError, Exception? inner = null)
    {
        var message = "Worker " + workerIndex.ToString(CultureInfo.InvariantCulture) + " " + detail;
        if (!string.IsNullOrWhiteSpace(standardError))
        {
            message += Environment.NewLine + standardError;
        }

        return new InvalidOperationException(message, inner);
    }

    private sealed record WorkerDriveResult(int WorkerIndex, int KillsFired, IReadOnlyList<AcknowledgedOperation> Acknowledged);

    // WaitForOutputLineAsync rescans stdout from the start, so already handled lines are skipped.
    private sealed class LineCursor
    {
        private int _consumed;
        private int _scan;

        public void BeginScan() => _scan = 0;

        public bool Accept(string line)
        {
            if (!KillPointVectorSink.TryParseKillSignal(line, out _)
                && !line.StartsWith(WorkerCommand.OperationPrefix + " ", StringComparison.Ordinal)
                && !line.StartsWith(WorkerCommand.DonePrefix + " ", StringComparison.Ordinal))
            {
                return false;
            }

            if (_scan++ < _consumed)
            {
                return false;
            }

            _consumed++;
            return true;
        }
    }
}
