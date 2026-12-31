using System.Globalization;

namespace Rechunk.Chaos;

/// <summary>Optional hooks so a test can skip real delays or return from the kill wait.</summary>
public sealed record WorkerRuntime
{
    public Func<int, CancellationToken, Task>? DelayAsync { get; init; }
    public Func<Task>? ParkAsync { get; init; }
}

/// <summary>
/// One child process that ingests its share of documents through RevisionTracker and applies its faults.
/// Resume rule: --start-operation is the first operation this process runs. After a kill on operation K,
/// the parent starts the replacement at K+1, so the replacement does not re-run K and does not fire that kill again.
/// </summary>
public static class WorkerCommand
{
    public const string Name = "--worker";
    public const string FaultPrefix = "chaos-fault";
    public const string StartPrefix = "chaos-worker start";
    public const string OperationPrefix = "chaos-op";
    public const string DonePrefix = "chaos-worker done";

    /// <summary>Parses worker arguments and runs the worker. Connection strings are not written to error.</summary>
    public static int Execute(string[] args, TextWriter output, TextWriter error)
    {
        ArgumentNullException.ThrowIfNull(args);
        ArgumentNullException.ThrowIfNull(output);
        ArgumentNullException.ThrowIfNull(error);
        try
        {
            return RunAsync(WorkerArguments.Parse(args), output, error).GetAwaiter().GetResult();
        }
        catch (Exception ex) when (ex is ArgumentException or ArgumentOutOfRangeException)
        {
            error.WriteLine(ex.Message);
            return 1;
        }
        catch (Exception ex)
        {
            error.WriteLine(FormatFailure(ex, -1, null, null));
            return 1;
        }
    }

    /// <summary>Runs the worker in this process. Tests pass a runtime that does not park forever.</summary>
    public static async Task<int> RunAsync(
        WorkerCommandOptions options,
        TextWriter output,
        TextWriter error,
        WorkerRuntime? runtime = null,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(options);
        ArgumentNullException.ThrowIfNull(output);
        ArgumentNullException.ThrowIfNull(error);
        WorkerArguments.Validate(options);
        runtime ??= new WorkerRuntime();
        var progress = new RunProgress();
        try
        {
            return await RunCoreAsync(options, output, runtime, progress, ct).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            error.WriteLine(FormatFailure(ex, progress.Operation, progress.Status, options.Store.ConnectionString));
            return 1;
        }
    }

    private static async Task<int> RunCoreAsync(
        WorkerCommandOptions options,
        TextWriter output,
        WorkerRuntime runtime,
        RunProgress progress,
        CancellationToken ct)
    {
        if (options.Workload == WorkerWorkloads.NearDuplicates)
        {
            return await NearDuplicateWorkload.RunAsync(options, output, ct).ConfigureAwait(false);
        }

        if (options.Workload is WorkerWorkloads.Erase or WorkerWorkloads.IngestFrozen)
        {
            return await RunErasureWorkloadAsync(options, output, runtime, ct).ConfigureAwait(false);
        }

        var schedule = FaultSchedule.Generate(options.Schedule);
        var holder = "chaos-worker-" + options.WorkerIndex.ToString(CultureInfo.InvariantCulture);
        await using var bundle = await ChaosStoreFactory.CreateAsync(options.Store, ct).ConfigureAwait(false);
        var pipeline = RechunkPipeline.CreateBuilder()
            .UseFingerprintStore(bundle.Fingerprints)
            .UseSimHash()
            .UseMinHash()
            .Configure(o => o.Store.LeaseDuration = bundle.ClaimLeaseDuration)
            .Build();
        var tracker = new RevisionTracker(pipeline, bundle.Revisions, new InMemoryDeadLetterStore(), bundle.Audit);
        var sink = new KillPointVectorSink(
            bundle.Vectors, options.WorkerIndex, schedule.ForWorker(options.WorkerIndex), output, runtime.DelayAsync, runtime.ParkAsync);
        var embedder = new HashEmbedder();
        var completed = 0;
        var fired = 0;
        var skipped = 0;
        Write(output, StartPrefix
            + " worker=" + options.WorkerIndex.ToString(CultureInfo.InvariantCulture)
            + " start=" + options.StartOperation.ToString(CultureInfo.InvariantCulture)
            + " operations=" + options.Schedule.OperationsPerWorker.ToString(CultureInfo.InvariantCulture));

        for (var operation = options.StartOperation; operation < options.Schedule.OperationsPerWorker; operation++)
        {
            ct.ThrowIfCancellationRequested();
            progress.Operation = operation;
            progress.Status = null;
            sink.BeginOperation(operation);
            var result = await tracker.ReviseAsync(
                WorkerDocuments.Id(options.WorkerIndex, operation),
                options.Scope,
                WorkerDocuments.Chunks(options.WorkerIndex, operation),
                embedder,
                sink,
                holder,
                ct).ConfigureAwait(false);
            progress.Status = result.Status;
            if (result.Status is not RevisionStatus.Applied and not RevisionStatus.Unchanged)
            {
                throw new InvalidOperationException(
                    "operation " + operation.ToString(CultureInfo.InvariantCulture) + " ended with status " + result.Status + ".");
            }

            schedule.TryGetFault(options.WorkerIndex, operation, out var fault);
            if (fault.Kind == FaultKind.KillAfterCommit)
            {
                if (result.Status == RevisionStatus.Applied)
                {
                    fired++;
                    Write(output, KillPointVectorSink.FormatKillSignal(options.WorkerIndex, operation, fault.Kind));
                    await (runtime.ParkAsync ?? ParkUntilKilledAsync)().ConfigureAwait(false);
                    WriteFault(output, options.WorkerIndex, operation, fault, "fired");
                }
                else
                {
                    skipped++;
                    WriteFault(output, options.WorkerIndex, operation, fault, "skipped");
                }
            }
            else if (fault.Kind != FaultKind.None)
            {
                if (sink.CurrentFaultFired)
                {
                    fired++;
                    WriteFault(output, options.WorkerIndex, operation, fault, "fired");
                }
                else
                {
                    skipped++;
                    WriteFault(output, options.WorkerIndex, operation, fault, "skipped");
                }
            }

            completed++;
            Write(output, OperationPrefix
                + " worker=" + options.WorkerIndex.ToString(CultureInfo.InvariantCulture)
                + " operation=" + operation.ToString(CultureInfo.InvariantCulture)
                + " status=" + result.Status
                + " embedded=" + result.Embedded.ToString(CultureInfo.InvariantCulture));
        }

        Write(output, DonePrefix
            + " worker=" + options.WorkerIndex.ToString(CultureInfo.InvariantCulture)
            + " completed=" + completed.ToString(CultureInfo.InvariantCulture)
            + " fired=" + fired.ToString(CultureInfo.InvariantCulture)
            + " skipped=" + skipped.ToString(CultureInfo.InvariantCulture));
        return 0;
    }

    private static async Task<int> RunErasureWorkloadAsync(
        WorkerCommandOptions options,
        TextWriter output,
        WorkerRuntime runtime,
        CancellationToken ct)
    {
        var schedule = FaultSchedule.Generate(options.Schedule);
        await using var bundle = await ChaosStoreFactory.CreateAsync(options.Store, ct).ConfigureAwait(false);
        if (bundle.Keys is null)
        {
            throw new InvalidOperationException("Erasure needs a wrapping key so the scope key survives a process kill.");
        }

        await bundle.Keys.GetRequiredAsync(options.Scope, ct).ConfigureAwait(false);
        var pipeline = ErasureWorkload.BuildPipeline(bundle);
        var tracker = ErasureWorkload.BuildTracker(bundle, pipeline);
        Write(output, StartPrefix
            + " worker=" + options.WorkerIndex.ToString(CultureInfo.InvariantCulture)
            + " start=" + options.StartOperation.ToString(CultureInfo.InvariantCulture)
            + " operations=" + options.Schedule.OperationsPerWorker.ToString(CultureInfo.InvariantCulture));

        int completed;
        int fired;
        int skipped;
        if (options.Workload == WorkerWorkloads.Erase)
        {
            (completed, fired, skipped) = await ErasureWorkload.RunEraseAsync(
                options, bundle, tracker, schedule, output, runtime, ct).ConfigureAwait(false);
        }
        else
        {
            var status = await ErasureWorkload.RunFrozenIngestAsync(options, tracker, bundle.Vectors, ct).ConfigureAwait(false);
            Write(output, OperationPrefix
                + " worker=" + options.WorkerIndex.ToString(CultureInfo.InvariantCulture)
                + " operation=0 status=" + status
                + " embedded=0");
            completed = 1;
            fired = 0;
            skipped = 0;
        }

        Write(output, DonePrefix
            + " worker=" + options.WorkerIndex.ToString(CultureInfo.InvariantCulture)
            + " completed=" + completed.ToString(CultureInfo.InvariantCulture)
            + " fired=" + fired.ToString(CultureInfo.InvariantCulture)
            + " skipped=" + skipped.ToString(CultureInfo.InvariantCulture));
        return 0;
    }

    private static void WriteFault(TextWriter output, int worker, int operation, ScheduledFault fault, string status)
    {
        var line = FaultPrefix
            + " worker=" + worker.ToString(CultureInfo.InvariantCulture)
            + " operation=" + operation.ToString(CultureInfo.InvariantCulture)
            + " kind=" + fault.Kind
            + " status=" + status;
        if (fault.Kind is FaultKind.DelayBeforeUpsert or FaultKind.DelayAfterUpsert)
        {
            line += " delayMs=" + fault.DelayMs.ToString(CultureInfo.InvariantCulture);
        }

        Write(output, line);
    }

    private static void Write(TextWriter output, string line)
    {
        output.WriteLine(line);
        output.Flush();
    }

    private static string FormatFailure(Exception ex, int operation, RevisionStatus? status, string? connection)
    {
        var line = "Worker failed";
        if (operation >= 0)
        {
            line += ": operation=" + operation.ToString(CultureInfo.InvariantCulture);
        }

        if (status is { } value)
        {
            line += " status=" + value;
        }

        return line + " " + ex.GetType().Name + ": " + Redact(ex.Message, connection);
    }

    private static string Redact(string message, string? connection)
    {
        if (string.IsNullOrEmpty(connection) || string.IsNullOrEmpty(message))
        {
            return message;
        }

        return message.Replace(connection, "[redacted]", StringComparison.Ordinal);
    }

    private static Task ParkUntilKilledAsync() =>
        new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously).Task;

    private sealed class RunProgress
    {
        public int Operation { get; set; } = -1;

        public RevisionStatus? Status { get; set; }
    }
}
