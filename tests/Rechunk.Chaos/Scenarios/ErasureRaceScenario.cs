namespace Rechunk.Chaos;

/// <summary>Store, seed, and timeouts for one erasure-race scenario.</summary>
public sealed record ErasureRaceOptions
{
    public required ChaosStoreConfig Store { get; init; }
    public int Seed { get; init; }
    public string Scope { get; init; } = WorkerDocuments.DefaultScope;
    public TimeSpan WorkerTimeout { get; init; } = TimeSpan.FromSeconds(30);
}

/// <summary>Counts, receipts, and the invariant report from one erasure-race run.</summary>
public sealed record ErasureRaceResult(
    int Seed,
    int KillsFired,
    bool FrozenIngestBlocked,
    ErasureReceipt FirstReceipt,
    ErasureReceipt RepeatReceipt,
    InvariantReport Invariants,
    TimeSpan Duration);

/// <summary>
/// Kills a real erase process after freeze and again after the first vector delete, checks that ingest
/// stays blocked while the subject is frozen, then resumes and runs the four invariant checks.
/// </summary>
public static class ErasureRaceScenario
{
    private static readonly string ChaosAssemblyPath = ErasureRaceSupport.ResolveAssembly();

    public static async Task<ErasureRaceResult> RunAsync(ErasureRaceOptions options, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(options);
        ArgumentNullException.ThrowIfNull(options.Store);
        options.Store.Validate();
        if (options.Store.WrappingKey is null)
        {
            throw new ArgumentException("The erasure race needs a wrapping key so receipts can be verified after a kill.", nameof(options));
        }

        if (string.IsNullOrWhiteSpace(options.Scope))
        {
            throw new ArgumentException("Scope can not be blank.", nameof(options));
        }

        if (options.WorkerTimeout <= TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(options), "WorkerTimeout has to be positive.");
        }

        var clock = System.Diagnostics.Stopwatch.StartNew();
        await using var bundle = await ChaosStoreFactory.CreateAsync(options.Store, ct).ConfigureAwait(false);
        var store = options.Store with { KeyPrefix = bundle.KeyPrefix ?? options.Store.KeyPrefix };
        await bundle.EnsureScopeKeyAsync(options.Scope, ct).ConfigureAwait(false);
        var seeded = await ErasureRaceSupport.SeedAsync(bundle, options.Scope, ct).ConfigureAwait(false);

        await KillEraseAsync(store, options, 0, FaultKind.KillAfterCommit, ErasureWorkload.PlanOperation, ct).ConfigureAwait(false);
        var planId = await ErasureRaceSupport.RequirePlanIdAsync(bundle, options.Scope, ct).ConfigureAwait(false);
        await ErasureRaceSupport.AssertNoReceiptWhileDataRemainsAsync(bundle, options.Scope, seeded.TargetChunks, ct).ConfigureAwait(false);

        if (!await RunFrozenIngestAsync(store, options, ct).ConfigureAwait(false))
        {
            throw new InvalidOperationException("Ingest during freeze was not blocked.");
        }

        await KillEraseAsync(store, options, ErasureWorkload.ResumeOperation, FaultKind.KillAfterUpsert, ErasureWorkload.ResumeOperation, ct)
            .ConfigureAwait(false);
        await ErasureRaceSupport.AssertNoReceiptWhileDataRemainsAsync(bundle, options.Scope, seeded.TargetChunks, ct).ConfigureAwait(false);

        await FinishEraseAsync(store, options, ct).ConfigureAwait(false);
        var first = await ErasureRaceSupport.ReadReceiptAsync(bundle, options.Scope, planId, ct).ConfigureAwait(false);
        var again = await ErasureRaceSupport.RepeatEraseAsync(bundle, options.Scope, ct).ConfigureAwait(false);
        await ErasureRaceSupport.AssertRecoveredAsync(bundle, options.Scope, seeded, ct).ConfigureAwait(false);
        var report = await ErasureRaceSupport.CheckInvariantsAsync(bundle, options.Scope, seeded, first, again, ct).ConfigureAwait(false);
        if (!report.Passed)
        {
            throw new InvalidOperationException(report.ToSummary());
        }

        clock.Stop();
        return new ErasureRaceResult(options.Seed, 2, true, first, again, report, clock.Elapsed);
    }

    private static async Task KillEraseAsync(
        ChaosStoreConfig store, ErasureRaceOptions options, int start, FaultKind kind, int operation, CancellationToken ct)
    {
        var seed = ErasureRaceSupport.SeedFor(options.Seed, kind, operation);
        var workerOptions = ErasureRaceSupport.EraseWorker(store, options.Scope, start, seed, kills: 1, kind);
        await using var supervisor = new WorkerSupervisor();
        var worker = supervisor.Start(ErasureRaceSupport.StartInfo(ChaosAssemblyPath, store, workerOptions));
        var line = await worker.WaitForOutputLineAsync(text => KillPointVectorSink.TryParseKillSignal(text, out _), options.WorkerTimeout, ct)
            .ConfigureAwait(false);
        if (!KillPointVectorSink.TryParseKillSignal(line, out var signal) || signal.Kind != kind || signal.OperationIndex != operation)
        {
            await worker.KillAsync(ct).ConfigureAwait(false);
            throw new InvalidOperationException("The erase worker wrote an unexpected kill line: " + line);
        }

        await worker.KillAsync(ct).ConfigureAwait(false);
        var killed = await worker.WaitForExitAsync(options.WorkerTimeout, ct).ConfigureAwait(false);
        if (!killed.WasKilled)
        {
            throw new InvalidOperationException("The erase worker exited without a hard kill.");
        }
    }

    private static async Task FinishEraseAsync(ChaosStoreConfig store, ErasureRaceOptions options, CancellationToken ct)
    {
        var workerOptions = ErasureRaceSupport.EraseWorker(
            store, options.Scope, ErasureWorkload.ResumeOperation, options.Seed, kills: 0, FaultKind.KillAfterCommit);
        await RunWorkerAsync(store, workerOptions, options.WorkerTimeout, ct).ConfigureAwait(false);
    }

    private static async Task<bool> RunFrozenIngestAsync(ChaosStoreConfig store, ErasureRaceOptions options, CancellationToken ct)
    {
        var run = await ChaosWorkerRun.RunAsync(
            new ChaosWorkerRunOptions
            {
                Store = store,
                Schedule = new FaultScheduleOptions { Seed = options.Seed, WorkerCount = 1, OperationsPerWorker = 1 },
                Scope = options.Scope,
                Timeout = options.WorkerTimeout,
                Workload = WorkerWorkloads.IngestFrozen,
            },
            ct).ConfigureAwait(false);
        return run.OperationsCompleted == 1;
    }

    private static async Task RunWorkerAsync(
        ChaosStoreConfig store, WorkerCommandOptions options, TimeSpan timeout, CancellationToken ct)
    {
        await using var supervisor = new WorkerSupervisor();
        var worker = supervisor.Start(ErasureRaceSupport.StartInfo(ChaosAssemblyPath, store, options));
        var done = await worker.WaitForExitAsync(timeout, ct).ConfigureAwait(false);
        if (done.WasKilled || done.ExitCode != 0)
        {
            throw new InvalidOperationException("Worker failed" + Environment.NewLine + done.StandardError);
        }
    }
}
