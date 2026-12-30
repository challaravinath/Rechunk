namespace Rechunk.Chaos;

/// <summary>Store, seed, and run sizes for one crash-after-upsert scenario.</summary>
public sealed record CrashAfterUpsertOptions
{
    public required ChaosStoreConfig Store { get; init; }
    public int Seed { get; init; }
    public required int WorkerCount { get; init; }
    public required int OperationsPerWorker { get; init; }
    public required int KillCount { get; init; }
    public string Scope { get; init; } = WorkerDocuments.DefaultScope;
    public TimeSpan WorkerTimeout { get; init; } = TimeSpan.FromSeconds(30);
}

/// <summary>Counts and the invariant report from one crash-after-upsert run.</summary>
public sealed record CrashAfterUpsertResult(
    int Seed,
    string ScheduleSummary,
    int KillsScheduled,
    int KillsFired,
    int OperationsCompleted,
    int ClaimsRecovered,
    int VectorsRecovered,
    InvariantReport Invariants,
    TimeSpan Duration);

/// <summary>
/// Hard-kills real workers between the vector upsert and the commit, then runs Rechunk recovery
/// and checks that acknowledged documents survived.
/// </summary>
public static class CrashAfterUpsertScenario
{
    private const int ClaimTake = 10_000;

    /// <summary>Runs the scenario. Throws when a worker fails, counts do not match, or recovery leaves orphans.</summary>
    public static async Task<CrashAfterUpsertResult> RunAsync(CrashAfterUpsertOptions options, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(options);
        ArgumentNullException.ThrowIfNull(options.Store);
        options.Store.Validate();
        if (options.WorkerCount < 1 || options.OperationsPerWorker < 1)
        {
            throw new ArgumentOutOfRangeException(nameof(options), "WorkerCount and OperationsPerWorker have to be at least 1.");
        }

        var total = checked(options.WorkerCount * options.OperationsPerWorker);
        if (options.KillCount < 1 || options.KillCount >= total)
        {
            throw new ArgumentOutOfRangeException(
                nameof(options),
                "KillCount has to be at least 1 and smaller than the total operations.");
        }

        if (string.IsNullOrWhiteSpace(options.Scope))
        {
            throw new ArgumentException("Scope can not be blank.", nameof(options));
        }

        var clock = System.Diagnostics.Stopwatch.StartNew();
        await using var bundle = await ChaosStoreFactory.CreateAsync(options.Store, ct).ConfigureAwait(false);
        var store = options.Store with { KeyPrefix = bundle.KeyPrefix };
        var schedule = new FaultScheduleOptions
        {
            Seed = options.Seed,
            WorkerCount = options.WorkerCount,
            OperationsPerWorker = options.OperationsPerWorker,
            KillCount = options.KillCount,
            AllowedKinds = [FaultKind.KillAfterUpsert],
        };
        var workers = await ChaosWorkerRun.RunAsync(
            new ChaosWorkerRunOptions
            {
                Store = store,
                Schedule = schedule,
                Scope = options.Scope,
                Timeout = options.WorkerTimeout,
            },
            ct).ConfigureAwait(false);

        var killsScheduled = workers.Schedule.Faults.Count(fault => fault.Kind == FaultKind.KillAfterUpsert);
        if (workers.KillsFired != killsScheduled)
        {
            throw new InvalidOperationException(
                "The run fired " + workers.KillsFired + " kill(s) but the schedule listed " + killsScheduled + ".");
        }

        if (workers.Acknowledged.Count != total - workers.KillsFired
            || workers.OperationsCompleted != workers.Acknowledged.Count)
        {
            throw new InvalidOperationException(
                "Acknowledged operations have to equal total operations minus kills fired.");
        }

        await WaitForExpiredLeasesAsync(bundle, options.Scope, ct).ConfigureAwait(false);
        var leftover = await bundle.Fingerprints.ListExpiredClaimsAsync(options.Scope, DateTimeOffset.MaxValue, ClaimTake, ct)
            .ConfigureAwait(false);
        if (leftover.Count != workers.KillsFired)
        {
            throw new InvalidOperationException(
                "Leftover claims before recovery have to equal kills fired.");
        }

        var vectorsBefore = await bundle.Vectors.CountAsync(options.Scope, ct).ConfigureAwait(false);
        if (vectorsBefore != workers.Acknowledged.Count + workers.KillsFired)
        {
            throw new InvalidOperationException(
                "Vector count before recovery has to equal acknowledged operations plus kills fired.");
        }

        var recovered = await RecoverAsync(bundle, options.Scope, ct).ConfigureAwait(false);
        if (recovered.Failed > 0)
        {
            throw new InvalidOperationException("Expired-claim recovery left " + recovered.Failed + " claim(s) in place.");
        }

        if (recovered.ClaimsRemoved != workers.KillsFired)
        {
            throw new InvalidOperationException("Claims recovered have to equal kills fired.");
        }

        await AssertAcknowledgedAsync(bundle, options.Scope, workers.Acknowledged, ct).ConfigureAwait(false);
        var vectorsAfter = await bundle.Vectors.CountAsync(options.Scope, ct).ConfigureAwait(false);
        if (vectorsAfter != workers.Acknowledged.Count)
        {
            throw new InvalidOperationException("Vector count after recovery has to equal acknowledged operations.");
        }

        var report = await new InvariantChecker([new BijectionCheck()]).RunAsync(
            new InvariantContext
            {
                Scope = options.Scope,
                Store = bundle.Revisions,
                Vectors = bundle.Vectors,
                Fingerprints = bundle.Fingerprints,
            },
            ct).ConfigureAwait(false);
        if (!report.Passed)
        {
            throw new InvalidOperationException(report.ToSummary());
        }

        clock.Stop();
        return new CrashAfterUpsertResult(
            options.Seed,
            workers.Schedule.ToSummary(),
            killsScheduled,
            workers.KillsFired,
            workers.OperationsCompleted,
            recovered.ClaimsRemoved,
            recovered.VectorsDeleted,
            report,
            clock.Elapsed);
    }

    // Poll until every leftover claim is past its lease. A fixed long sleep would hide a stuck lease.
    private static async Task WaitForExpiredLeasesAsync(ChaosStoreBundle bundle, string scope, CancellationToken ct)
    {
        var deadline = DateTime.UtcNow + bundle.ClaimLeaseDuration + TimeSpan.FromSeconds(2);
        while (true)
        {
            ct.ThrowIfCancellationRequested();
            var pending = await bundle.Fingerprints.ListExpiredClaimsAsync(scope, DateTimeOffset.MaxValue, ClaimTake, ct)
                .ConfigureAwait(false);
            if (pending.Count == 0)
            {
                return;
            }

            var expired = await bundle.Fingerprints.ListExpiredClaimsAsync(scope, DateTimeOffset.UtcNow, ClaimTake, ct)
                .ConfigureAwait(false);
            if (expired.Count >= pending.Count)
            {
                return;
            }

            if (DateTime.UtcNow >= deadline)
            {
                throw new TimeoutException("Dead worker leases did not expire before recovery.");
            }

            await Task.Delay(50, ct).ConfigureAwait(false);
        }
    }

    // SweepExpiredClaimsAsync deletes the orphan vectors first, then drops the expired claims.
    private static async Task<ExpiredClaimSweepResult> RecoverAsync(ChaosStoreBundle bundle, string scope, CancellationToken ct)
    {
        var pipeline = RechunkPipeline.CreateBuilder()
            .UseFingerprintStore(bundle.Fingerprints)
            .UseSimHash()
            .UseMinHash()
            .Configure(o => o.Store.LeaseDuration = bundle.ClaimLeaseDuration)
            .Build();
        var ingestor = new ChunkIngestor(pipeline, new HashEmbedder(), bundle.Vectors, new InMemoryDeadLetterStore());
        return await ingestor.SweepExpiredClaimsAsync(scope, ct).ConfigureAwait(false);
    }

    private static async Task AssertAcknowledgedAsync(
        ChaosStoreBundle bundle,
        string scope,
        IReadOnlyList<AcknowledgedOperation> acknowledged,
        CancellationToken ct)
    {
        foreach (var operation in acknowledged)
        {
            ct.ThrowIfCancellationRequested();
            var manifest = await bundle.Revisions.GetAsync(scope, WorkerDocuments.Id(operation.WorkerIndex, operation.OperationIndex), ct)
                .ConfigureAwait(false);
            if (manifest is null || manifest.IsDeleted)
            {
                throw new InvalidOperationException(
                    "Document chaos-w" + operation.WorkerIndex + "-op" + operation.OperationIndex
                    + " was acknowledged and is not committed.");
            }
        }
    }
}
