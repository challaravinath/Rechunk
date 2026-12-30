namespace Rechunk.Chaos.Tests;

public sealed class CrashAfterUpsertScenarioTests : IDisposable
{
    private readonly string _directory = Path.Combine(Path.GetTempPath(), "rechunk-chaos-crash-" + Guid.NewGuid().ToString("N"));

    public CrashAfterUpsertScenarioTests() => Directory.CreateDirectory(_directory);

    [Fact]
    public async Task Sqlite_workers_recover_after_kills_between_upsert_and_commit()
    {
        const int workers = 2;
        const int operations = 4;
        const int kills = 3;
        var seed = SeedWithTwoKillsOnOneWorker(workers, operations, kills);
        var options = Options(seed, workers, operations, kills);

        var result = await CrashAfterUpsertScenario.RunAsync(options).WaitAsync(TimeSpan.FromSeconds(20));

        Assert.Equal(seed, result.Seed);
        Assert.Equal(kills, result.KillsScheduled);
        Assert.Equal(kills, result.KillsFired);
        Assert.Equal(workers * operations - kills, result.OperationsCompleted);
        Assert.Equal(kills, result.ClaimsRecovered);
        Assert.Equal(kills, result.VectorsRecovered);
        Assert.True(result.Invariants.Passed, result.Invariants.ToSummary());
        Assert.Equal(new[] { "bijection" }, result.Invariants.ChecksRun);
        Assert.True(result.Duration > TimeSpan.Zero);
        Assert.Contains("\"kind\":\"KillAfterUpsert\"", result.ScheduleSummary, StringComparison.Ordinal);

        var schedule = FaultSchedule.Generate(new FaultScheduleOptions
        {
            Seed = seed,
            WorkerCount = workers,
            OperationsPerWorker = operations,
            KillCount = kills,
            AllowedKinds = [FaultKind.KillAfterUpsert],
        });
        Assert.Contains(schedule.Faults.GroupBy(fault => fault.WorkerIndex), group => group.Count() > 1);

        await using var bundle = await ChaosStoreFactory.CreateAsync(options.Store);
        Assert.Equal(result.OperationsCompleted, await bundle.Vectors.CountAsync(options.Scope));
        Assert.Empty(await bundle.Fingerprints.ListExpiredClaimsAsync(options.Scope, DateTimeOffset.MaxValue, 16));
        foreach (var fault in schedule.Faults)
        {
            Assert.Null(await bundle.Revisions.GetAsync(options.Scope, WorkerDocuments.Id(fault.WorkerIndex, fault.OperationIndex)));
        }
    }

    [Theory]
    [InlineData(0)]
    [InlineData(4)]
    public async Task Scenario_rejects_a_kill_count_that_can_not_prove_the_claim(int kills)
    {
        var options = Options(seed: 7, workers: 2, operations: 2, kills: kills);
        var error = await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() => CrashAfterUpsertScenario.RunAsync(options));
        Assert.Contains("KillCount", error.Message, StringComparison.Ordinal);
        Assert.False(File.Exists(options.Store.ConnectionString));
        Assert.False(File.Exists(options.Store.VectorDbPath));
    }

    [Fact]
    public async Task Worker_run_fails_with_stderr_when_a_child_exits_unexpectedly()
    {
        var options = Options(seed: 7, workers: 2, operations: 2, kills: 1);
        var error = await Assert.ThrowsAsync<InvalidOperationException>(() => ChaosWorkerRun.RunAsync(new ChaosWorkerRunOptions
        {
            Store = options.Store with { VectorDbPath = _directory },
            Schedule = new FaultScheduleOptions
            {
                Seed = options.Seed,
                WorkerCount = options.WorkerCount,
                OperationsPerWorker = options.OperationsPerWorker,
                KillCount = options.KillCount,
                AllowedKinds = [FaultKind.KillAfterUpsert],
            },
            Timeout = TimeSpan.FromSeconds(15),
        }));
        Assert.Contains("Worker failed", error.Message, StringComparison.Ordinal);
    }

    public void Dispose()
    {
        if (Directory.Exists(_directory))
        {
            Directory.Delete(_directory, recursive: true);
        }
    }

    private CrashAfterUpsertOptions Options(int seed, int workers, int operations, int kills) => new()
    {
        Store = new ChaosStoreConfig
        {
            Backend = ChaosStoreBackend.Sqlite,
            ConnectionString = Path.Combine(_directory, "store.db"),
            VectorDbPath = Path.Combine(_directory, "vectors.db"),
            ClaimLeaseDuration = TimeSpan.FromSeconds(1),
        },
        Seed = seed,
        WorkerCount = workers,
        OperationsPerWorker = operations,
        KillCount = kills,
        WorkerTimeout = TimeSpan.FromSeconds(15),
    };

    private static int SeedWithTwoKillsOnOneWorker(int workers, int operations, int kills)
    {
        var schedule = new FaultScheduleOptions
        {
            WorkerCount = workers,
            OperationsPerWorker = operations,
            KillCount = kills,
            AllowedKinds = [FaultKind.KillAfterUpsert],
        };
        for (var seed = 0; seed < 1000; seed++)
        {
            var generated = FaultSchedule.Generate(schedule with { Seed = seed });
            if (generated.Faults.GroupBy(fault => fault.WorkerIndex).Any(group => group.Count() > 1))
            {
                return seed;
            }
        }

        throw new InvalidOperationException("No seed placed more than one kill on the same worker.");
    }
}
