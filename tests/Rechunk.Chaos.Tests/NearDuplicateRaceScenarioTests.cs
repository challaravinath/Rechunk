namespace Rechunk.Chaos.Tests;

public sealed class NearDuplicateRaceScenarioTests : IDisposable
{
    private readonly string _directory = Path.Combine(Path.GetTempPath(), "rechunk-chaos-race-" + Guid.NewGuid().ToString("N"));

    public NearDuplicateRaceScenarioTests() => Directory.CreateDirectory(_directory);

    [Fact]
    public async Task Sqlite_processes_keep_one_winner_per_near_duplicate_cluster()
    {
        const int workers = 3;
        const int clusters = 3;
        var options = Options(seed: 11, workers, clusters);

        var result = await NearDuplicateRaceScenario.RunAsync(options).WaitAsync(TimeSpan.FromSeconds(30));

        Assert.Equal(11, result.Seed);
        Assert.Equal(NearDuplicateWorkload.MinHashThreshold, result.MinHashThreshold);
        Assert.Equal(NearDuplicateWorkload.SimHashMaxHammingDistance, result.SimHashMaxHammingDistance);
        Assert.Equal(clusters, result.ClusterCount);
        Assert.Equal(workers, result.VariantCount);
        Assert.Equal(clusters, result.Winners.Count);
        Assert.Equal(clusters, result.Winners.Select(winner => winner.ChunkId).Distinct(StringComparer.Ordinal).Count());
        Assert.True(result.Retries >= 0);
        Assert.True(result.Invariants.Passed, result.Invariants.ToSummary());
        Assert.Equal(new[] { "bijection" }, result.Invariants.ChecksRun);
        Assert.True(result.Duration > TimeSpan.Zero);

        await using var bundle = await ChaosStoreFactory.CreateAsync(options.Store);
        Assert.Equal(clusters, await bundle.Vectors.CountAsync(options.Scope));
        foreach (var winner in result.Winners)
        {
            for (var variant = 0; variant < workers; variant++)
            {
                var manifest = await bundle.Revisions.GetAsync(options.Scope, NearDuplicateWorkload.Id(winner.Cluster, variant));
                Assert.NotNull(manifest);
                Assert.Equal(winner.ChunkId, Assert.Single(manifest.Entries).Target.Value);
            }
        }
    }

    [Theory]
    [InlineData(1, 2)]
    [InlineData(2, 1)]
    public async Task Scenario_rejects_inputs_that_can_not_prove_the_claim(int workers, int clusters)
    {
        var options = Options(seed: 11, workers, clusters);
        var error = await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() => NearDuplicateRaceScenario.RunAsync(options));
        Assert.Contains(workers < 2 ? "WorkerCount" : "ClusterCount", error.Message, StringComparison.Ordinal);
        Assert.False(File.Exists(options.Store.ConnectionString));
        Assert.False(File.Exists(options.Store.VectorDbPath));
    }

    [Fact]
    public async Task Scenario_rejects_a_threshold_the_store_is_not_opened_with()
    {
        var options = Options(seed: 11, workers: 2, clusters: 2) with { MinHashThreshold = 0.5 };
        var error = await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() => NearDuplicateRaceScenario.RunAsync(options));
        Assert.Contains("MinHash threshold", error.Message, StringComparison.Ordinal);
        Assert.False(File.Exists(options.Store.ConnectionString));
    }

    public void Dispose()
    {
        if (Directory.Exists(_directory))
        {
            Directory.Delete(_directory, recursive: true);
        }
    }

    private NearDuplicateRaceOptions Options(int seed, int workers, int clusters) => new()
    {
        Store = new ChaosStoreConfig
        {
            Backend = ChaosStoreBackend.Sqlite,
            ConnectionString = Path.Combine(_directory, "store.db"),
            VectorDbPath = Path.Combine(_directory, "vectors.db"),
            ClaimLeaseDuration = TimeSpan.FromSeconds(5),
        },
        Seed = seed,
        WorkerCount = workers,
        ClusterCount = clusters,
        WorkerTimeout = TimeSpan.FromSeconds(20),
    };
}
