using StackExchange.Redis;
using Xunit;

namespace Rechunk.Chaos.Tests;

public sealed class ErasureRaceScenarioTests : IDisposable
{
    private static readonly byte[] WrappingKey = Enumerable.Repeat((byte)4, 32).ToArray();
    private readonly string _directory = Path.Combine(Path.GetTempPath(), "rechunk-chaos-erase-race-" + Guid.NewGuid().ToString("N"));

    public ErasureRaceScenarioTests() => Directory.CreateDirectory(_directory);

    [Fact]
    public async Task Sqlite_erase_kills_resume_and_keep_the_other_subject()
    {
        var result = await ErasureRaceScenario.RunAsync(Options(SqliteStore())).WaitAsync(TimeSpan.FromSeconds(45));
        AssertPassed(result);
    }

    [SkippableFact]
    public async Task Redis_erase_kills_resume_and_keep_the_other_subject()
    {
        var redis = Environment.GetEnvironmentVariable("RECHUNK_REDIS");
        Skip.If(string.IsNullOrWhiteSpace(redis), "Set RECHUNK_REDIS to run the Redis erasure race.");
        var prefix = "rechunk-chaos-race-" + Guid.NewGuid().ToString("N");
        try
        {
            var result = await ErasureRaceScenario.RunAsync(Options(new ChaosStoreConfig
            {
                Backend = ChaosStoreBackend.Redis,
                ConnectionString = redis!,
                VectorDbPath = Path.Combine(_directory, "redis-vectors.db"),
                KeyPrefix = prefix,
                WrappingKey = WrappingKey.ToArray(),
                ClaimLeaseDuration = TimeSpan.FromSeconds(2),
            })).WaitAsync(TimeSpan.FromSeconds(45));
            AssertPassed(result);
        }
        finally
        {
            ClearRedis(redis!, prefix);
        }
    }

    [SkippableFact]
    public async Task SqlServer_erase_kills_resume_and_keep_the_other_subject()
    {
        var sql = Environment.GetEnvironmentVariable("RECHUNK_SQLSERVER");
        Skip.If(string.IsNullOrWhiteSpace(sql), "Set RECHUNK_SQLSERVER to run the SQL Server erasure race.");
        var result = await ErasureRaceScenario.RunAsync(Options(new ChaosStoreConfig
        {
            Backend = ChaosStoreBackend.SqlServer,
            ConnectionString = sql!,
            VectorDbPath = Path.Combine(_directory, "sql-vectors.db"),
            WrappingKey = WrappingKey.ToArray(),
            ClaimLeaseDuration = TimeSpan.FromSeconds(2),
        })).WaitAsync(TimeSpan.FromSeconds(60));
        AssertPassed(result);
    }

    [Fact]
    public async Task Scenario_rejects_a_missing_wrapping_key_before_opening_stores()
    {
        var store = SqliteStore() with { WrappingKey = null };
        var error = await Assert.ThrowsAsync<ArgumentException>(() => ErasureRaceScenario.RunAsync(Options(store)));
        Assert.Contains("wrapping key", error.Message, StringComparison.Ordinal);
        Assert.False(File.Exists(store.ConnectionString));
        Assert.False(File.Exists(store.VectorDbPath));
    }

    public void Dispose()
    {
        if (Directory.Exists(_directory))
        {
            Directory.Delete(_directory, recursive: true);
        }
    }

    private static void AssertPassed(ErasureRaceResult result)
    {
        Assert.Equal(2, result.KillsFired);
        Assert.True(result.FrozenIngestBlocked);
        Assert.True(result.FirstReceipt.Available);
        Assert.True(result.FirstReceipt.ChunksRemoved >= 2);
        Assert.Equal(1, result.FirstReceipt.KeyVersion);
        Assert.Equal(0, result.RepeatReceipt.ChunksRemoved);
        Assert.NotEqual(result.FirstReceipt.Id, result.RepeatReceipt.Id);
        Assert.True(result.Invariants.Passed, result.Invariants.ToSummary());
        Assert.Equal(
            new[] { "bijection", "erasure-remnant", "receipt-verification", "audit-pii-scan" },
            result.Invariants.ChecksRun);
        Assert.True(result.Duration > TimeSpan.Zero);
    }

    private ErasureRaceOptions Options(ChaosStoreConfig store) => new()
    {
        Store = store,
        Seed = 11,
        WorkerTimeout = TimeSpan.FromSeconds(20),
    };

    private ChaosStoreConfig SqliteStore() => new()
    {
        Backend = ChaosStoreBackend.Sqlite,
        ConnectionString = Path.Combine(_directory, "store.db"),
        VectorDbPath = Path.Combine(_directory, "vectors.db"),
        WrappingKey = WrappingKey.ToArray(),
        ClaimLeaseDuration = TimeSpan.FromSeconds(2),
    };

    private static void ClearRedis(string configuration, string prefix)
    {
        using var redis = ConnectionMultiplexer.Connect(configuration + ",allowAdmin=true");
        foreach (var endpoint in redis.GetEndPoints())
        {
            var server = redis.GetServer(endpoint);
            if (server.IsReplica)
            {
                continue;
            }

            var keys = server.Keys(pattern: prefix + ":*").ToArray();
            if (keys.Length > 0)
            {
                redis.GetDatabase().KeyDelete(keys);
            }
        }
    }
}
