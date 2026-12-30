using StackExchange.Redis;
using Xunit;

namespace Rechunk.Chaos.Tests;

public sealed class ChaosErasureStoreTests : IDisposable
{
    private static readonly byte[] WrappingKey = Enumerable.Repeat((byte)7, 32).ToArray();
    private readonly string _directory = Path.Combine(Path.GetTempPath(), "rechunk-chaos-erasure-store-" + Guid.NewGuid().ToString("N"));

    public ChaosErasureStoreTests() => Directory.CreateDirectory(_directory);

    [Fact]
    public void Validate_rejects_a_wrapping_key_that_is_not_32_bytes()
    {
        var config = SqliteConfig() with { WrappingKey = new byte[16] };
        var error = Assert.Throws<ArgumentException>(config.Validate);
        Assert.Equal("WrappingKey", error.ParamName);
    }

    [Fact]
    public async Task Sqlite_keys_subjects_and_plans_survive_a_reopen()
    {
        await AssertDurableErasureStoresAsync(SqliteConfig());
    }

    [SkippableFact]
    public async Task Redis_keys_subjects_and_plans_survive_a_reopen()
    {
        var redis = Environment.GetEnvironmentVariable("RECHUNK_REDIS");
        Skip.If(string.IsNullOrWhiteSpace(redis), "Set RECHUNK_REDIS to run the Redis chaos store tests.");
        var prefix = "rechunk-chaos-erasure-" + Guid.NewGuid().ToString("N");
        try
        {
            await AssertDurableErasureStoresAsync(new ChaosStoreConfig
            {
                Backend = ChaosStoreBackend.Redis,
                ConnectionString = redis!,
                VectorDbPath = Path.Combine(_directory, "redis-vectors.db"),
                KeyPrefix = prefix,
                WrappingKey = WrappingKey.ToArray(),
            });
        }
        finally
        {
            ClearRedis(redis!, prefix);
        }
    }

    [SkippableFact]
    public async Task SqlServer_keys_subjects_and_plans_survive_a_reopen()
    {
        var sql = Environment.GetEnvironmentVariable("RECHUNK_SQLSERVER");
        Skip.If(string.IsNullOrWhiteSpace(sql), "Set RECHUNK_SQLSERVER to run the SQL Server chaos store tests.");
        await AssertDurableErasureStoresAsync(new ChaosStoreConfig
        {
            Backend = ChaosStoreBackend.SqlServer,
            ConnectionString = sql!,
            VectorDbPath = Path.Combine(_directory, "sql-vectors.db"),
            WrappingKey = WrappingKey.ToArray(),
        });
    }

    public void Dispose()
    {
        if (Directory.Exists(_directory))
        {
            Directory.Delete(_directory, recursive: true);
        }
    }

    private async Task AssertDurableErasureStoresAsync(ChaosStoreConfig config)
    {
        const string scope = "chaos";
        var chunk = new ChunkId("chunk-erasure-1");
        SubjectKey keyed;
        string planId;
        int version;

        await using (var bundle = await ChaosStoreFactory.CreateAsync(config))
        {
            Assert.NotNull(bundle.Keys);
            var key = await bundle.EnsureScopeKeyAsync(scope);
            version = key.Version;
            keyed = SubjectIds.TryKey(SubjectKinds.Customer, "chaos-subject-a", key)!.Value;
            await bundle.Subjects.LinkAsync(scope, chunk, new[] { keyed });
            Assert.Equal(1, await bundle.Subjects.CountAsync(scope, keyed));

            var now = DateTimeOffset.UtcNow;
            var stored = await bundle.Plans.CreateAsync(new ErasurePlan
            {
                Id = "plan-erasure-1",
                Scope = scope,
                Kind = ErasureTargetKind.Subject,
                Selector = "subject:" + keyed.Id,
                SubjectKind = SubjectKinds.Customer,
                SubjectId = keyed.Id,
                Reason = "ticket 1",
                RequestedBy = "chaos",
                Status = ErasurePlanStatus.Planned,
                CreatedAt = now,
                UpdatedAt = now,
                BatchSize = 1,
                Chunks = new[] { new ErasurePlanChunk(chunk.Value, ErasureChunkRole.Target, false, "doc-1", "chaos") },
                DocumentsToClear = new[] { new ErasurePlanDocument("doc-1", false) },
            });
            planId = stored.Id;
            Assert.True(await bundle.Plans.IsSubjectFrozenAsync(scope, keyed.Id));
            Assert.True(await bundle.Plans.IsChunkFrozenAsync(scope, chunk.Value));
        }

        await using (var again = await ChaosStoreFactory.CreateAsync(config))
        {
            var key = await again.Keys!.GetRequiredAsync(scope);
            Assert.Equal(version, key.Version);
            Assert.Equal(1, await again.Subjects.CountAsync(scope, keyed));
            var plan = await again.Plans.GetAsync(scope, planId);
            Assert.NotNull(plan);
            Assert.Equal(ErasurePlanStatus.Planned, plan!.Status);
            Assert.True(await again.Plans.IsSubjectFrozenAsync(scope, keyed.Id));
            var same = await again.EnsureScopeKeyAsync(scope);
            Assert.Equal(version, same.Version);
        }
    }

    private ChaosStoreConfig SqliteConfig() => new()
    {
        Backend = ChaosStoreBackend.Sqlite,
        ConnectionString = Path.Combine(_directory, "store.db"),
        VectorDbPath = Path.Combine(_directory, "vectors.db"),
        WrappingKey = WrappingKey.ToArray(),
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
