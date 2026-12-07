using Rechunk.Storage.Redis;
using Rechunk.Storage.Sqlite;
using Rechunk.Storage.SqlServer;

namespace Rechunk.Core.Tests.Store;

public sealed class InMemoryBatchWriteTests : BatchWriteContract
{
    protected override IFingerprintStore Create(RechunkOptions options, TimeProvider time) =>
        new InMemoryFingerprintStore(options, time);
}

public sealed class SqliteBatchWriteTests : BatchWriteContract
{
    private readonly List<TempSqlite> _files = new();

    protected override IFingerprintStore Create(RechunkOptions options, TimeProvider time)
    {
        var file = new TempSqlite();
        _files.Add(file);
        return new BackedFingerprintStore(new SqliteFingerprintBackend(file.ConnectionString), options, time);
    }

    public override void Dispose()
    {
        foreach (var file in _files)
        {
            file.Dispose();
        }
    }
}

public sealed class RedisBatchWriteTests : BatchWriteContract
{
    private readonly List<RedisTestEnvironment> _envs = new();

    protected override IFingerprintStore Create(RechunkOptions options, TimeProvider time)
    {
        var env = new RedisTestEnvironment();
        _envs.Add(env);
        return new BackedFingerprintStore(
            new RedisFingerprintBackend(env.Redis, new RedisStorageOptions { KeyPrefix = env.Prefix }), options, time);
    }

    public override void Dispose()
    {
        foreach (var env in _envs)
        {
            env.Dispose();
        }
    }
}

public sealed class SqlServerBatchWriteTests : BatchWriteContract
{
    private readonly List<SqlServerTestEnvironment> _envs = new();

    protected override IFingerprintStore Create(RechunkOptions options, TimeProvider time)
    {
        var env = new SqlServerTestEnvironment();
        _envs.Add(env);
        return new BackedFingerprintStore(new SqlServerFingerprintBackend(env.Options), options, time);
    }

    public override void Dispose()
    {
        foreach (var env in _envs)
        {
            env.Dispose();
        }
    }
}
