using Microsoft.Data.Sqlite;
using Rechunk.Storage.Redis;
using Rechunk.Storage.SqlServer;
using Rechunk.Storage.Sqlite;
using StackExchange.Redis;

namespace Rechunk.Chaos;

public enum ChaosStoreBackend
{
    Sqlite = 0,
    Redis = 1,
    SqlServer = 2,
}

/// <summary>Parses sqlite, redis, sqlserver, and sql-server, ignoring case.</summary>
public static class ChaosStoreBackends
{
    public static bool TryParse(string? value, out ChaosStoreBackend backend)
    {
        backend = default;
        if (string.IsNullOrWhiteSpace(value))
        {
            return false;
        }

        switch (value.Trim().ToLowerInvariant())
        {
            case "sqlite":
                backend = ChaosStoreBackend.Sqlite;
                return true;
            case "redis":
                backend = ChaosStoreBackend.Redis;
                return true;
            case "sqlserver":
            case "sql-server":
                backend = ChaosStoreBackend.SqlServer;
                return true;
            default:
                return false;
        }
    }

    public static ChaosStoreBackend Parse(string? value) =>
        TryParse(value, out var backend)
            ? backend
            : throw new ArgumentException("Backend must be sqlite, redis, sqlserver, or sql-server.", nameof(value));
}

public sealed record ChaosStoreConfig
{
    /// <summary>Short lease so a killed worker can be taken over during crash recovery.</summary>
    public static readonly TimeSpan DefaultClaimLeaseDuration = TimeSpan.FromSeconds(5);

    public required ChaosStoreBackend Backend { get; init; }

    /// <summary>SQLite file path or connection string. Redis or SQL Server connection string.</summary>
    public required string ConnectionString { get; init; }

    /// <summary>File path of the shared SqliteChaosVectorSink database.</summary>
    public required string VectorDbPath { get; init; }

    /// <summary>Optional Redis key prefix so concurrent runs do not share keys.</summary>
    public string? KeyPrefix { get; init; }

    public TimeSpan ClaimLeaseDuration { get; init; } = DefaultClaimLeaseDuration;

    public void Validate()
    {
        if (!Enum.IsDefined(Backend))
        {
            throw new ArgumentOutOfRangeException(nameof(Backend), Backend, "Backend must be Sqlite, Redis, or SqlServer.");
        }

        if (string.IsNullOrWhiteSpace(ConnectionString))
        {
            throw new ArgumentException("ConnectionString is required.", nameof(ConnectionString));
        }

        if (string.IsNullOrWhiteSpace(VectorDbPath))
        {
            throw new ArgumentException("VectorDbPath is required.", nameof(VectorDbPath));
        }

        if (VectorDbPath.Contains(":memory:", StringComparison.OrdinalIgnoreCase))
        {
            throw new ArgumentException("VectorDbPath must be a file path so another process can open the same vectors.", nameof(VectorDbPath));
        }

        if (KeyPrefix is not null && string.IsNullOrWhiteSpace(KeyPrefix))
        {
            throw new ArgumentException("KeyPrefix cannot be blank when it is set.", nameof(KeyPrefix));
        }

        if (ClaimLeaseDuration <= TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(ClaimLeaseDuration), ClaimLeaseDuration, "ClaimLeaseDuration must be positive.");
        }
    }
}

/// <summary>Stores for one chaos run. Dispose closes every connection the bundle owns.</summary>
public sealed class ChaosStoreBundle : IDisposable, IAsyncDisposable
{
    private readonly IConnectionMultiplexer? _redis;
    private readonly bool _clearSqlitePools;
    private int _disposed;

    internal ChaosStoreBundle(
        ChaosStoreConfig config,
        IFingerprintStore fingerprints,
        IRevisionStore revisions,
        SqliteChaosVectorSink vectors,
        IAuditLog audit,
        string? keyPrefix,
        IConnectionMultiplexer? redis,
        bool clearSqlitePools)
    {
        Config = config;
        Fingerprints = fingerprints;
        Revisions = revisions;
        Vectors = vectors;
        Audit = audit;
        KeyPrefix = keyPrefix;
        _redis = redis;
        _clearSqlitePools = clearSqlitePools;
    }

    public ChaosStoreConfig Config { get; }

    public IFingerprintStore Fingerprints { get; }

    public IRevisionStore Revisions { get; }

    public SqliteChaosVectorSink Vectors { get; }

    public IAuditLog Audit { get; }

    /// <summary>Redis prefix in use, or null for SQLite and SQL Server.</summary>
    public string? KeyPrefix { get; }

    public TimeSpan ClaimLeaseDuration => Config.ClaimLeaseDuration;

    public void Dispose()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0)
        {
            return;
        }

        Vectors.Dispose();
        _redis?.Dispose();
        ClearSqlitePools();
    }

    public async ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0)
        {
            return;
        }

        await Vectors.DisposeAsync().ConfigureAwait(false);
        if (_redis is not null)
        {
            await _redis.DisposeAsync().ConfigureAwait(false);
        }

        ClearSqlitePools();
    }

    private void ClearSqlitePools()
    {
        if (_clearSqlitePools)
        {
            SqliteConnection.ClearAllPools();
        }
    }
}

/// <summary>Opens fingerprint, revision, audit, and vector stores for one chaos backend.</summary>
public static class ChaosStoreFactory
{
    public static async Task<ChaosStoreBundle> CreateAsync(ChaosStoreConfig config, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(config);
        config.Validate();
        ct.ThrowIfCancellationRequested();

        SqliteChaosVectorSink? vectors = null;
        IConnectionMultiplexer? redis = null;
        try
        {
            vectors = new SqliteChaosVectorSink(config.VectorDbPath);
            ct.ThrowIfCancellationRequested();
            var options = new RechunkOptions();
            options.Store.LeaseDuration = config.ClaimLeaseDuration;
            return config.Backend switch
            {
                ChaosStoreBackend.Sqlite => await OpenSqliteAsync(config, vectors, options, ct).ConfigureAwait(false),
                ChaosStoreBackend.Redis => await OpenRedisAsync(config, vectors, options, mux => redis = mux, ct).ConfigureAwait(false),
                ChaosStoreBackend.SqlServer => await OpenSqlServerAsync(config, vectors, options, ct).ConfigureAwait(false),
                _ => throw new ArgumentOutOfRangeException(nameof(config), config.Backend, "Backend must be Sqlite, Redis, or SqlServer."),
            };
        }
        catch
        {
            if (vectors is not null)
            {
                await vectors.DisposeAsync().ConfigureAwait(false);
            }

            if (redis is not null)
            {
                await redis.DisposeAsync().ConfigureAwait(false);
            }

            if (config.Backend == ChaosStoreBackend.Sqlite)
            {
                SqliteConnection.ClearAllPools();
            }

            throw;
        }
    }

    private static async Task<ChaosStoreBundle> OpenSqliteAsync(
        ChaosStoreConfig config, SqliteChaosVectorSink vectors, RechunkOptions options, CancellationToken ct)
    {
        var connectionString = SqliteConnectionString(config.ConnectionString);
        var fingerprints = new BackedFingerprintStore(new SqliteFingerprintBackend(connectionString), options);
        var revisions = new SqliteRevisionStore(connectionString);
        var audit = new SqliteAuditLog(connectionString);
        await WarmRevisionsAsync(revisions, ct).ConfigureAwait(false);
        return new ChaosStoreBundle(config, fingerprints, revisions, vectors, audit, null, null, clearSqlitePools: true);
    }

    private static async Task<ChaosStoreBundle> OpenRedisAsync(
        ChaosStoreConfig config,
        SqliteChaosVectorSink vectors,
        RechunkOptions options,
        Action<IConnectionMultiplexer> capture,
        CancellationToken ct)
    {
        var parsed = ConfigurationOptions.Parse(config.ConnectionString);
        parsed.AbortOnConnectFail = true;
        var redis = await ConnectionMultiplexer.ConnectAsync(parsed).ConfigureAwait(false);
        capture(redis);
        ct.ThrowIfCancellationRequested();
        if (!redis.IsConnected)
        {
            throw new InvalidOperationException("Redis did not connect.");
        }

        var prefix = config.KeyPrefix ?? "rechunk-chaos-" + Guid.NewGuid().ToString("N");
        var storage = new RedisStorageOptions { Configuration = config.ConnectionString, KeyPrefix = prefix };
        var fingerprints = new BackedFingerprintStore(new RedisFingerprintBackend(redis, storage), options);
        return new ChaosStoreBundle(
            config, fingerprints, new RedisRevisionStore(redis, storage), vectors, new RedisAuditLog(redis, storage), prefix, redis, false);
    }

    private static async Task<ChaosStoreBundle> OpenSqlServerAsync(
        ChaosStoreConfig config, SqliteChaosVectorSink vectors, RechunkOptions options, CancellationToken ct)
    {
        var storage = new SqlServerStorageOptions { ConnectionString = config.ConnectionString };
        var fingerprints = new BackedFingerprintStore(new SqlServerFingerprintBackend(storage), options);
        var revisions = new SqlServerRevisionStore(storage);
        await WarmRevisionsAsync(revisions, ct).ConfigureAwait(false);
        return new ChaosStoreBundle(config, fingerprints, revisions, vectors, new SqlServerAuditLog(storage), null, null, false);
    }

    // The first revision read creates the tables, so a bad path or login fails here instead of in a worker.
    private static async Task WarmRevisionsAsync(IRevisionStore revisions, CancellationToken ct)
    {
        ct.ThrowIfCancellationRequested();
        await revisions.GetAsync("chaos", new DocumentId("init"), ct).ConfigureAwait(false);
    }

    private static string SqliteConnectionString(string connectionString)
    {
        var value = connectionString.Trim();
        if (value.Contains('=', StringComparison.Ordinal))
        {
            return value;
        }

        var path = Path.GetFullPath(value);
        var directory = Path.GetDirectoryName(path);
        if (!string.IsNullOrEmpty(directory))
        {
            Directory.CreateDirectory(directory);
        }

        return "Data Source=" + path;
    }
}
