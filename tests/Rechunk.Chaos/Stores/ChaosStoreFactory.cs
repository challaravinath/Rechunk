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

    /// <summary>Environment variable that holds the wrapping key as hex, when a run uses keyed ids.</summary>
    public const string DefaultWrappingKeyEnvironmentVariable = "RECHUNK_CHAOS_WRAPPING_KEY";

    public required ChaosStoreBackend Backend { get; init; }

    /// <summary>SQLite file path or connection string. Redis or SQL Server connection string.</summary>
    public required string ConnectionString { get; init; }

    /// <summary>File path of the shared SqliteChaosVectorSink database.</summary>
    public required string VectorDbPath { get; init; }

    /// <summary>Optional Redis key prefix so concurrent runs do not share keys.</summary>
    public string? KeyPrefix { get; init; }

    public TimeSpan ClaimLeaseDuration { get; init; } = DefaultClaimLeaseDuration;

    /// <summary>32-byte wrapping key. When set, the bundle opens a durable key provider.</summary>
    public byte[]? WrappingKey { get; init; }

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

        if (WrappingKey is not null && WrappingKey.Length != ScopeKey.MaterialLength)
        {
            throw new ArgumentException("WrappingKey has to be 32 bytes.", nameof(WrappingKey));
        }
    }
}

/// <summary>Opens fingerprint, revision, audit, vector, subject, plan, and optional key stores for one chaos backend.</summary>
public static class ChaosStoreFactory
{
    public static async Task<ChaosStoreBundle> CreateAsync(ChaosStoreConfig config, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(config);
        config.Validate();
        ct.ThrowIfCancellationRequested();

        SqliteChaosVectorSink? vectors = null;
        IConnectionMultiplexer? redis = null;
        LocalWrappedKeyProvider? keys = null;
        try
        {
            vectors = new SqliteChaosVectorSink(config.VectorDbPath);
            ct.ThrowIfCancellationRequested();
            return config.Backend switch
            {
                ChaosStoreBackend.Sqlite => await OpenSqliteAsync(config, vectors, opened => keys = opened, ct).ConfigureAwait(false),
                ChaosStoreBackend.Redis => await OpenRedisAsync(config, vectors, mux => redis = mux, opened => keys = opened, ct).ConfigureAwait(false),
                ChaosStoreBackend.SqlServer => await OpenSqlServerAsync(config, vectors, opened => keys = opened, ct).ConfigureAwait(false),
                _ => throw new ArgumentOutOfRangeException(nameof(config), config.Backend, "Backend must be Sqlite, Redis, or SqlServer."),
            };
        }
        catch
        {
            keys?.Dispose();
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
        ChaosStoreConfig config, SqliteChaosVectorSink vectors, Action<LocalWrappedKeyProvider?> capture, CancellationToken ct)
    {
        var connectionString = SqliteConnectionString(config.ConnectionString);
        var keys = ChaosWrappedKeys.Open(config, connectionString, redis: null, redisPrefix: null);
        capture(keys);
        var options = StoreOptions(config, keys);
        var fingerprints = new BackedFingerprintStore(new SqliteFingerprintBackend(connectionString), options);
        var revisions = new SqliteRevisionStore(connectionString);
        var audit = new SqliteAuditLog(connectionString);
        await WarmRevisionsAsync(revisions, ct).ConfigureAwait(false);
        return new ChaosStoreBundle(
            config,
            fingerprints,
            revisions,
            vectors,
            audit,
            new SqliteDeadLetterStore(connectionString),
            new SqliteSubjectIndex(connectionString),
            new SqliteErasurePlanStore(connectionString),
            keys,
            null,
            null,
            clearSqlitePools: true);
    }

    private static async Task<ChaosStoreBundle> OpenRedisAsync(
        ChaosStoreConfig config,
        SqliteChaosVectorSink vectors,
        Action<IConnectionMultiplexer> captureRedis,
        Action<LocalWrappedKeyProvider?> captureKeys,
        CancellationToken ct)
    {
        var parsed = ConfigurationOptions.Parse(config.ConnectionString);
        parsed.AbortOnConnectFail = true;
        var redis = await ConnectionMultiplexer.ConnectAsync(parsed).ConfigureAwait(false);
        captureRedis(redis);
        ct.ThrowIfCancellationRequested();
        if (!redis.IsConnected)
        {
            throw new InvalidOperationException("Redis did not connect.");
        }

        var prefix = config.KeyPrefix ?? "rechunk-chaos-" + Guid.NewGuid().ToString("N");
        var storage = new RedisStorageOptions { Configuration = config.ConnectionString, KeyPrefix = prefix };
        var keys = ChaosWrappedKeys.Open(config, sqliteConnectionString: string.Empty, redis, prefix);
        captureKeys(keys);
        var options = StoreOptions(config, keys);
        var fingerprints = new BackedFingerprintStore(new RedisFingerprintBackend(redis, storage), options);
        return new ChaosStoreBundle(
            config,
            fingerprints,
            new RedisRevisionStore(redis, storage),
            vectors,
            new RedisAuditLog(redis, storage),
            new RedisDeadLetterStore(redis, storage),
            new RedisSubjectIndex(redis, storage),
            new RedisErasurePlanStore(redis, storage),
            keys,
            prefix,
            redis,
            clearSqlitePools: false);
    }

    private static async Task<ChaosStoreBundle> OpenSqlServerAsync(
        ChaosStoreConfig config, SqliteChaosVectorSink vectors, Action<LocalWrappedKeyProvider?> capture, CancellationToken ct)
    {
        var storage = new SqlServerStorageOptions { ConnectionString = config.ConnectionString };
        var keys = ChaosWrappedKeys.Open(config, sqliteConnectionString: string.Empty, redis: null, redisPrefix: null);
        capture(keys);
        var options = StoreOptions(config, keys);
        var fingerprints = new BackedFingerprintStore(new SqlServerFingerprintBackend(storage), options);
        var revisions = new SqlServerRevisionStore(storage);
        await WarmRevisionsAsync(revisions, ct).ConfigureAwait(false);
        return new ChaosStoreBundle(
            config,
            fingerprints,
            revisions,
            vectors,
            new SqlServerAuditLog(storage),
            new SqlServerDeadLetterStore(storage),
            new SqlServerSubjectIndex(storage),
            new SqlServerErasurePlanStore(storage),
            keys,
            null,
            null,
            clearSqlitePools: false);
    }

    private static RechunkOptions StoreOptions(ChaosStoreConfig config, LocalWrappedKeyProvider? keys)
    {
        var options = new RechunkOptions();
        options.Store.LeaseDuration = config.ClaimLeaseDuration;
        options.KeyProvider = keys;
        return options;
    }

    // The first revision read creates the tables, so a bad path or login fails here instead of in a worker.
    private static async Task WarmRevisionsAsync(IRevisionStore revisions, CancellationToken ct)
    {
        ct.ThrowIfCancellationRequested();
        await revisions.GetAsync("chaos", new DocumentId("init"), ct).ConfigureAwait(false);
    }

    internal static string SqliteConnectionString(string connectionString)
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
