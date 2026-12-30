using Microsoft.Data.Sqlite;
using StackExchange.Redis;

namespace Rechunk.Chaos;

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
        IDeadLetterStore deadLetters,
        ISubjectIndex subjects,
        IErasurePlanStore plans,
        LocalWrappedKeyProvider? keys,
        string? keyPrefix,
        IConnectionMultiplexer? redis,
        bool clearSqlitePools)
    {
        Config = config;
        Fingerprints = fingerprints;
        Revisions = revisions;
        Vectors = vectors;
        Audit = audit;
        DeadLetters = deadLetters;
        Subjects = subjects;
        Plans = plans;
        Keys = keys;
        KeyPrefix = keyPrefix;
        _redis = redis;
        _clearSqlitePools = clearSqlitePools;
    }

    public ChaosStoreConfig Config { get; }

    public IFingerprintStore Fingerprints { get; }

    public IRevisionStore Revisions { get; }

    public SqliteChaosVectorSink Vectors { get; }

    public IAuditLog Audit { get; }

    public IDeadLetterStore DeadLetters { get; }

    public ISubjectIndex Subjects { get; }

    public IErasurePlanStore Plans { get; }

    /// <summary>Scope keys for this run, or null when the config has no wrapping key.</summary>
    public LocalWrappedKeyProvider? Keys { get; }

    /// <summary>Redis prefix in use, or null for SQLite and SQL Server.</summary>
    public string? KeyPrefix { get; }

    public TimeSpan ClaimLeaseDuration => Config.ClaimLeaseDuration;

    /// <summary>Creates the scope key when this bundle has a key provider. A second call returns the same key.</summary>
    public async Task<ScopeKey> EnsureScopeKeyAsync(string scope, CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(scope);
        if (Keys is null)
        {
            throw new InvalidOperationException("This chaos bundle has no wrapping key, so it can not create a scope key.");
        }

        return await Keys.CreateAsync(scope, ct).ConfigureAwait(false);
    }

    public void Dispose()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0)
        {
            return;
        }

        Keys?.Dispose();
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

        Keys?.Dispose();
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
