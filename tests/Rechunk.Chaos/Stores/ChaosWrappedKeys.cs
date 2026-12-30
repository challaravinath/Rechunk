using System.Text.Json;
using Rechunk.Storage.SqlServer;
using Rechunk.Storage.Sqlite;
using StackExchange.Redis;

namespace Rechunk.Chaos;

/// <summary>Opens a durable wrapped-key store for one chaos backend and builds the local provider.</summary>
internal static class ChaosWrappedKeys
{
    public static LocalWrappedKeyProvider? Open(
        ChaosStoreConfig config,
        string sqliteConnectionString,
        IConnectionMultiplexer? redis,
        string? redisPrefix)
    {
        if (config.WrappingKey is null)
        {
            return null;
        }

        IWrappedKeyStore store = config.Backend switch
        {
            ChaosStoreBackend.Sqlite => new SqliteWrappedKeyStore(sqliteConnectionString),
            ChaosStoreBackend.SqlServer => new SqlServerWrappedKeyStore(config.ConnectionString),
            ChaosStoreBackend.Redis => new RedisChaosWrappedKeyStore(
                redis ?? throw new ArgumentNullException(nameof(redis)),
                redisPrefix ?? throw new ArgumentNullException(nameof(redisPrefix))),
            _ => throw new ArgumentOutOfRangeException(nameof(config), config.Backend, "Backend must be Sqlite, Redis, or SqlServer."),
        };
        return new LocalWrappedKeyProvider(config.WrappingKey, store);
    }
}

/// <summary>
/// Wrapped scope keys in Redis. The Redis storage package has no wrapped-key store, so chaos runs keep
/// the same records here under the run prefix. The wrapping key is not stored.
/// </summary>
internal sealed class RedisChaosWrappedKeyStore : IWrappedKeyStore
{
    private readonly IConnectionMultiplexer _redis;
    private readonly string _prefix;

    public RedisChaosWrappedKeyStore(IConnectionMultiplexer redis, string prefix)
    {
        _redis = redis ?? throw new ArgumentNullException(nameof(redis));
        ArgumentException.ThrowIfNullOrWhiteSpace(prefix);
        _prefix = prefix;
    }

    public async ValueTask<WrappedKeyRecord?> ReadAsync(string scope, CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        var value = await Db().StringGetAsync(CurrentKey(scope)).ConfigureAwait(false);
        return value.HasValue ? Decode(value!) : null;
    }

    public async ValueTask<bool> TryAddAsync(WrappedKeyRecord record, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(record);
        ct.ThrowIfCancellationRequested();
        var payload = Encode(record);
        var added = await Db().StringSetAsync(CurrentKey(record.Scope), payload, when: When.NotExists).ConfigureAwait(false);
        if (added)
        {
            await Db().StringSetAsync(HistoryKey(record.Scope, record.Version), payload).ConfigureAwait(false);
        }

        return added;
    }

    public async ValueTask<WrappedKeyRecord?> ReadVersionAsync(string scope, int version, CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        var current = await ReadAsync(scope, ct).ConfigureAwait(false);
        if (current is not null && current.Version == version)
        {
            return current;
        }

        var value = await Db().StringGetAsync(HistoryKey(scope, version)).ConfigureAwait(false);
        return value.HasValue ? Decode(value!) : null;
    }

    public async ValueTask<bool> TryRotateAsync(WrappedKeyRecord next, int expectedVersion, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(next);
        ct.ThrowIfCancellationRequested();
        if (next.Version != expectedVersion + 1)
        {
            throw new ArgumentException("The next key has to be the following version.", nameof(next));
        }

        var db = Db();
        var currentKey = CurrentKey(next.Scope);
        var current = await ReadAsync(next.Scope, ct).ConfigureAwait(false);
        if (current is null || current.Version != expectedVersion)
        {
            return false;
        }

        var tran = db.CreateTransaction();
        tran.AddCondition(Condition.StringEqual(currentKey, Encode(current)));
        _ = tran.StringSetAsync(HistoryKey(next.Scope, current.Version), Encode(current));
        _ = tran.StringSetAsync(currentKey, Encode(next));
        _ = tran.StringSetAsync(HistoryKey(next.Scope, next.Version), Encode(next));
        return await tran.ExecuteAsync().ConfigureAwait(false);
    }

    private IDatabase Db() => _redis.GetDatabase();

    private RedisKey CurrentKey(string scope) => _prefix + ":chaos-wk:" + scope;

    private RedisKey HistoryKey(string scope, int version) => _prefix + ":chaos-wk:" + scope + ":v:" + version;

    private static string Encode(WrappedKeyRecord record) =>
        JsonSerializer.Serialize(new StoredWrappedKey(
            record.Scope,
            record.Version,
            Convert.ToBase64String(record.Nonce),
            Convert.ToBase64String(record.Tag),
            Convert.ToBase64String(record.Ciphertext),
            record.ProtectorId,
            record.ProtectorVersion,
            record.WrapAlgorithm));

    private static WrappedKeyRecord Decode(string json)
    {
        var stored = JsonSerializer.Deserialize<StoredWrappedKey>(json)
            ?? throw new InvalidOperationException("The wrapped key record in Redis is empty.");
        return new WrappedKeyRecord(
            stored.Scope,
            stored.Version,
            Convert.FromBase64String(stored.Nonce),
            Convert.FromBase64String(stored.Tag),
            Convert.FromBase64String(stored.Ciphertext))
        {
            ProtectorId = stored.ProtectorId,
            ProtectorVersion = stored.ProtectorVersion,
            WrapAlgorithm = stored.WrapAlgorithm,
        };
    }

    private sealed record StoredWrappedKey(
        string Scope,
        int Version,
        string Nonce,
        string Tag,
        string Ciphertext,
        string? ProtectorId,
        string? ProtectorVersion,
        string? WrapAlgorithm);
}
