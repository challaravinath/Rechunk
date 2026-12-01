using System.Diagnostics;
using System.Globalization;
using System.Security.Cryptography;
using System.Text;
using Microsoft.Data.Sqlite;
using Rechunk.Storage.Redis;
using Rechunk.Storage.SqlServer;
using Rechunk.Storage.Sqlite;
using StackExchange.Redis;

namespace Rechunk.RealData;

public sealed class CountingEmbedder : IChunkEmbedder
{
    private static readonly float[] Zero = [0f];

    public int Calls;

    public int Chunks;

    /// <summary>Set this to keep every text the embedder was given. Leave it null when the texts are not needed.</summary>
    public List<string>? Texts { get; set; }

    public string ModelId => "benchmark-counter";

    public ValueTask<IReadOnlyList<ReadOnlyMemory<float>>> EmbedAsync(IReadOnlyList<string> texts, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(texts);
        Calls++;
        Chunks += texts.Count;
        if (Texts is not null)
        {
            Texts.AddRange(texts);
        }
        var vectors = new ReadOnlyMemory<float>[texts.Count];
        for (var i = 0; i < texts.Count; i++)
        {
            vectors[i] = Zero;
        }

        return ValueTask.FromResult<IReadOnlyList<ReadOnlyMemory<float>>>(vectors);
    }
}

/// <summary>Records the chunk ids a revision asks the vector store to delete.</summary>
public sealed class RecordingSink : IVectorSink
{
    private readonly HashSet<string> _ids = new(StringComparer.Ordinal);

    public List<string> Deleted { get; } = new();

    public int Live => _ids.Count;

    public ValueTask UpsertAsync(IReadOnlyList<EmbeddedChunk> chunks, CancellationToken ct = default)
    {
        foreach (var chunk in chunks)
        {
            _ids.Add(chunk.Id.Value);
        }

        return ValueTask.CompletedTask;
    }

    public ValueTask DeleteAsync(string scope, IReadOnlyList<ChunkId> ids, CancellationToken ct = default)
    {
        foreach (var id in ids)
        {
            Deleted.Add(id.Value);
            _ids.Remove(id.Value);
        }

        return ValueTask.CompletedTask;
    }

    public async IAsyncEnumerable<ChunkId> ListIdsAsync(string scope, [System.Runtime.CompilerServices.EnumeratorCancellation] CancellationToken ct = default)
    {
        foreach (var id in _ids)
        {
            ct.ThrowIfCancellationRequested();
            yield return new ChunkId(id);
        }

        await Task.CompletedTask;
    }

    public void Forget(IReadOnlyList<string> ids)
    {
        foreach (var id in ids)
        {
            _ids.Remove(id);
        }
    }
}

public sealed class BenchStore : IAsyncDisposable
{
    private readonly string? _sqlitePath;
    private readonly IConnectionMultiplexer? _redis;
    private readonly string? _redisPrefix;
    private readonly LocalWrappedKeyProvider? _keys;

    private BenchStore(
        string name,
        RechunkOptions options,
        IFingerprintStore fingerprints,
        IRevisionStore revisions,
        IDeadLetterStore deadLetters,
        ISubjectIndex subjects,
        LocalWrappedKeyProvider? keys,
        string? sqlitePath,
        IConnectionMultiplexer? redis,
        string? redisPrefix)
    {
        Name = name;
        Options = options;
        Fingerprints = fingerprints;
        Revisions = revisions;
        DeadLetters = deadLetters;
        Subjects = subjects;
        _keys = keys;
        _sqlitePath = sqlitePath;
        _redis = redis;
        _redisPrefix = redisPrefix;
    }

    public string Name { get; }

    public RechunkOptions Options { get; }

    public IFingerprintStore Fingerprints { get; }

    public IRevisionStore Revisions { get; }

    public IDeadLetterStore DeadLetters { get; }

    public ISubjectIndex Subjects { get; }

    public static BenchStore OpenSqlite(string name, bool keyed)
    {
        var path = Path.Combine(Pins.CacheRoot, name + "-" + Guid.NewGuid().ToString("N") + ".db");
        Directory.CreateDirectory(Pins.CacheRoot);
        var connection = "Data Source=" + path;
        var options = DefaultOptions();
        LocalWrappedKeyProvider? keys = null;
        if (keyed)
        {
            keys = new LocalWrappedKeyProvider(Pins.WrappingKey, new SqliteWrappedKeyStore(connection));
            options.KeyProvider = keys;
        }

        return new BenchStore(
            name,
            options,
            new BackedFingerprintStore(new SqliteFingerprintBackend(connection), options),
            new SqliteRevisionStore(connection),
            new SqliteDeadLetterStore(connection),
            new SqliteSubjectIndex(connection),
            keys,
            path,
            null,
            null);
    }

    public static BenchStore? TryOpenRedis(string name)
    {
        var configuration = Environment.GetEnvironmentVariable("RECHUNK_REDIS");
        if (string.IsNullOrWhiteSpace(configuration))
        {
            configuration = "localhost:6379";
        }

        try
        {
            var parsed = ConfigurationOptions.Parse(configuration);
            parsed.ConnectTimeout = 2000;
            parsed.AbortOnConnectFail = true;
            parsed.AllowAdmin = true;
            var redis = ConnectionMultiplexer.Connect(parsed);
            if (!redis.IsConnected)
            {
                redis.Dispose();
                Console.WriteLine("redis: not connected, skipping");
                return null;
            }

            var prefix = "rechunk-bench-" + Guid.NewGuid().ToString("N");
            var storage = new RedisStorageOptions { Configuration = configuration, KeyPrefix = prefix };
            var options = DefaultOptions();
            return new BenchStore(
                name,
                options,
                new BackedFingerprintStore(new RedisFingerprintBackend(redis, storage), options),
                new RedisRevisionStore(redis, storage),
                new RedisDeadLetterStore(redis, storage),
                new RedisSubjectIndex(redis, storage),
                null,
                null,
                redis,
                prefix);
        }
        catch (Exception ex)
        {
            Console.WriteLine("redis: not available (" + ex.GetType().Name + "), skipping");
            return null;
        }
    }

    public static BenchStore? TryOpenSqlServer(string name)
    {
        var configuration = Environment.GetEnvironmentVariable("RECHUNK_SQLSERVER");
        if (string.IsNullOrWhiteSpace(configuration))
        {
            configuration = "Server=127.0.0.1,1433;User ID=sa;Password=Rechunk_test_123;TrustServerCertificate=True;Encrypt=True;Connect Timeout=5";
        }

        try
        {
            var storage = new SqlServerStorageOptions { ConnectionString = configuration };
            var options = DefaultOptions();
            var store = new BenchStore(
                name,
                options,
                new BackedFingerprintStore(new SqlServerFingerprintBackend(storage), options),
                new SqlServerRevisionStore(storage),
                new InMemoryDeadLetterStore(),
                new InMemorySubjectIndex(),
                null,
                null,
                null,
                null);
            return store;
        }
        catch (Exception ex)
        {
            Console.WriteLine("sql server: not available (" + ex.GetType().Name + "), skipping");
            return null;
        }
    }

    public RechunkPipeline Pipeline(Action<RechunkOptions>? configure = null)
    {
        configure?.Invoke(Options);
        Options.Validate();
        return new RechunkPipeline(
            Options,
            new ChunkFingerprinter(Options),
            Fingerprints.Exact,
            simHashIndex: Fingerprints.SimHash,
            minHashIndex: Fingerprints.MinHash,
            store: Fingerprints,
            keys: Options.KeyProvider,
            subjects: Subjects,
            revisions: Revisions);
    }

    public RevisionTracker Tracker(RechunkPipeline pipeline) => new(pipeline, Revisions, DeadLetters);

    public async ValueTask EnsureKeyAsync(string scope)
    {
        if (_keys is null)
        {
            return;
        }

        await _keys.CreateAsync(scope);
    }

    public async ValueTask DisposeAsync()
    {
        _keys?.Dispose();
        if (_redis is not null && _redisPrefix is not null)
        {
            try
            {
                foreach (var endpoint in _redis.GetEndPoints())
                {
                    var server = _redis.GetServer(endpoint);
                    if (server.IsReplica)
                    {
                        continue;
                    }

                    var keys = server.Keys(pattern: _redisPrefix + ":*").ToArray();
                    if (keys.Length > 0)
                    {
                        _redis.GetDatabase().KeyDelete(keys);
                    }
                }
            }
            catch (Exception ex)
            {
                Console.WriteLine("redis cleanup: " + ex.GetType().Name);
            }

            _redis.Dispose();
        }

        if (_sqlitePath is not null)
        {
            SqliteConnection.ClearAllPools();
            foreach (var suffix in new[] { string.Empty, "-wal", "-shm" })
            {
                try
                {
                    File.Delete(_sqlitePath + suffix);
                }
                catch (IOException)
                {
                    // a temp file left behind is not part of the result
                }
            }
        }

        await Task.CompletedTask;
    }

    public static async Task CommitClaimsAsync(IFingerprintStore store, DedupReport report)
    {
        var claims = report.Claims.ToList();
        foreach (var claim in claims)
        {
            if (claim.AliasOf is null)
            {
                await store.CommitAsync(claim.ToCommit());
            }
        }

        foreach (var claim in claims)
        {
            if (claim.AliasOf is not null)
            {
                await store.CommitAsync(claim.ToCommit());
            }
        }
    }

    public static async Task<RunStats> DedupStoreAsync(BenchStore store, IReadOnlyList<CorpusChunk> chunks)
    {
        var pipeline = store.Pipeline();
        var holder = "bench";
        int exact = 0, sim = 0, min = 0, unique = 0, blocked = 0, inFlight = 0;
        var watch = Stopwatch.StartNew();
        for (var start = 0; start < chunks.Count; start += 400)
        {
            var count = Math.Min(400, chunks.Count - start);
            var batch = new List<ChunkInput>(count);
            for (var i = 0; i < count; i++)
            {
                batch.Add(new ChunkInput(start + i, chunks[start + i].Text));
            }

            var report = await pipeline.DeduplicateAsync("docs", batch, new DedupClaimOptions(holder));
            foreach (var decision in report.Decisions)
            {
                switch (decision.Outcome)
                {
                    case DedupOutcome.Unique:
                        unique++;
                        break;
                    case DedupOutcome.Blocked:
                        blocked++;
                        break;
                    case DedupOutcome.InFlight:
                        inFlight++;
                        break;
                    case DedupOutcome.Duplicate:
                        switch (decision.Stage)
                        {
                            case MatchStage.Exact:
                                exact++;
                                break;
                            case MatchStage.SimHash:
                                sim++;
                                break;
                            case MatchStage.MinHash:
                                min++;
                                break;
                        }

                        break;
                }
            }

            await CommitClaimsAsync(store.Fingerprints, report);
        }

        watch.Stop();
        if (blocked != 0 || inFlight != 0)
        {
            Console.WriteLine(store.Name + " blocked " + blocked.ToString(CultureInfo.InvariantCulture) + " in flight " + inFlight.ToString(CultureInfo.InvariantCulture));
        }

        return new RunStats(chunks.Count, exact, sim, min, unique, watch.ElapsedMilliseconds);
    }

    public static string IdSetHash(IEnumerable<string> ids)
    {
        var ordered = ids.OrderBy(id => id, StringComparer.Ordinal).ToArray();
        var text = string.Join('\n', ordered);
        return Convert.ToHexString(SHA256.HashData(Encoding.UTF8.GetBytes(text))).ToLowerInvariant();
    }

    public static Latency Summarize(List<double> milliseconds)
    {
        if (milliseconds.Count == 0)
        {
            return new Latency(0, 0, 0, 0, 0);
        }

        var ordered = milliseconds.OrderBy(v => v).ToList();
        var mid = ordered.Count / 2;
        var median = ordered.Count % 2 == 1 ? ordered[mid] : (ordered[mid - 1] + ordered[mid]) / 2.0;
        return new Latency(ordered.Count, milliseconds.Sum(), ordered[0], median, ordered[^1]);
    }

    public static string Ms(double value) => value.ToString("F2", CultureInfo.InvariantCulture);

    public static void PrintMachine()
    {
        Console.WriteLine("framework: " + System.Runtime.InteropServices.RuntimeInformation.FrameworkDescription);
        Console.WriteLine("os: " + System.Runtime.InteropServices.RuntimeInformation.OSDescription);
        Console.WriteLine("processors: " + Environment.ProcessorCount.ToString(CultureInfo.InvariantCulture));
    }

    private static RechunkOptions DefaultOptions()
    {
        var options = new RechunkOptions();
        options.SimHash.Enabled = true;
        options.MinHash.Enabled = true;
        return options;
    }
}

public readonly record struct Latency(int Count, double TotalMs, double MinMs, double MedianMs, double MaxMs);

public static class BuiltInTypes
{
    public static readonly PiiType[] All =
    [
        PiiType.Email,
        PiiType.Phone,
        PiiType.Ssn,
        PiiType.Card,
        PiiType.Iban,
        PiiType.ApiKey,
        PiiType.Aadhaar,
        PiiType.Pan,
    ];

    public static void Apply(RechunkOptions options, PiiPolicy policy)
    {
        options.Pii.Enabled = true;
        foreach (var type in All)
        {
            options.Pii.Set(type, policy);
        }
    }
}
