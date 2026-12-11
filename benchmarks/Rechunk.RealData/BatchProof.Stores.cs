using System.Reflection;
using Microsoft.Data.SqlClient;
using Microsoft.Data.Sqlite;
using Rechunk.Storage.Redis;
using Rechunk.Storage.SqlServer;
using Rechunk.Storage.Sqlite;
using StackExchange.Redis;

namespace Rechunk.RealData;

public static partial class BatchProof
{
    private static EnvironmentReport DescribeMachine()
    {
        return new EnvironmentReport
        {
            Os = System.Runtime.InteropServices.RuntimeInformation.OSDescription,
            Framework = System.Runtime.InteropServices.RuntimeInformation.FrameworkDescription,
            ProcessorCount = Environment.ProcessorCount,
            Cpu = HostCpu(),
            Memory = HostMemory(),
            Runner = HostRunner(),
            SqliteClient = AssemblyVersion(typeof(SqliteConnection)),
            SqliteEngine = SqliteEngineVersion(),
            RedisClient = AssemblyVersion(typeof(ConnectionMultiplexer)),
            SqlClient = AssemblyVersion(typeof(SqlConnection)),
        };
    }

    private static string AssemblyVersion(Type type)
    {
        var assembly = type.Assembly;
        var info = assembly.GetCustomAttribute<AssemblyInformationalVersionAttribute>()?.InformationalVersion;
        if (!string.IsNullOrEmpty(info))
        {
            var plus = info.IndexOf('+', StringComparison.Ordinal);
            if (plus > 0)
            {
                info = info[..plus];
            }

            return assembly.GetName().Name + " " + info;
        }

        return assembly.GetName().Name + " " + assembly.GetName().Version;
    }

    private static string SqliteEngineVersion()
    {
        using var connection = new SqliteConnection("Data Source=:memory:");
        connection.Open();
        using var command = connection.CreateCommand();
        command.CommandText = "select sqlite_version();";
        return (string)command.ExecuteScalar()!;
    }

    private static IEnumerable<StoreKind> Stores(ProofRequest request)
    {
        yield return new StoreKind
        {
            Name = "InMemory",
            Configured = true,
            ClientVersion = "in process",
            ServerVersion = () => Task.FromResult("none"),
            Open = () => Task.FromResult(OpenMemory()),
        };
        yield return new StoreKind
        {
            Name = "SQLite",
            Configured = true,
            ClientVersion = AssemblyVersion(typeof(SqliteConnection)),
            ServerVersion = () => Task.FromResult(SqliteEngineVersion()),
            Open = () => Task.FromResult(OpenSqlite()),
        };

        if (request.Smoke)
        {
            yield break;
        }

        var redis = Environment.GetEnvironmentVariable("RECHUNK_REDIS");
        if (string.IsNullOrWhiteSpace(redis))
        {
            yield return StoreKind.Skip("Redis", "RECHUNK_REDIS is not set");
        }
        else
        {
            var configuration = redis;
            yield return new StoreKind
            {
                Name = "Redis",
                Configured = true,
                ClientVersion = AssemblyVersion(typeof(ConnectionMultiplexer)),
                ServerVersion = () => RedisVersionAsync(configuration),
                Open = () => OpenRedisAsync(configuration),
            };
        }

        var sql = Environment.GetEnvironmentVariable("RECHUNK_SQLSERVER");
        if (string.IsNullOrWhiteSpace(sql))
        {
            yield return StoreKind.Skip("SQL Server", "RECHUNK_SQLSERVER is not set");
        }
        else
        {
            var configuration = sql;
            yield return new StoreKind
            {
                Name = "SQL Server",
                Configured = true,
                ClientVersion = AssemblyVersion(typeof(SqlConnection)),
                ServerVersion = () => SqlVersionAsync(configuration),
                Open = () => OpenSqlAsync(configuration),
            };
        }
    }

    private static Session OpenMemory()
    {
        var clock = new ProofClock();
        var store = new InMemoryFingerprintStore(MakeOptions(), clock);
        return new Session("InMemory", MeterKind.Memory, store, clock);
    }

    private static Session OpenSqlite()
    {
        var clock = new ProofClock();
        var path = Path.Combine(Path.GetTempPath(), "rechunk-proof-" + Guid.NewGuid().ToString("N") + ".db");
        var store = new BackedFingerprintStore(
            new SqliteFingerprintBackend("Data Source=" + path + ";Default Timeout=60"),
            MakeOptions(),
            clock);
        return new Session("SQLite", MeterKind.Sqlite, store, clock, sqlitePath: path);
    }

    private static async Task<Session> OpenRedisAsync(string configuration)
    {
        var parsed = ConfigurationOptions.Parse(configuration);
        parsed.ConnectTimeout = 5000;
        parsed.AbortOnConnectFail = true;
        parsed.AllowAdmin = true;
        var redis = await ConnectionMultiplexer.ConnectAsync(parsed);
        if (!redis.IsConnected)
        {
            redis.Dispose();
            throw new InvalidOperationException("Redis did not connect.");
        }

        var clock = new ProofClock();
        var prefix = "rechunk-proof-" + Guid.NewGuid().ToString("N");
        var storage = new RedisStorageOptions { Configuration = configuration, KeyPrefix = prefix };
        var store = new BackedFingerprintStore(new RedisFingerprintBackend(redis, storage), MakeOptions(), clock);
        return new Session("Redis", MeterKind.Redis, store, clock, redis: redis, redisPrefix: prefix);
    }

    private static async Task<string> RedisVersionAsync(string configuration)
    {
        var parsed = ConfigurationOptions.Parse(configuration);
        parsed.ConnectTimeout = 5000;
        parsed.AbortOnConnectFail = true;
        parsed.AllowAdmin = true;
        using var redis = await ConnectionMultiplexer.ConnectAsync(parsed);
        foreach (var endpoint in redis.GetEndPoints())
        {
            var server = redis.GetServer(endpoint);
            if (server.IsReplica)
            {
                continue;
            }

            foreach (var group in server.Info("server"))
            {
                foreach (var pair in group)
                {
                    if (pair.Key == "redis_version")
                    {
                        return pair.Value;
                    }
                }
            }
        }

        return "unknown";
    }

    private static Task<Session> OpenSqlAsync(string configuration)
    {
        var clock = new ProofClock();
        var schema = "b" + Guid.NewGuid().ToString("N");
        var options = new SqlServerStorageOptions
        {
            ConnectionString = configuration,
            Schema = schema,
            ConnectionFactory = ct => SqlServerRoundTrips.OpenAsync(configuration, ct),
        };
        var store = new BackedFingerprintStore(new SqlServerFingerprintBackend(options), MakeOptions(), clock);
        return Task.FromResult(new Session("SQL Server", MeterKind.SqlServer, store, clock, sqlConnection: configuration, sqlSchema: schema));
    }

    private static async Task<string> SqlVersionAsync(string configuration)
    {
        await using var connection = new SqlConnection(configuration);
        await connection.OpenAsync();
        await using var command = connection.CreateCommand();
        command.CommandText = "SELECT CONVERT(nvarchar(128), SERVERPROPERTY('ProductVersion'))";
        var value = await command.ExecuteScalarAsync();
        return value as string ?? "unknown";
    }
}

internal enum MeterKind
{
    Memory,
    Sqlite,
    Redis,
    SqlServer,
}

internal sealed class StoreKind
{
    public string Name { get; init; } = "";

    public bool Configured { get; init; }

    public string? Reason { get; init; }

    public string? ClientVersion { get; init; }

    public Func<Task<string>> ServerVersion { get; init; } = () => Task.FromResult("");

    public Func<Task<Session>> Open { get; init; } = () => throw new InvalidOperationException("This store was not opened.");

    public static StoreKind Skip(string name, string reason) => new() { Name = name, Reason = reason };
}

internal sealed class Session : IAsyncDisposable
{
    private readonly string? _sqlitePath;
    private readonly IConnectionMultiplexer? _redis;
    private readonly string? _redisPrefix;
    private readonly string? _sqlConnection;
    private readonly string? _sqlSchema;

    public Session(
        string name,
        MeterKind kind,
        IFingerprintStore store,
        ProofClock clock,
        string? sqlitePath = null,
        IConnectionMultiplexer? redis = null,
        string? redisPrefix = null,
        string? sqlConnection = null,
        string? sqlSchema = null)
    {
        Name = name;
        Kind = kind;
        Store = store;
        Clock = clock;
        _sqlitePath = sqlitePath;
        _redis = redis;
        _redisPrefix = redisPrefix;
        _sqlConnection = sqlConnection;
        _sqlSchema = sqlSchema;
    }

    public string Name { get; }

    public MeterKind Kind { get; }

    public IFingerprintStore Store { get; }

    public ProofClock Clock { get; }

    public TripMeter Meter() => new(Kind);

    public async ValueTask DisposeAsync()
    {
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
                }
            }
        }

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

        if (_sqlConnection is not null && _sqlSchema is not null)
        {
            try
            {
                await using var connection = new SqlConnection(_sqlConnection);
                await connection.OpenAsync();
                await using var command = connection.CreateCommand();
                command.CommandText =
                    "DECLARE @schema sysname = @name;"
                    + "DECLARE @sql nvarchar(max) = ("
                    + "SELECT STRING_AGG(CAST(N'DROP TABLE ' + QUOTENAME(SCHEMA_NAME(schema_id)) + N'.' + QUOTENAME(name) AS nvarchar(max)), N';') "
                    + "FROM sys.tables WHERE schema_id = SCHEMA_ID(@schema));"
                    + "IF @sql IS NOT NULL EXEC(@sql);"
                    + "IF SCHEMA_ID(@schema) IS NOT NULL "
                    + "BEGIN "
                    + "DECLARE @drop nvarchar(max) = N'DROP SCHEMA ' + QUOTENAME(@schema) + N';';"
                    + "EXEC(@drop);"
                    + "END";
                command.Parameters.Add(new SqlParameter("@name", _sqlSchema));
                await command.ExecuteNonQueryAsync();
            }
            catch (Exception ex)
            {
                Console.WriteLine("sql cleanup: " + ex.GetType().Name);
            }
        }
    }
}

internal sealed class TripMeter : IDisposable
{
    private readonly SqliteCommandCounter.Scope? _sqlite;
    private readonly RedisRoundTrips.Scope? _redis;
    private readonly SqlServerRoundTrips.Scope? _sql;

    public TripMeter(MeterKind kind)
    {
        switch (kind)
        {
            case MeterKind.Sqlite:
                _sqlite = SqliteCommandCounter.Start();
                break;
            case MeterKind.Redis:
                _redis = RedisRoundTrips.Start();
                break;
            case MeterKind.SqlServer:
                _sql = SqlServerRoundTrips.Start();
                break;
        }
    }

    public int Calls { get; set; }

    public int Trips => _sqlite?.Commands ?? _redis?.RoundTrips ?? _sql?.RoundTrips ?? Calls;

    public int Transactions => _sqlite?.Transactions ?? 0;

    public void Dispose()
    {
        _sqlite?.Dispose();
        _redis?.Dispose();
        _sql?.Dispose();
    }
}

internal sealed class ProofClock : TimeProvider
{
    private DateTimeOffset _now = new(2026, 6, 1, 0, 0, 0, TimeSpan.Zero);

    public override DateTimeOffset GetUtcNow() => _now;

    public void Advance(TimeSpan by) => _now += by;
}
