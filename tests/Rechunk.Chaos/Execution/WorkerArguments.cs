using System.Globalization;

namespace Rechunk.Chaos;

/// <summary>Named worker workloads. Documents is the default crash-and-ingest path.</summary>
public static class WorkerWorkloads
{
    public const string Documents = "documents";
    public const string NearDuplicates = "near-duplicates";
    public const string Erase = "erase";
    public const string IngestFrozen = "ingest-frozen";

    public static bool IsKnown(string? workload) =>
        workload is Documents or NearDuplicates or Erase or IngestFrozen;
}

/// <summary>Typed inputs for one chaos worker. The parent turns the same values back into arguments.</summary>
public sealed record WorkerCommandOptions
{
    /// <summary>Environment variable read when the arguments do not name another source.</summary>
    public const string DefaultConnectionEnvironmentVariable = "RECHUNK_CHAOS_CONNECTION";

    public required ChaosStoreConfig Store { get; init; }
    public required int WorkerIndex { get; init; }
    public required FaultScheduleOptions Schedule { get; init; }

    /// <summary>First operation this process runs. Earlier operations and their faults are left alone.</summary>
    public int StartOperation { get; init; }

    /// <summary>Scope the worker revises documents in.</summary>
    public string Scope { get; init; } = WorkerDocuments.DefaultScope;

    /// <summary>Environment variable that holds the connection string. Null means the default name.</summary>
    public string? ConnectionEnvironmentVariable { get; init; }

    /// <summary>Environment variable that holds the wrapping key as hex. Null means the default name.</summary>
    public string? WrappingKeyEnvironmentVariable { get; init; }

    /// <summary>documents keeps the original ingest path. near-duplicates races cluster variants. erase and ingest-frozen run the erasure race.</summary>
    public string Workload { get; init; } = WorkerWorkloads.Documents;
}

/// <summary>Reads and writes the worker CLI flags so the parent and the child share one shape.</summary>
public static class WorkerArguments
{
    private static readonly HashSet<string> KnownFlags = new(StringComparer.Ordinal)
    {
        "--backend", "--connection", "--connection-env", "--vector-db", "--key-prefix", "--lease-ms",
        "--scope", "--worker-index", "--seed", "--workers", "--operations", "--kills", "--max-delay-ms",
        "--allowed-kinds", "--start-operation", "--workload", "--wrapping-key-env",
    };

    /// <summary>Reads typed options from CLI arguments. Throws when a required value is missing or invalid.</summary>
    public static WorkerCommandOptions Parse(IReadOnlyList<string> args, Func<string, string?>? environment = null)
    {
        ArgumentNullException.ThrowIfNull(args);
        environment ??= Environment.GetEnvironmentVariable;
        var values = ReadFlags(args);
        var backend = ChaosStoreBackends.Parse(Require(values, "--backend"));
        var connectionEnv = Optional(values, "--connection-env");
        var connection = Optional(values, "--connection");
        if (connection is not null && connectionEnv is not null)
        {
            throw new ArgumentException("Pass --connection or --connection-env, not both.");
        }

        if (connection is null)
        {
            connectionEnv ??= WorkerCommandOptions.DefaultConnectionEnvironmentVariable;
            connection = environment(connectionEnv);
            if (string.IsNullOrWhiteSpace(connection))
            {
                throw new ArgumentException("The connection string is missing. Set the connection environment variable or pass --connection.");
            }
        }

        var leaseMs = OptionalInt(values, "--lease-ms") ?? (int)ChaosStoreConfig.DefaultClaimLeaseDuration.TotalMilliseconds;
        var wrappingEnv = Optional(values, "--wrapping-key-env");
        var wrappingKey = WorkerWrappingKey.Read(wrappingEnv, environment);
        var options = new WorkerCommandOptions
        {
            Store = new ChaosStoreConfig
            {
                Backend = backend,
                ConnectionString = connection,
                VectorDbPath = Require(values, "--vector-db"),
                KeyPrefix = Optional(values, "--key-prefix"),
                ClaimLeaseDuration = TimeSpan.FromMilliseconds(leaseMs),
                WrappingKey = wrappingKey,
            },
            WorkerIndex = RequireInt(values, "--worker-index"),
            Schedule = new FaultScheduleOptions
            {
                Seed = OptionalInt(values, "--seed") ?? 0,
                WorkerCount = RequireInt(values, "--workers"),
                OperationsPerWorker = RequireInt(values, "--operations"),
                KillCount = OptionalInt(values, "--kills") ?? 0,
                MaxDelayMs = OptionalInt(values, "--max-delay-ms") ?? 0,
                AllowedKinds = ParseKinds(Optional(values, "--allowed-kinds")),
            },
            StartOperation = OptionalInt(values, "--start-operation") ?? 0,
            Scope = Optional(values, "--scope") ?? WorkerDocuments.DefaultScope,
            ConnectionEnvironmentVariable = connectionEnv,
            WrappingKeyEnvironmentVariable = wrappingEnv,
            Workload = Optional(values, "--workload") ?? WorkerWorkloads.Documents,
        };
        Validate(options);
        return options;
    }

    /// <summary>Turns options back into arguments so the parent and the child can not drift.</summary>
    public static string[] ToArguments(WorkerCommandOptions options)
    {
        Validate(options);
        var args = new List<string>
        {
            WorkerCommand.Name,
            "--backend", BackendName(options.Store.Backend),
            "--connection-env", options.ConnectionEnvironmentVariable ?? WorkerCommandOptions.DefaultConnectionEnvironmentVariable,
            "--vector-db", options.Store.VectorDbPath,
            "--lease-ms", LeaseMilliseconds(options.Store.ClaimLeaseDuration).ToString(CultureInfo.InvariantCulture),
            "--worker-index", options.WorkerIndex.ToString(CultureInfo.InvariantCulture),
            "--seed", options.Schedule.Seed.ToString(CultureInfo.InvariantCulture),
            "--workers", options.Schedule.WorkerCount.ToString(CultureInfo.InvariantCulture),
            "--operations", options.Schedule.OperationsPerWorker.ToString(CultureInfo.InvariantCulture),
            "--kills", options.Schedule.KillCount.ToString(CultureInfo.InvariantCulture),
            "--max-delay-ms", options.Schedule.MaxDelayMs.ToString(CultureInfo.InvariantCulture),
            "--start-operation", options.StartOperation.ToString(CultureInfo.InvariantCulture),
            "--scope", options.Scope,
        };
        if (!string.Equals(options.Workload, WorkerWorkloads.Documents, StringComparison.Ordinal))
        {
            args.Add("--workload");
            args.Add(options.Workload);
        }

        if (options.Store.WrappingKey is not null)
        {
            args.Add("--wrapping-key-env");
            args.Add(WorkerWrappingKey.EnvironmentName(options.Store, options.WrappingKeyEnvironmentVariable)!);
        }

        if (options.Store.KeyPrefix is { } prefix)
        {
            args.Add("--key-prefix");
            args.Add(prefix);
        }

        if (options.Schedule.AllowedKinds is { } kinds)
        {
            args.Add("--allowed-kinds");
            args.Add(string.Join(",", kinds.Select(kind => kind.ToString())));
        }

        return args.ToArray();
    }

    /// <summary>The same checks Parse and ToArguments both apply.</summary>
    public static void Validate(WorkerCommandOptions options)
    {
        ArgumentNullException.ThrowIfNull(options);
        ArgumentNullException.ThrowIfNull(options.Store);
        ArgumentNullException.ThrowIfNull(options.Schedule);
        options.Store.Validate();
        _ = LeaseMilliseconds(options.Store.ClaimLeaseDuration);
        if (options.Store.Backend == ChaosStoreBackend.Redis && string.IsNullOrWhiteSpace(options.Store.KeyPrefix))
        {
            throw new ArgumentException("Redis needs an explicit --key-prefix.");
        }

        if ((uint)options.WorkerIndex >= (uint)options.Schedule.WorkerCount)
        {
            throw new ArgumentOutOfRangeException(nameof(options), "worker-index has to be in [0, workers).");
        }

        if (options.StartOperation < 0 || options.StartOperation > options.Schedule.OperationsPerWorker)
        {
            throw new ArgumentOutOfRangeException(nameof(options), "start-operation has to be in [0, operations].");
        }

        if (string.IsNullOrWhiteSpace(options.Scope))
        {
            throw new ArgumentException("scope can not be blank.");
        }

        if (options.ConnectionEnvironmentVariable is not null && string.IsNullOrWhiteSpace(options.ConnectionEnvironmentVariable))
        {
            throw new ArgumentException("connection-env can not be blank.");
        }

        if (options.WrappingKeyEnvironmentVariable is not null && string.IsNullOrWhiteSpace(options.WrappingKeyEnvironmentVariable))
        {
            throw new ArgumentException("wrapping-key-env can not be blank.");
        }

        if (!WorkerWorkloads.IsKnown(options.Workload))
        {
            throw new ArgumentException("workload must be documents, near-duplicates, erase, or ingest-frozen.");
        }

        if (options.Workload == WorkerWorkloads.NearDuplicates)
        {
            if (options.Schedule.KillCount != 0 || options.Schedule.MaxDelayMs != 0)
            {
                throw new ArgumentException("near-duplicates does not take kills or delays.");
            }

            if (options.Schedule.WorkerCount > NearDuplicateWorkload.MaxVariants)
            {
                throw new ArgumentOutOfRangeException(nameof(options), "near-duplicates allows at most " + NearDuplicateWorkload.MaxVariants + " workers.");
            }
        }

        ErasureWorkload.Validate(options);

        _ = FaultSchedule.Generate(options.Schedule);
    }

    private static int LeaseMilliseconds(TimeSpan lease)
    {
        var milliseconds = lease.TotalMilliseconds;
        if (milliseconds < 1 || milliseconds > int.MaxValue || milliseconds != Math.Truncate(milliseconds))
        {
            throw new ArgumentOutOfRangeException(nameof(lease), "ClaimLeaseDuration has to be a whole number of milliseconds.");
        }

        var rounded = (int)milliseconds;
        if (TimeSpan.FromMilliseconds(rounded) != lease)
        {
            throw new ArgumentOutOfRangeException(nameof(lease), "ClaimLeaseDuration has to survive a millisecond round trip.");
        }

        return rounded;
    }

    private static Dictionary<string, string> ReadFlags(IReadOnlyList<string> args)
    {
        var start = args.Count > 0 && args[0] == WorkerCommand.Name ? 1 : 0;
        if ((args.Count - start) % 2 != 0)
        {
            throw new ArgumentException("Worker arguments have to be flag and value pairs.");
        }

        var values = new Dictionary<string, string>(StringComparer.Ordinal);
        for (var i = start; i < args.Count; i += 2)
        {
            var flag = args[i];
            var value = args[i + 1];
            if (string.IsNullOrEmpty(flag) || !flag.StartsWith("--", StringComparison.Ordinal) || value is null)
            {
                throw new ArgumentException("Worker arguments have to be flag and value pairs.");
            }

            if (!KnownFlags.Contains(flag))
            {
                throw new ArgumentException("Unknown flag " + flag + ".");
            }

            if (!values.TryAdd(flag, value))
            {
                throw new ArgumentException("Duplicate flag " + flag + ".");
            }
        }

        return values;
    }

    private static string Require(Dictionary<string, string> values, string flag) =>
        values.TryGetValue(flag, out var value) && !string.IsNullOrWhiteSpace(value)
            ? value
            : throw new ArgumentException("Missing " + flag + ".");

    private static string? Optional(Dictionary<string, string> values, string flag) =>
        values.TryGetValue(flag, out var value) ? value : null;

    private static int RequireInt(Dictionary<string, string> values, string flag) => ParseInt(Require(values, flag), flag);

    private static int? OptionalInt(Dictionary<string, string> values, string flag) =>
        Optional(values, flag) is { } value ? ParseInt(value, flag) : null;

    private static int ParseInt(string value, string flag) =>
        int.TryParse(value, NumberStyles.Integer, CultureInfo.InvariantCulture, out var parsed)
            ? parsed
            : throw new ArgumentException(flag + " needs an integer.");

    private static string BackendName(ChaosStoreBackend backend) => backend switch
    {
        ChaosStoreBackend.Sqlite => "sqlite",
        ChaosStoreBackend.Redis => "redis",
        ChaosStoreBackend.SqlServer => "sqlserver",
        _ => throw new ArgumentOutOfRangeException(nameof(backend), "Backend must be Sqlite, Redis, or SqlServer."),
    };

    /// <summary>Reads allowed-kinds. Null means the schedule default.</summary>
    private static IReadOnlyList<FaultKind>? ParseKinds(string? text)
    {
        if (text is null)
        {
            return null;
        }

        var parts = text.Split(',', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries);
        if (parts.Length == 0)
        {
            throw new ArgumentException("allowed-kinds can not be empty.");
        }

        var kinds = new FaultKind[parts.Length];
        for (var i = 0; i < parts.Length; i++)
        {
            if (!Enum.TryParse(parts[i], ignoreCase: false, out FaultKind kind) || kind.ToString() != parts[i])
            {
                throw new ArgumentException("allowed-kinds has an unknown kind.");
            }

            kinds[i] = kind;
        }

        return kinds;
    }
}
