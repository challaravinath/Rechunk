namespace Rechunk.Chaos;

/// <summary>What a worker should do at one operation. None is not scheduled.</summary>
public enum FaultKind
{
    None = 0,
    KillBeforeUpsert,
    KillAfterUpsert,
    KillAfterCommit,
    DelayBeforeUpsert,
    DelayAfterUpsert,
}

/// <summary>One fault on one worker operation. DelayMs is 0 for a kill.</summary>
public readonly record struct ScheduledFault(int WorkerIndex, int OperationIndex, FaultKind Kind, int DelayMs);

/// <summary>Inputs for a reproducible fault schedule. The same values always yield the same faults.</summary>
public sealed record FaultScheduleOptions
{
    public int Seed { get; init; }
    public required int WorkerCount { get; init; }
    public required int OperationsPerWorker { get; init; }
    public int KillCount { get; init; }
    public int MaxDelayMs { get; init; }

    /// <summary>Kinds that may be scheduled. Null means every kind except None.</summary>
    public IReadOnlyList<FaultKind>? AllowedKinds { get; init; }
}

/// <summary>
/// A seeded, sorted list of faults. SplitMix64 is used instead of System.Random so the
/// same seed yields the same sequence on net8.0, net10.0, Windows, and Linux.
/// </summary>
public sealed class FaultSchedule
{
    private static readonly FaultKind[] DefaultKinds =
    [
        FaultKind.KillBeforeUpsert, FaultKind.KillAfterUpsert, FaultKind.KillAfterCommit,
        FaultKind.DelayBeforeUpsert, FaultKind.DelayAfterUpsert,
    ];

    private readonly ScheduledFault[] _faults;
    private readonly Dictionary<(int Worker, int Operation), ScheduledFault> _bySlot;
    private readonly int _workerCount;

    private FaultSchedule(int seed, int workerCount, ScheduledFault[] faults)
    {
        Seed = seed;
        _workerCount = workerCount;
        _faults = faults;
        _bySlot = new Dictionary<(int, int), ScheduledFault>(faults.Length);
        foreach (var fault in faults)
        {
            _bySlot.Add((fault.WorkerIndex, fault.OperationIndex), fault);
        }
    }

    /// <summary>Seed that produced this schedule.</summary>
    public int Seed { get; }

    /// <summary>Scheduled faults, ordered by worker then operation.</summary>
    public IReadOnlyList<ScheduledFault> Faults => _faults;

    /// <summary>Builds a schedule from the options. Invalid options throw.</summary>
    public static FaultSchedule Generate(FaultScheduleOptions options)
    {
        ArgumentNullException.ThrowIfNull(options);
        var allowed = Validate(options);
        var kills = allowed.Where(IsKill).ToArray();
        var delays = allowed.Where(IsDelay).ToArray();
        var total = checked(options.WorkerCount * options.OperationsPerWorker);
        var rng = new SplitMix64(options.Seed);
        var slots = new int[total];
        for (var i = 0; i < total; i++)
        {
            slots[i] = i;
        }

        Shuffle(slots, rng);
        var faults = new List<ScheduledFault>(total);
        for (var i = 0; i < options.KillCount; i++)
        {
            faults.Add(SlotFault(slots[i], options.OperationsPerWorker, kills[rng.NextInt(kills.Length)], 0));
        }

        // Remaining operations take a delay about one time in four, so a run still has
        // operations that finish without a pause.
        for (var i = options.KillCount; i < total; i++)
        {
            if (delays.Length == 0 || rng.NextInt(4) != 0)
            {
                continue;
            }

            var delayMs = rng.NextInt(options.MaxDelayMs + 1);
            faults.Add(SlotFault(slots[i], options.OperationsPerWorker, delays[rng.NextInt(delays.Length)], delayMs));
        }

        faults.Sort(CompareFaults);
        return new FaultSchedule(options.Seed, options.WorkerCount, faults.ToArray());
    }

    /// <summary>The fault for this worker operation, if one was scheduled.</summary>
    public bool TryGetFault(int workerIndex, int operationIndex, out ScheduledFault fault) =>
        _bySlot.TryGetValue((workerIndex, operationIndex), out fault);

    /// <summary>Faults for one worker, in operation order.</summary>
    public IReadOnlyList<ScheduledFault> ForWorker(int workerIndex)
    {
        if ((uint)workerIndex >= (uint)_workerCount)
        {
            throw new ArgumentOutOfRangeException(nameof(workerIndex), "workerIndex has to be in [0, WorkerCount).");
        }

        return _faults.Where(fault => fault.WorkerIndex == workerIndex).ToArray();
    }

    /// <summary>JSON with the seed and every fault, stable enough to paste into a replay command.</summary>
    public string ToSummary()
    {
        var parts = new string[_faults.Length];
        for (var i = 0; i < _faults.Length; i++)
        {
            var fault = _faults[i];
            parts[i] = "{\"workerIndex\":" + fault.WorkerIndex + ",\"operationIndex\":" + fault.OperationIndex
                + ",\"kind\":\"" + fault.Kind + "\",\"delayMs\":" + fault.DelayMs + "}";
        }

        return "{\"seed\":" + Seed + ",\"faults\":[" + string.Join(",", parts) + "]}";
    }

    private static FaultKind[] Validate(FaultScheduleOptions options)
    {
        Require(options.WorkerCount >= 1, "WorkerCount has to be at least 1.");
        Require(options.OperationsPerWorker >= 1, "OperationsPerWorker has to be at least 1.");
        Require(options.KillCount >= 0, "KillCount can not be negative.");
        Require(options.MaxDelayMs >= 0 && options.MaxDelayMs < int.MaxValue, "MaxDelayMs has to be between 0 and 2147483646.");
        var total = checked(options.WorkerCount * options.OperationsPerWorker);
        Require(options.KillCount <= total, "KillCount can not be larger than the total operations.");
        var allowed = NormalizeKinds(options.AllowedKinds);
        if (options.KillCount > 0 && !allowed.Any(IsKill))
        {
            throw new ArgumentException("KillCount is above 0, so AllowedKinds has to include a kill kind.", nameof(options));
        }

        return allowed;
    }

    private static void Require(bool condition, string message)
    {
        if (!condition)
        {
            throw new ArgumentOutOfRangeException("options", message);
        }
    }

    private static FaultKind[] NormalizeKinds(IReadOnlyList<FaultKind>? allowedKinds)
    {
        if (allowedKinds is null)
        {
            return DefaultKinds;
        }

        if (allowedKinds.Count == 0)
        {
            throw new ArgumentException("AllowedKinds can not be empty.", nameof(allowedKinds));
        }

        var unique = new HashSet<FaultKind>();
        foreach (var kind in allowedKinds)
        {
            if (kind == FaultKind.None || !Enum.IsDefined(kind) || !unique.Add(kind))
            {
                throw new ArgumentException("AllowedKinds can only list each kill or delay kind once.", nameof(allowedKinds));
            }
        }

        return unique.OrderBy(kind => kind).ToArray();
    }

    private static bool IsKill(FaultKind kind) =>
        kind is FaultKind.KillBeforeUpsert or FaultKind.KillAfterUpsert or FaultKind.KillAfterCommit;

    private static bool IsDelay(FaultKind kind) =>
        kind is FaultKind.DelayBeforeUpsert or FaultKind.DelayAfterUpsert;

    private static ScheduledFault SlotFault(int slot, int operationsPerWorker, FaultKind kind, int delayMs) =>
        new(slot / operationsPerWorker, slot % operationsPerWorker, kind, delayMs);

    private static int CompareFaults(ScheduledFault left, ScheduledFault right)
    {
        var worker = left.WorkerIndex.CompareTo(right.WorkerIndex);
        return worker != 0 ? worker : left.OperationIndex.CompareTo(right.OperationIndex);
    }

    private static void Shuffle(int[] slots, SplitMix64 rng)
    {
        for (var i = slots.Length - 1; i > 0; i--)
        {
            var j = rng.NextInt(i + 1);
            (slots[i], slots[j]) = (slots[j], slots[i]);
        }
    }

    // SplitMix64 from Steele, Lea, and Flood. Public domain constants.
    private sealed class SplitMix64
    {
        private ulong _state;

        public SplitMix64(int seed) => _state = unchecked((ulong)seed);

        public ulong Next()
        {
            var z = _state += 0x9E3779B97F4A7C15UL;
            z = (z ^ (z >> 30)) * 0xBF58476D1CE4E5B9UL;
            z = (z ^ (z >> 27)) * 0x94D049BB133111EBUL;
            return z ^ (z >> 31);
        }

        public int NextInt(int maxExclusive)
        {
            var bound = (uint)maxExclusive;
            var threshold = (uint)(0u - bound) % bound;
            while (true)
            {
                var value = (uint)Next();
                if (value >= threshold)
                {
                    return (int)(value % bound);
                }
            }
        }
    }
}
