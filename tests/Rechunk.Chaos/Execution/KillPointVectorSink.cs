using System.Globalization;

namespace Rechunk.Chaos;

/// <summary>A kill the parent can match on a worker stdout line.</summary>
public readonly record struct KillSignal(int WorkerIndex, int OperationIndex, FaultKind Kind);

/// <summary>
/// Wraps one worker's vector sink and applies that worker's upsert faults. The caller names the
/// current operation, because a duplicate can skip the upsert and one ingest can upsert more than once.
/// A kill writes one stdout line, then waits until the process is killed. Delete and list pass through.
/// The inner sink is not owned and is not disposed.
/// </summary>
public sealed class KillPointVectorSink : IVectorSink
{
    /// <summary>Prefix of every kill line, including KillAfterCommit from the worker later.</summary>
    public const string KillSignalPrefix = "chaos-kill";

    private readonly IVectorSink _inner;
    private readonly Dictionary<int, ScheduledFault> _faults;
    private readonly TextWriter _signal;
    private readonly Func<int, CancellationToken, Task> _delayAsync;
    private readonly Func<Task> _parkAsync;
    private readonly HashSet<int> _firedOperations = [];
    private readonly object _gate = new();
    private int _currentOperation = -1;
    private bool _currentFaultFired;

    public KillPointVectorSink(
        IVectorSink inner,
        int workerIndex,
        IReadOnlyList<ScheduledFault> faults,
        TextWriter signal,
        Func<int, CancellationToken, Task>? delayAsync = null,
        Func<Task>? parkAsync = null)
    {
        ArgumentNullException.ThrowIfNull(inner);
        ArgumentNullException.ThrowIfNull(faults);
        ArgumentNullException.ThrowIfNull(signal);
        if (workerIndex < 0)
        {
            throw new ArgumentOutOfRangeException(nameof(workerIndex), "workerIndex can not be negative.");
        }

        WorkerIndex = workerIndex;
        _inner = inner;
        _signal = signal;
        _delayAsync = delayAsync ?? DefaultDelayAsync;
        _parkAsync = parkAsync ?? ParkUntilKilledAsync;
        _faults = CopyFaults(workerIndex, faults);
    }

    /// <summary>Worker this sink belongs to. Written on every kill line.</summary>
    public int WorkerIndex { get; }

    /// <summary>Operation named by the last BeginOperation call, or -1 before the first one.</summary>
    public int CurrentOperationIndex
    {
        get
        {
            lock (_gate)
            {
                return _currentOperation;
            }
        }
    }

    /// <summary>True when the current operation's upsert fault actually ran.</summary>
    public bool CurrentFaultFired
    {
        get
        {
            lock (_gate)
            {
                return _currentFaultFired;
            }
        }
    }

    /// <summary>Names the operation whose upserts come next. Resets CurrentFaultFired.</summary>
    public void BeginOperation(int operationIndex)
    {
        if (operationIndex < 0)
        {
            throw new ArgumentOutOfRangeException(nameof(operationIndex), "operationIndex can not be negative.");
        }

        lock (_gate)
        {
            _currentOperation = operationIndex;
            _currentFaultFired = false;
        }
    }

    /// <summary>One ASCII line with worker, operation, and kill kind. KillAfterCommit uses the same form.</summary>
    public static string FormatKillSignal(int workerIndex, int operationIndex, FaultKind kind)
    {
        if (workerIndex < 0)
        {
            throw new ArgumentOutOfRangeException(nameof(workerIndex), "workerIndex can not be negative.");
        }

        if (operationIndex < 0)
        {
            throw new ArgumentOutOfRangeException(nameof(operationIndex), "operationIndex can not be negative.");
        }

        if (!IsKill(kind))
        {
            throw new ArgumentOutOfRangeException(nameof(kind), "kind has to be a kill.");
        }

        return KillSignalPrefix
            + " worker=" + workerIndex.ToString(CultureInfo.InvariantCulture)
            + " operation=" + operationIndex.ToString(CultureInfo.InvariantCulture)
            + " kind=" + kind;
    }

    /// <summary>Reads a line written by FormatKillSignal. Junk and delay kinds return false.</summary>
    public static bool TryParseKillSignal(string? line, out KillSignal signal)
    {
        signal = default;
        if (string.IsNullOrEmpty(line))
        {
            return false;
        }

        var parts = line.Split(' ');
        if (parts.Length != 4
            || parts[0] != KillSignalPrefix
            || !TryReadField(parts[1], "worker=", out var worker)
            || !TryReadField(parts[2], "operation=", out var operation)
            || !parts[3].StartsWith("kind=", StringComparison.Ordinal))
        {
            return false;
        }

        var kindName = parts[3]["kind=".Length..];
        if (!Enum.TryParse(kindName, ignoreCase: false, out FaultKind kind) || !IsKill(kind) || kind.ToString() != kindName)
        {
            return false;
        }

        signal = new KillSignal(worker, operation, kind);
        return true;
    }

    public async ValueTask UpsertAsync(IReadOnlyList<EmbeddedChunk> chunks, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(chunks);
        var operation = RequireCurrentOperation();
        _faults.TryGetValue(operation, out var fault);

        if (fault.Kind == FaultKind.KillBeforeUpsert && TryClaim(operation))
        {
            await SignalAndParkAsync(fault).ConfigureAwait(false);
            return;
        }

        if (fault.Kind == FaultKind.DelayBeforeUpsert && TryClaim(operation))
        {
            MarkFired();
            await _delayAsync(fault.DelayMs, ct).ConfigureAwait(false);
        }

        await _inner.UpsertAsync(chunks, ct).ConfigureAwait(false);

        if (fault.Kind == FaultKind.KillAfterUpsert && TryClaim(operation))
        {
            await SignalAndParkAsync(fault).ConfigureAwait(false);
            return;
        }

        if (fault.Kind == FaultKind.DelayAfterUpsert && TryClaim(operation))
        {
            MarkFired();
            await _delayAsync(fault.DelayMs, ct).ConfigureAwait(false);
        }
    }

    public ValueTask DeleteAsync(string scope, IReadOnlyList<ChunkId> ids, CancellationToken ct = default) =>
        _inner.DeleteAsync(scope, ids, ct);

    public IAsyncEnumerable<ChunkId> ListIdsAsync(string scope, CancellationToken ct = default) =>
        _inner.ListIdsAsync(scope, ct);

    private int RequireCurrentOperation()
    {
        lock (_gate)
        {
            if (_currentOperation < 0)
            {
                throw new InvalidOperationException("BeginOperation has to run before an upsert.");
            }

            return _currentOperation;
        }
    }

    // Each scheduled upsert fault runs once, even when the same operation upserts again.
    private bool TryClaim(int operation)
    {
        lock (_gate)
        {
            return _firedOperations.Add(operation);
        }
    }

    private void MarkFired()
    {
        lock (_gate)
        {
            _currentFaultFired = true;
        }
    }

    private async Task SignalAndParkAsync(ScheduledFault fault)
    {
        MarkFired();
        _signal.WriteLine(FormatKillSignal(fault.WorkerIndex, fault.OperationIndex, fault.Kind));
        _signal.Flush();

        // The ingest path treats a cancelled or failed upsert as ordinary error handling and can
        // release the claim. This wait ignores the upsert token and does not throw, so a kill
        // stays parked until the parent process ends this one.
        await _parkAsync().ConfigureAwait(false);
    }

    private static Dictionary<int, ScheduledFault> CopyFaults(int workerIndex, IReadOnlyList<ScheduledFault> faults)
    {
        var copy = new Dictionary<int, ScheduledFault>(faults.Count);
        foreach (var fault in faults)
        {
            if (fault.WorkerIndex != workerIndex)
            {
                throw new ArgumentException("Every fault has to belong to this worker.", nameof(faults));
            }

            if (fault.OperationIndex < 0)
            {
                throw new ArgumentOutOfRangeException(nameof(faults), "OperationIndex can not be negative.");
            }

            if (fault.Kind == FaultKind.None || !Enum.IsDefined(fault.Kind))
            {
                throw new ArgumentException("Faults can only list a kill or delay kind.", nameof(faults));
            }

            if (IsKill(fault.Kind) && fault.DelayMs != 0)
            {
                throw new ArgumentOutOfRangeException(nameof(faults), "A kill has to have DelayMs 0.");
            }

            if (!IsKill(fault.Kind) && fault.DelayMs < 0)
            {
                throw new ArgumentOutOfRangeException(nameof(faults), "DelayMs can not be negative.");
            }

            if (!copy.TryAdd(fault.OperationIndex, fault))
            {
                throw new ArgumentException("Each operation can have only one fault.", nameof(faults));
            }
        }

        return copy;
    }

    private static bool TryReadField(string part, string prefix, out int value)
    {
        value = 0;
        if (!part.StartsWith(prefix, StringComparison.Ordinal))
        {
            return false;
        }

        var text = part[prefix.Length..];
        return text.Length > 0
            && int.TryParse(text, NumberStyles.None, CultureInfo.InvariantCulture, out value);
    }

    private static bool IsKill(FaultKind kind) =>
        kind is FaultKind.KillBeforeUpsert or FaultKind.KillAfterUpsert or FaultKind.KillAfterCommit;

    private static Task DefaultDelayAsync(int delayMs, CancellationToken ct) =>
        delayMs <= 0 ? Task.CompletedTask : Task.Delay(delayMs, ct);

    private static Task ParkUntilKilledAsync() =>
        new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously).Task;
}
