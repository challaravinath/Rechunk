using System.Diagnostics;

namespace Rechunk.Chaos;

public sealed record WorkerStartOptions
{
    public required string FileName { get; init; }
    public required IReadOnlyList<string> Arguments { get; init; }
    public IReadOnlyDictionary<string, string>? EnvironmentVariables { get; init; }
    public string? WorkingDirectory { get; init; }
    public static WorkerStartOptions ForChaosBinary(
        string chaosAssemblyPath,
        IReadOnlyList<string> args,
        IReadOnlyDictionary<string, string>? environmentVariables = null,
        string? workingDirectory = null)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(chaosAssemblyPath);
        ArgumentNullException.ThrowIfNull(args);
        var arguments = new string[checked(args.Count + 1)];
        arguments[0] = chaosAssemblyPath;
        for (var i = 0; i < args.Count; i++)
        {
            arguments[i + 1] = args[i] ?? throw new ArgumentException("Arguments can not contain null.", nameof(args));
        }
        return new WorkerStartOptions
        {
            FileName = "dotnet",
            Arguments = arguments,
            EnvironmentVariables = environmentVariables,
            WorkingDirectory = workingDirectory,
        };
    }
}

public sealed record WorkerResult(
    int ProcessId, int ExitCode, bool WasKilled, TimeSpan Elapsed, string StandardOutput, string StandardError);

public sealed class SupervisedWorker : IAsyncDisposable
{
    private readonly Process _process;
    private readonly Stopwatch _clock = Stopwatch.StartNew();
    private readonly object _gate = new();
    private readonly List<string> _stdout = [];
    private readonly List<string> _stderr = [];
    private readonly Task _stdoutPump;
    private readonly Task _stderrPump;
    private TaskCompletionSource _stdoutPulse = NewPulse();
    private WorkerResult? _result;
    private bool _stdoutClosed;
    private bool _wasKilled;
    private bool _disposed;

    private SupervisedWorker(Process process)
    {
        _process = process;
        ProcessId = process.Id;
        _stdoutPump = PumpAsync(process.StandardOutput, _stdout, stdout: true);
        _stderrPump = PumpAsync(process.StandardError, _stderr, stdout: false);
    }

    public int ProcessId { get; }

    internal static SupervisedWorker Start(WorkerStartOptions options)
    {
        ArgumentNullException.ThrowIfNull(options);
        ArgumentException.ThrowIfNullOrWhiteSpace(options.FileName);
        ArgumentNullException.ThrowIfNull(options.Arguments);
        var start = new ProcessStartInfo
        {
            FileName = options.FileName,
            UseShellExecute = false,
            RedirectStandardOutput = true,
            RedirectStandardError = true,
            CreateNoWindow = true,
            WorkingDirectory = options.WorkingDirectory ?? string.Empty,
        };
        foreach (var argument in options.Arguments)
        {
            start.ArgumentList.Add(argument ?? throw new ArgumentException("Arguments can not contain null.", nameof(options)));
        }

        if (options.EnvironmentVariables is not null)
        {
            foreach (var pair in options.EnvironmentVariables)
            {
                ArgumentException.ThrowIfNullOrWhiteSpace(pair.Key);
                start.Environment[pair.Key] = pair.Value
                    ?? throw new ArgumentException("Environment variable values can not be null.", nameof(options));
            }
        }

        var process = new Process { StartInfo = start };
        try
        {
            if (!process.Start())
            {
                throw new InvalidOperationException("The worker process failed to start.");
            }
        }
        catch
        {
            process.Dispose();
            throw;
        }

        return new SupervisedWorker(process);
    }

    public async Task<string> WaitForOutputLineAsync(Func<string, bool> predicate, TimeSpan timeout, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(predicate);
        ObjectDisposedException.ThrowIf(_disposed, this);
        using var linked = LinkTimeout(timeout, ct);
        for (var cursor = 0;;)
        {
            Task pulse;
            lock (_gate)
            {
                while (cursor < _stdout.Count)
                {
                    if (predicate(_stdout[cursor++]))
                    {
                        return _stdout[cursor - 1];
                    }
                }

                if (_stdoutClosed)
                {
                    throw new InvalidOperationException("The worker exited before a matching stdout line appeared.");
                }

                pulse = _stdoutPulse.Task;
            }

            try
            {
                await pulse.WaitAsync(linked.Token).ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (!ct.IsCancellationRequested)
            {
                throw new TimeoutException("Timed out waiting for a matching stdout line.");
            }
        }
    }

    public Task KillAsync(CancellationToken ct)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);
        TryKill();
        return CompleteAsync(ct);
    }

    public async Task<WorkerResult> WaitForExitAsync(TimeSpan timeout, CancellationToken ct)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);
        using var linked = LinkTimeout(timeout, ct);
        try
        {
            await CompleteAsync(linked.Token).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (!ct.IsCancellationRequested)
        {
            throw new TimeoutException("Timed out waiting for the worker to exit.");
        }
        lock (_gate)
        {
            return _result ?? throw new InvalidOperationException("The worker has not exited yet.");
        }
    }

    public async ValueTask DisposeAsync()
    {
        if (_disposed) return;
        _disposed = true;
        try
        {
            TryKill();
            await CompleteAsync(CancellationToken.None).ConfigureAwait(false);
        }
        finally
        {
            _process.Dispose();
        }
    }
    private async Task CompleteAsync(CancellationToken ct)
    {
        await _process.WaitForExitAsync(ct).ConfigureAwait(false);
        await Task.WhenAll(_stdoutPump, _stderrPump).WaitAsync(ct).ConfigureAwait(false);
        lock (_gate)
        {
            if (_result is not null) return;
            _clock.Stop();
            _result = new WorkerResult(
                ProcessId, _process.ExitCode, _wasKilled, _clock.Elapsed, string.Join('\n', _stdout), string.Join('\n', _stderr));
        }
    }
    private void TryKill()
    {
        try
        {
            if (_process.HasExited) return;
            _process.Kill(entireProcessTree: true);
            lock (_gate) _wasKilled = true;
        }
        catch (Exception ex) when (ex is InvalidOperationException or System.ComponentModel.Win32Exception)
        {
            // The process exited between the HasExited check and Kill.
        }
    }
    private async Task PumpAsync(StreamReader reader, List<string> lines, bool stdout)
    {
        try
        {
            while (await reader.ReadLineAsync().ConfigureAwait(false) is { } line)
            {
                lock (_gate)
                {
                    lines.Add(line);
                    if (stdout) PulseStdout();
                }
            }
        }
        finally
        {
            if (stdout)
            {
                lock (_gate)
                {
                    _stdoutClosed = true;
                    PulseStdout();
                }
            }
        }
    }
    private void PulseStdout()
    {
        var pulse = _stdoutPulse;
        _stdoutPulse = NewPulse();
        pulse.TrySetResult();
    }
    private static CancellationTokenSource LinkTimeout(TimeSpan timeout, CancellationToken ct)
    {
        if (timeout < TimeSpan.Zero && timeout != Timeout.InfiniteTimeSpan)
        {
            throw new ArgumentOutOfRangeException(nameof(timeout), "Timeout can not be negative.");
        }

        var linked = CancellationTokenSource.CreateLinkedTokenSource(ct);
        if (timeout != Timeout.InfiniteTimeSpan) linked.CancelAfter(timeout);
        return linked;
    }
    private static TaskCompletionSource NewPulse() => new(TaskCreationOptions.RunContinuationsAsynchronously);
}

public sealed class WorkerSupervisor : IAsyncDisposable
{
    private readonly object _gate = new();
    private readonly List<SupervisedWorker> _workers = [];
    private bool _disposed;

    public SupervisedWorker Start(WorkerStartOptions options)
    {
        ArgumentNullException.ThrowIfNull(options);
        lock (_gate)
        {
            ObjectDisposedException.ThrowIf(_disposed, this);
            var worker = SupervisedWorker.Start(options);
            _workers.Add(worker);
            return worker;
        }
    }

    public async Task KillAllAsync(CancellationToken ct = default)
    {
        SupervisedWorker[] workers;
        lock (_gate) workers = [.. _workers];
        foreach (var worker in workers)
        {
            ct.ThrowIfCancellationRequested();
            await worker.KillAsync(ct).ConfigureAwait(false);
        }
    }
    public async ValueTask DisposeAsync()
    {
        SupervisedWorker[] workers;
        lock (_gate)
        {
            if (_disposed) return;
            _disposed = true;
            workers = [.. _workers];
            _workers.Clear();
        }
        foreach (var worker in workers)
        {
            await worker.DisposeAsync().ConfigureAwait(false);
        }
    }
}
