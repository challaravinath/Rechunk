using System.Globalization;

namespace Rechunk.Chaos.Tests;

public sealed class WorkerCommandTests : IDisposable
{
    private static readonly TimeSpan Wait = TimeSpan.FromSeconds(20);
    private static readonly string ChaosAssemblyPath = Path.Combine(AppContext.BaseDirectory, "Rechunk.Chaos.dll");
    private readonly string _directory = Path.Combine(Path.GetTempPath(), "rechunk-chaos-worker-" + Guid.NewGuid().ToString("N"));

    public WorkerCommandTests() => Directory.CreateDirectory(_directory);

    [Fact]
    public void Arguments_round_trip_through_the_environment()
    {
        var options = SampleOptions();
        var args = WorkerArguments.ToArguments(options);
        Assert.Equal("--worker", args[0]);
        Assert.Contains("--connection-env", args);
        Assert.DoesNotContain("--connection", args);
        Assert.DoesNotContain(options.Store.ConnectionString, args);
        var parsed = WorkerArguments.Parse(args, name =>
            name == WorkerCommandOptions.DefaultConnectionEnvironmentVariable ? options.Store.ConnectionString : null);

        Assert.Equal(options.Store.ConnectionString, parsed.Store.ConnectionString);
        Assert.Equal(options.Store.ClaimLeaseDuration, parsed.Store.ClaimLeaseDuration);
        Assert.Equal(options.WorkerIndex, parsed.WorkerIndex);
        Assert.Equal(options.Schedule.Seed, parsed.Schedule.Seed);
        Assert.Equal(options.Schedule.AllowedKinds, parsed.Schedule.AllowedKinds);
        Assert.Equal(options.StartOperation, parsed.StartOperation);
        Assert.Equal(options.Scope, parsed.Scope);
    }

    [Fact]
    public void Parse_rejects_invalid_worker_arguments()
    {
        var missing = Assert.Throws<ArgumentException>(() =>
            WorkerArguments.Parse(["--worker", "--backend", "sqlite", "--connection", Path.Combine(_directory, "store.db")]));
        Assert.Contains("Missing", missing.Message, StringComparison.Ordinal);

        var unknown = SampleFlags().ToList();
        unknown.Add("--kill");
        unknown.Add("3");
        var typo = Assert.Throws<ArgumentException>(() => WorkerArguments.Parse(unknown, _ => Path.Combine(_directory, "store.db")));
        Assert.Contains("Unknown flag --kill", typo.Message, StringComparison.Ordinal);

        var redis = SampleFlags();
        redis[IndexOf(redis, "--backend") + 1] = "redis";
        var prefix = Assert.Throws<ArgumentException>(() => WorkerArguments.Parse(redis, _ => "localhost"));
        Assert.Contains("key-prefix", prefix.Message, StringComparison.Ordinal);
        Assert.DoesNotContain("localhost", prefix.Message, StringComparison.Ordinal);

        Assert.Contains("connection string is missing", Assert.Throws<ArgumentException>(() => WorkerArguments.Parse(SampleFlags(), _ => null)).Message, StringComparison.Ordinal);
        var badWorker = SampleFlags();
        badWorker[IndexOf(badWorker, "--worker-index") + 1] = "3";
        Assert.Throws<ArgumentOutOfRangeException>(() => WorkerArguments.Parse(badWorker, _ => Path.Combine(_directory, "store.db")));

        var fractional = SampleOptions() with { Store = SampleOptions().Store with { ClaimLeaseDuration = TimeSpan.FromTicks(1) } };
        Assert.Throws<ArgumentOutOfRangeException>(() => WorkerArguments.ToArguments(fractional));
        Assert.Throws<ArgumentOutOfRangeException>(() => WorkerArguments.Validate(fractional));

        const string secret = "Password=super-secret-chaos;Server=example";
        var (code, output, error) = RunProgram("--worker", "--backend", "sqlserver", "--connection", secret, "--vector-db", Path.Combine(_directory, "vectors.db"));
        Assert.NotEqual(0, code);
        Assert.DoesNotContain(secret, output, StringComparison.Ordinal);
        Assert.DoesNotContain(secret, error, StringComparison.Ordinal);
        Assert.DoesNotContain("super-secret-chaos", error, StringComparison.Ordinal);
    }

    [Fact]
    public async Task Sqlite_run_commits_documents_that_pass_bijection()
    {
        var options = Options(3, 0, null, 0);
        var (code, output, error) = await RunAsync(options);
        Assert.Equal(0, code);
        Assert.Equal(string.Empty, error);
        Assert.Contains("chaos-worker done worker=0 completed=3 fired=0 skipped=0", output, StringComparison.Ordinal);
        await AssertBijectionAsync(options);
        await using var bundle = await ChaosStoreFactory.CreateAsync(options.Store);
        Assert.Equal(3, (await bundle.Revisions.ListRefsAsync(options.Scope)).Count(r => r.Count > 0 && r.State == ChunkRefState.Active));
        Assert.Equal(3, await bundle.Vectors.CountAsync(options.Scope));
    }

    [Fact]
    public async Task Several_workers_embed_every_document_in_one_scope()
    {
        const int workers = 3;
        const int operations = 12;
        WorkerCommandOptions? last = null;
        for (var worker = 0; worker < workers; worker++)
        {
            var options = Options(operations, 0, null, 0, workerCount: workers, workerIndex: worker);
            last = options;
            var run = await RunAsync(options);
            Assert.Equal(0, run.Code);
            for (var operation = 0; operation < operations; operation++)
            {
                Assert.Contains(
                    "chaos-op worker=" + worker.ToString(CultureInfo.InvariantCulture)
                    + " operation=" + operation.ToString(CultureInfo.InvariantCulture)
                    + " status=Applied embedded=1",
                    run.Output,
                    StringComparison.Ordinal);
            }
        }

        await using var bundle = await ChaosStoreFactory.CreateAsync(last!.Store);
        Assert.Equal(workers * operations, await bundle.Vectors.CountAsync(last.Scope));
        Assert.Equal(workers * operations, (await bundle.Revisions.ListRefsAsync(last.Scope)).Count(r => r.Count > 0 && r.State == ChunkRefState.Active));
        await AssertBijectionAsync(last);
    }

    [Fact]
    public async Task Faults_are_reported_as_fired_then_skipped_on_replay()
    {
        var options = Options(8, 0, [FaultKind.DelayAfterUpsert, FaultKind.DelayBeforeUpsert], 0);
        options = options with { Schedule = options.Schedule with { Seed = SeedWithDelay(options.Schedule) } };
        var first = await RunAsync(options);
        Assert.Equal(0, first.Code);
        Assert.Contains("status=fired", first.Output, StringComparison.Ordinal);

        var second = await RunAsync(options);
        Assert.Equal(0, second.Code);
        Assert.Contains("status=skipped", second.Output, StringComparison.Ordinal);
        Assert.DoesNotContain("status=fired", second.Output, StringComparison.Ordinal);
        Assert.Contains("chaos-op worker=0 operation=0 status=Unchanged", second.Output, StringComparison.Ordinal);
        await AssertBijectionAsync(options);
    }

    [Fact]
    public async Task Resume_starts_at_the_given_operation_and_does_not_rerun_earlier_kills()
    {
        var options = Options(3, 1, [FaultKind.KillAfterCommit], 1);
        options = options with { Schedule = options.Schedule with { Seed = SeedWithKillOn(options.Schedule, 0) } };
        var run = await RunAsync(options, () => Task.CompletedTask);
        Assert.Equal(0, run.Code);
        Assert.DoesNotContain("chaos-kill", run.Output, StringComparison.Ordinal);
        Assert.DoesNotContain("operation=0", run.Output, StringComparison.Ordinal);
        Assert.Contains("chaos-worker done worker=0 completed=2", run.Output, StringComparison.Ordinal);
        await using var bundle = await ChaosStoreFactory.CreateAsync(options.Store);
        Assert.Null(await bundle.Revisions.GetAsync(options.Scope, WorkerDocuments.Id(0, 0)));
        Assert.NotNull(await bundle.Revisions.GetAsync(options.Scope, WorkerDocuments.Id(0, 1)));
        await AssertBijectionAsync(options);
    }

    [Fact]
    public async Task KillAfterCommit_writes_the_kill_line_after_commit_and_does_not_hang()
    {
        var options = Options(1, 1, [FaultKind.KillAfterCommit], 0);
        var committed = false;
        var run = await RunAsync(options, async () =>
        {
            await using var bundle = await ChaosStoreFactory.CreateAsync(options.Store);
            committed = await bundle.Revisions.GetAsync(options.Scope, WorkerDocuments.Id(0, 0)) is not null;
        });

        Assert.True(committed);
        Assert.Equal(0, run.Code);
        Assert.Contains(KillPointVectorSink.FormatKillSignal(0, 0, FaultKind.KillAfterCommit), run.Output, StringComparison.Ordinal);
        await AssertBijectionAsync(options);
    }

    [Fact]
    public async Task Child_process_kill_after_upsert_leaves_the_vector_and_the_uncommitted_claim()
    {
        Assert.True(File.Exists(ChaosAssemblyPath), ChaosAssemblyPath);
        var options = Options(1, 1, [FaultKind.KillAfterUpsert], 0);
        await using var supervisor = new WorkerSupervisor();
        var worker = supervisor.Start(WorkerStartOptions.ForChaosBinary(
            ChaosAssemblyPath,
            WorkerArguments.ToArguments(options),
            new Dictionary<string, string> { [WorkerCommandOptions.DefaultConnectionEnvironmentVariable] = options.Store.ConnectionString }));

        var line = await worker.WaitForOutputLineAsync(text => KillPointVectorSink.TryParseKillSignal(text, out _), Wait, CancellationToken.None);
        Assert.True(KillPointVectorSink.TryParseKillSignal(line, out var signal));
        Assert.Equal(new KillSignal(0, 0, FaultKind.KillAfterUpsert), signal);
        await worker.KillAsync(CancellationToken.None);
        Assert.True((await worker.WaitForExitAsync(Wait, CancellationToken.None)).WasKilled);

        await using var bundle = await ChaosStoreFactory.CreateAsync(options.Store);
        Assert.Equal(1, await bundle.Vectors.CountAsync(options.Scope));
        Assert.Empty(await bundle.Revisions.ListRefsAsync(options.Scope));
        Assert.Single(await bundle.Fingerprints.ListExpiredClaimsAsync(options.Scope, DateTimeOffset.MaxValue, 16));
        var report = await new InvariantChecker([new BijectionCheck()]).RunAsync(new InvariantContext
        {
            Scope = options.Scope, Store = bundle.Revisions, Vectors = bundle.Vectors, Fingerprints = bundle.Fingerprints,
        });
        Assert.False(report.Passed);
        Assert.Contains(report.Violations, v => v.Code is "orphan-vector" or "lingering-claim");
    }

    [Fact]
    public async Task Failure_output_names_the_operation_and_redacts_the_connection_string()
    {
        var options = Options(1, 0, null, 0);
        options = options with { Store = options.Store with { VectorDbPath = _directory } };
        var run = await RunAsync(options);
        Assert.NotEqual(0, run.Code);
        Assert.Contains("Worker failed", run.Error, StringComparison.Ordinal);
        Assert.DoesNotContain(options.Store.ConnectionString, run.Error, StringComparison.Ordinal);
    }

    public void Dispose()
    {
        if (Directory.Exists(_directory)) Directory.Delete(_directory, recursive: true);
    }

    private WorkerCommandOptions SampleOptions() => Options(4, 1, [FaultKind.DelayAfterUpsert, FaultKind.KillAfterCommit], 1, 5);

    private string[] SampleFlags() => WorkerArguments.ToArguments(SampleOptions());

    private WorkerCommandOptions Options(int operations, int kills, FaultKind[]? allowed, int start, int maxDelayMs = 0, int workerCount = 1, int workerIndex = 0) => new()
    {
        Store = new ChaosStoreConfig
        {
            Backend = ChaosStoreBackend.Sqlite,
            ConnectionString = Path.Combine(_directory, "store.db"),
            VectorDbPath = Path.Combine(_directory, "vectors.db"),
            ClaimLeaseDuration = TimeSpan.FromSeconds(5),
        },
        WorkerIndex = workerIndex,
        Schedule = new FaultScheduleOptions
        {
            Seed = 7, WorkerCount = workerCount, OperationsPerWorker = operations, KillCount = kills, MaxDelayMs = maxDelayMs, AllowedKinds = allowed,
        },
        StartOperation = start,
        Scope = WorkerDocuments.DefaultScope,
        ConnectionEnvironmentVariable = WorkerCommandOptions.DefaultConnectionEnvironmentVariable,
    };

    private async Task<(int Code, string Output, string Error)> RunAsync(WorkerCommandOptions options, Func<Task>? park = null)
    {
        using var output = new StringWriter();
        using var error = new StringWriter();
        var runtime = new WorkerRuntime { DelayAsync = (_, _) => Task.CompletedTask, ParkAsync = park };
        var code = await WorkerCommand.RunAsync(options, output, error, runtime).WaitAsync(Wait);
        return (code, output.ToString(), error.ToString());
    }

    private async Task AssertBijectionAsync(WorkerCommandOptions options)
    {
        await using var bundle = await ChaosStoreFactory.CreateAsync(options.Store);
        var report = await new InvariantChecker(new IInvariantCheck[] { new BijectionCheck() }).RunAsync(new InvariantContext
        {
            Scope = options.Scope, Store = bundle.Revisions, Vectors = bundle.Vectors, Fingerprints = bundle.Fingerprints,
        });
        Assert.True(report.Passed, report.ToSummary());
    }

    private static int SeedWithDelay(FaultScheduleOptions schedule)
    {
        for (var seed = 0; seed < 1000; seed++)
        {
            if (FaultSchedule.Generate(schedule with { Seed = seed }).Faults.Count > 0) return seed;
        }

        throw new InvalidOperationException("No seed produced a delay.");
    }

    private static int SeedWithKillOn(FaultScheduleOptions schedule, int operation)
    {
        for (var seed = 0; seed < 1000; seed++)
        {
            if (FaultSchedule.Generate(schedule with { Seed = seed }).TryGetFault(0, operation, out var fault) && fault.Kind == FaultKind.KillAfterCommit)
            {
                return seed;
            }
        }

        throw new InvalidOperationException("No seed produced KillAfterCommit on operation " + operation.ToString(CultureInfo.InvariantCulture) + ".");
    }

    private static int IndexOf(string[] args, string flag) => Array.IndexOf(args, flag);

    private static (int Code, string Output, string Error) RunProgram(params string[] args)
    {
        using var output = new StringWriter();
        using var error = new StringWriter();
        return (Program.Run(args, output, error), output.ToString(), error.ToString());
    }
}
