using System.Globalization;

namespace Rechunk.Chaos.Tests;

public sealed class ErasureWorkloadTests : IDisposable
{
    private static readonly TimeSpan Wait = TimeSpan.FromSeconds(20);
    private static readonly byte[] WrappingKey = Enumerable.Repeat((byte)5, 32).ToArray();
    private readonly string _directory = Path.Combine(Path.GetTempPath(), "rechunk-chaos-erase-worker-" + Guid.NewGuid().ToString("N"));

    public ErasureWorkloadTests() => Directory.CreateDirectory(_directory);

    [Fact]
    public async Task Erase_worker_plans_resumes_and_signs_a_receipt()
    {
        var options = EraseOptions(kills: 0, allowed: null);
        await SeedAsync(options.Store);
        var run = await RunAsync(options);
        Assert.Equal(0, run.Code);
        Assert.Contains("chaos-worker done worker=0 completed=3", run.Output, StringComparison.Ordinal);

        await using var bundle = await ChaosStoreFactory.CreateAsync(options.Store);
        Assert.Empty(await bundle.Plans.ListIncompleteAsync(options.Scope));
        var key = await bundle.Keys!.GetRequiredAsync(options.Scope);
        var keyed = SubjectIds.TryKey(ErasureSubjects.Target.Kind, ErasureSubjects.Target.Value, key)!.Value;
        Assert.Equal(0, await bundle.Subjects.CountAsync(options.Scope, keyed));
        var other = SubjectIds.TryKey(ErasureSubjects.Other.Kind, ErasureSubjects.Other.Value, key)!.Value;
        Assert.Equal(1, await bundle.Subjects.CountAsync(options.Scope, other));
    }

    [Fact]
    public async Task Kill_after_plan_leaves_a_freeze_and_no_receipt()
    {
        var options = EraseOptions(kills: 1, allowed: [FaultKind.KillAfterCommit], seed: SeedFor(0, FaultKind.KillAfterCommit));
        await SeedAsync(options.Store);
        var parked = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var runTask = RunAsync(options, () => parked.Task);
        await WaitForPlanAsync(options);

        await using (var bundle = await ChaosStoreFactory.CreateAsync(options.Store))
        {
            var pending = Assert.Single(await bundle.Plans.ListIncompleteAsync(options.Scope));
            Assert.False(pending.ReceiptReady);
            Assert.Null(pending.Signature);
            var key = await bundle.Keys!.GetRequiredAsync(options.Scope);
            var keyed = SubjectIds.TryKey(ErasureSubjects.Target.Kind, ErasureSubjects.Target.Value, key)!.Value;
            Assert.True(await bundle.Plans.IsSubjectFrozenAsync(options.Scope, keyed.Id));
            Assert.True(await bundle.Subjects.CountAsync(options.Scope, keyed) > 0);
            Assert.True(await bundle.Vectors.CountAsync(options.Scope) >= 2);
        }

        parked.SetResult();
        var run = await runTask;
        Assert.Equal(0, run.Code);
    }

    [Fact]
    public async Task Frozen_ingest_is_blocked_and_resume_finishes_the_same_plan()
    {
        var store = Store();
        await SeedAsync(store);
        await using (var bundle = await ChaosStoreFactory.CreateAsync(store))
        {
            var pipeline = ErasureWorkload.BuildPipeline(bundle);
            var tracker = ErasureWorkload.BuildTracker(bundle, pipeline);
            var plan = await tracker.PlanErasureAsync(
                new ErasureRequest(WorkerDocuments.DefaultScope, ErasureTargetKind.Subject, "ticket chaos-erase", "chaos", Subject: ErasureSubjects.Target, BatchSize: 1));
            var frozen = FrozenOptions(store);
            var blocked = await RunAsync(frozen);
            Assert.Equal(0, blocked.Code);
            Assert.Contains("status=Blocked", blocked.Output, StringComparison.Ordinal);
            Assert.Null(await bundle.Revisions.GetAsync(WorkerDocuments.DefaultScope, new DocumentId(ErasureSubjects.FrozenDocument)));

            await tracker.ResumeErasureAsync(WorkerDocuments.DefaultScope, plan.Id, bundle.Vectors);
            var first = await tracker.ConfirmErasureAsync(WorkerDocuments.DefaultScope, plan.Id);
            var second = await tracker.ConfirmErasureAsync(WorkerDocuments.DefaultScope, plan.Id);
            Assert.Equal(first.Receipt!.Id, second.Receipt!.Id);
            Assert.Equal(first.Receipt.Signature, second.Receipt.Signature);
            Assert.True(await ErasureReceipts.VerifyAsync(bundle.Keys!, first.Receipt));
        }
    }

    [Fact]
    public void Erase_arguments_emit_the_workload_and_wrapping_key_env_name_only()
    {
        var options = EraseOptions(0, null);
        var args = WorkerArguments.ToArguments(options);
        Assert.Contains("--workload", args);
        Assert.Contains(WorkerWorkloads.Erase, args);
        Assert.Contains("--wrapping-key-env", args);
        Assert.DoesNotContain(Convert.ToHexString(WrappingKey), args);
        var parsed = WorkerArguments.Parse(args, name =>
            name == WorkerCommandOptions.DefaultConnectionEnvironmentVariable ? options.Store.ConnectionString
            : name == ChaosStoreConfig.DefaultWrappingKeyEnvironmentVariable ? Convert.ToHexString(WrappingKey)
            : null);
        Assert.Equal(WorkerWorkloads.Erase, parsed.Workload);
        Assert.Equal(WrappingKey, parsed.Store.WrappingKey);
    }

    [Fact]
    public void Erase_rejects_a_missing_wrapping_key_before_opening_stores()
    {
        var options = EraseOptions(0, null) with { Store = Store() with { WrappingKey = null } };
        var error = Assert.Throws<ArgumentException>(() => WorkerArguments.Validate(options));
        Assert.Contains("wrapping key", error.Message, StringComparison.Ordinal);
        Assert.False(File.Exists(Path.Combine(_directory, "store.db")));
    }

    public void Dispose()
    {
        if (Directory.Exists(_directory))
        {
            Directory.Delete(_directory, recursive: true);
        }
    }

    private async Task SeedAsync(ChaosStoreConfig store)
    {
        await using var bundle = await ChaosStoreFactory.CreateAsync(store);
        await bundle.EnsureScopeKeyAsync(WorkerDocuments.DefaultScope);
        var tracker = ErasureWorkload.BuildTracker(bundle, ErasureWorkload.BuildPipeline(bundle));
        var embedder = new HashEmbedder();
        for (var i = 0; i < 2; i++)
        {
            var applied = await tracker.ReviseAsync(
                ErasureSubjects.TargetDocument(i), WorkerDocuments.DefaultScope, ErasureSubjects.TargetChunks(i), embedder, bundle.Vectors, "seed");
            Assert.Equal(RevisionStatus.Applied, applied.Status);
        }

        var other = await tracker.ReviseAsync(
            new DocumentId(ErasureSubjects.OtherDocument), WorkerDocuments.DefaultScope, ErasureSubjects.OtherChunks(), embedder, bundle.Vectors, "seed");
        Assert.Equal(RevisionStatus.Applied, other.Status);
    }

    private ChaosStoreConfig Store() => new()
    {
        Backend = ChaosStoreBackend.Sqlite,
        ConnectionString = Path.Combine(_directory, "store.db"),
        VectorDbPath = Path.Combine(_directory, "vectors.db"),
        WrappingKey = WrappingKey.ToArray(),
        ClaimLeaseDuration = TimeSpan.FromSeconds(2),
    };

    private WorkerCommandOptions EraseOptions(int kills, FaultKind[]? allowed, int seed = 3) => new()
    {
        Store = Store(),
        WorkerIndex = 0,
        Schedule = new FaultScheduleOptions
        {
            Seed = seed,
            WorkerCount = 1,
            OperationsPerWorker = ErasureWorkload.OperationCount,
            KillCount = kills,
            AllowedKinds = allowed,
        },
        Scope = WorkerDocuments.DefaultScope,
        Workload = WorkerWorkloads.Erase,
        WrappingKeyEnvironmentVariable = ChaosStoreConfig.DefaultWrappingKeyEnvironmentVariable,
    };

    private WorkerCommandOptions FrozenOptions(ChaosStoreConfig store) => new()
    {
        Store = store,
        WorkerIndex = 0,
        Schedule = new FaultScheduleOptions { WorkerCount = 1, OperationsPerWorker = 1 },
        Scope = WorkerDocuments.DefaultScope,
        Workload = WorkerWorkloads.IngestFrozen,
        WrappingKeyEnvironmentVariable = ChaosStoreConfig.DefaultWrappingKeyEnvironmentVariable,
    };

    private static async Task<(int Code, string Output, string Error)> RunAsync(WorkerCommandOptions options, Func<Task>? park = null)
    {
        using var output = new StringWriter();
        using var error = new StringWriter();
        var runtime = new WorkerRuntime { ParkAsync = park };
        var code = await WorkerCommand.RunAsync(options, output, error, runtime).WaitAsync(Wait);
        return (code, output.ToString(), error.ToString());
    }

    private async Task WaitForPlanAsync(WorkerCommandOptions options)
    {
        var deadline = DateTime.UtcNow + Wait;
        while (DateTime.UtcNow < deadline)
        {
            await using var bundle = await ChaosStoreFactory.CreateAsync(options.Store);
            var pending = await bundle.Plans.ListIncompleteAsync(options.Scope);
            if (pending.Count > 0)
            {
                return;
            }

            await Task.Delay(20);
        }

        throw new TimeoutException("The erase worker did not freeze the subject.");
    }

    private static int SeedFor(int operation, FaultKind kind)
    {
        var schedule = new FaultScheduleOptions
        {
            WorkerCount = 1,
            OperationsPerWorker = ErasureWorkload.OperationCount,
            KillCount = 1,
            AllowedKinds = [kind],
        };
        for (var seed = 0; seed < 1000; seed++)
        {
            if (FaultSchedule.Generate(schedule with { Seed = seed }).TryGetFault(0, operation, out var fault) && fault.Kind == kind)
            {
                return seed;
            }
        }

        throw new InvalidOperationException("No seed placed " + kind + " on operation " + operation.ToString(CultureInfo.InvariantCulture) + ".");
    }
}
