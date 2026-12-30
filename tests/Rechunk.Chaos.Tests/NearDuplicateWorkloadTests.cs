using System.Globalization;

namespace Rechunk.Chaos.Tests;

public sealed class NearDuplicateWorkloadTests : IDisposable
{
    private static readonly TimeSpan Wait = TimeSpan.FromSeconds(30);
    private static readonly string ChaosAssemblyPath = Path.Combine(AppContext.BaseDirectory, "Rechunk.Chaos.dll");
    private readonly string _directory = Path.Combine(Path.GetTempPath(), "rechunk-chaos-near-" + Guid.NewGuid().ToString("N"));

    public NearDuplicateWorkloadTests() => Directory.CreateDirectory(_directory);

    [Fact]
    public void Arguments_round_trip_the_near_duplicate_workload()
    {
        var options = Options(workerIndex: 1, workers: 2, clusters: 3) with { Workload = WorkerWorkloads.NearDuplicates };
        var args = WorkerArguments.ToArguments(options);
        Assert.Contains("--workload", args);
        Assert.Contains(WorkerWorkloads.NearDuplicates, args);
        var parsed = WorkerArguments.Parse(args, name =>
            name == WorkerCommandOptions.DefaultConnectionEnvironmentVariable ? options.Store.ConnectionString : null);
        Assert.Equal(WorkerWorkloads.NearDuplicates, parsed.Workload);
        Assert.Equal(options.Schedule.Seed, parsed.Schedule.Seed);
        Assert.Equal(options.WorkerIndex, parsed.WorkerIndex);
    }

    [Fact]
    public void Default_arguments_omit_the_workload_flag()
    {
        var args = WorkerArguments.ToArguments(Options(workerIndex: 0, workers: 1, clusters: 2));
        Assert.DoesNotContain("--workload", args);
        var parsed = WorkerArguments.Parse(args, _ => Path.Combine(_directory, "store.db"));
        Assert.Equal(WorkerWorkloads.Documents, parsed.Workload);
    }

    [Fact]
    public void Parse_rejects_a_near_duplicate_run_that_still_asks_for_kills()
    {
        var options = Options(workerIndex: 0, workers: 2, clusters: 2) with
        {
            Workload = WorkerWorkloads.NearDuplicates,
            Schedule = Options(0, 2, 2).Schedule with { KillCount = 1 },
        };
        var error = Assert.Throws<ArgumentException>(() => WorkerArguments.Validate(options));
        Assert.Contains("kills", error.Message, StringComparison.Ordinal);
    }

    [Fact]
    public async Task Generated_clusters_sit_inside_the_threshold_and_stay_apart()
    {
        await NearDuplicateWorkload.EnsureClustersProveTheClaimAsync(seed: 11, clusterCount: 3, variantCount: 3);
        var first = NearDuplicateWorkload.Chunks(11, 0, 0)[0].Text;
        var variant = NearDuplicateWorkload.Chunks(11, 0, 1)[0].Text;
        var other = NearDuplicateWorkload.Chunks(11, 1, 0)[0].Text;
        Assert.NotEqual(first, variant);
        Assert.NotEqual(first, other);
        Assert.Equal(NearDuplicateWorkload.WordCount, first.Split(' ').Length);
        Assert.DoesNotContain(" not ", " " + first + " ", StringComparison.Ordinal);
        Assert.DoesNotContain(first.Split(' '), word => word.Any(char.IsDigit));
    }

    [Fact]
    public async Task Two_in_process_workers_keep_one_chunk_per_cluster()
    {
        const int workers = 2;
        const int clusters = 2;
        await NearDuplicateWorkload.EnsureClustersProveTheClaimAsync(seed: 11, clusters, workers);
        var runs = Enumerable.Range(0, workers).Select(worker => RunAsync(Options(worker, workers, clusters))).ToArray();
        var results = await Task.WhenAll(runs).WaitAsync(Wait);
        Assert.All(results, result =>
        {
            Assert.Equal(0, result.Code);
            Assert.Equal(string.Empty, result.Error);
            Assert.Contains("workload=near-duplicates", result.Output, StringComparison.Ordinal);
            Assert.Contains("threshold=" + NearDuplicateWorkload.MinHashThreshold.ToString(CultureInfo.InvariantCulture), result.Output, StringComparison.Ordinal);
        });

        await AssertOneWinnerPerClusterAsync(Options(0, workers, clusters), clusters, workers);
    }

    [Fact]
    public async Task Child_processes_select_the_near_duplicate_workload()
    {
        Assert.True(File.Exists(ChaosAssemblyPath), ChaosAssemblyPath);
        const int workers = 2;
        const int clusters = 2;
        await using var supervisor = new WorkerSupervisor();
        var children = new SupervisedWorker[workers];
        for (var worker = 0; worker < workers; worker++)
        {
            var options = Options(worker, workers, clusters);
            children[worker] = supervisor.Start(WorkerStartOptions.ForChaosBinary(
                ChaosAssemblyPath,
                WorkerArguments.ToArguments(options),
                new Dictionary<string, string> { [WorkerCommandOptions.DefaultConnectionEnvironmentVariable] = options.Store.ConnectionString }));
        }

        for (var worker = 0; worker < workers; worker++)
        {
            var done = await children[worker].WaitForOutputLineAsync(
                line => line.StartsWith(WorkerCommand.DonePrefix + " ", StringComparison.Ordinal), Wait, CancellationToken.None);
            Assert.Contains("retries=", done, StringComparison.Ordinal);
            var exit = await children[worker].WaitForExitAsync(Wait, CancellationToken.None);
            Assert.Equal(0, exit.ExitCode);
            Assert.False(exit.WasKilled);
        }

        await AssertOneWinnerPerClusterAsync(Options(0, workers, clusters), clusters, workers);
    }

    public void Dispose()
    {
        if (Directory.Exists(_directory))
        {
            Directory.Delete(_directory, recursive: true);
        }
    }

    private WorkerCommandOptions Options(int workerIndex, int workers, int clusters) => new()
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
            Seed = 11,
            WorkerCount = workers,
            OperationsPerWorker = clusters,
            KillCount = 0,
        },
        Scope = WorkerDocuments.DefaultScope,
        ConnectionEnvironmentVariable = WorkerCommandOptions.DefaultConnectionEnvironmentVariable,
        Workload = workers > 1 ? WorkerWorkloads.NearDuplicates : WorkerWorkloads.Documents,
    };

    private async Task<(int Code, string Output, string Error)> RunAsync(WorkerCommandOptions options)
    {
        using var output = new StringWriter();
        using var error = new StringWriter();
        var code = await WorkerCommand.RunAsync(options, output, error).WaitAsync(Wait);
        return (code, output.ToString(), error.ToString());
    }

    private async Task AssertOneWinnerPerClusterAsync(WorkerCommandOptions options, int clusters, int variants)
    {
        await using var bundle = await ChaosStoreFactory.CreateAsync(options.Store);
        Assert.Equal(clusters, await bundle.Vectors.CountAsync(options.Scope));
        var winners = new HashSet<string>(StringComparer.Ordinal);
        for (var cluster = 0; cluster < clusters; cluster++)
        {
            string? winner = null;
            for (var variant = 0; variant < variants; variant++)
            {
                var manifest = await bundle.Revisions.GetAsync(options.Scope, NearDuplicateWorkload.Id(cluster, variant));
                Assert.NotNull(manifest);
                Assert.False(manifest.IsDeleted);
                var target = Assert.Single(manifest.Entries).Target.Value;
                winner ??= target;
                Assert.Equal(winner, target);
            }

            Assert.True(winners.Add(winner!));
        }
    }
}
