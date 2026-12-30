using System.Globalization;

namespace Rechunk.Chaos;

/// <summary>Store, seed, and cluster sizes for one near-duplicate race.</summary>
public sealed record NearDuplicateRaceOptions
{
    public required ChaosStoreConfig Store { get; init; }
    public int Seed { get; init; }
    public required int WorkerCount { get; init; }
    public required int ClusterCount { get; init; }
    public double MinHashThreshold { get; init; } = NearDuplicateWorkload.MinHashThreshold;
    public int SimHashMaxHammingDistance { get; init; } = NearDuplicateWorkload.SimHashMaxHammingDistance;
    public string Scope { get; init; } = WorkerDocuments.DefaultScope;
    public TimeSpan WorkerTimeout { get; init; } = TimeSpan.FromSeconds(30);
}

/// <summary>The stored chunk that won one cluster, and the variant that wrote it.</summary>
public readonly record struct NearDuplicateRaceWinner(int Cluster, int Variant, string ChunkId);

/// <summary>Threshold, winners, retries, and the invariant report from one race.</summary>
public sealed record NearDuplicateRaceResult(
    int Seed,
    double MinHashThreshold,
    int SimHashMaxHammingDistance,
    int ClusterCount,
    int VariantCount,
    IReadOnlyList<NearDuplicateRaceWinner> Winners,
    int Retries,
    InvariantReport Invariants,
    TimeSpan Duration);

/// <summary>
/// Runs real processes that ingest different near-duplicate variants of the same clusters at the
/// same time. The claim holds only when each cluster stores one chunk and unrelated clusters stay apart.
/// Relies on the 0.5.0 commit-time near-duplicate check: concurrent variants may both embed, then
/// one commit wins and the others alias to that winner.
/// </summary>
public static class NearDuplicateRaceScenario
{
    /// <summary>Runs the scenario. Throws when inputs can not prove the claim or a check fails.</summary>
    public static async Task<NearDuplicateRaceResult> RunAsync(NearDuplicateRaceOptions options, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(options);
        ArgumentNullException.ThrowIfNull(options.Store);
        options.Store.Validate();
        if (options.WorkerCount < 2)
        {
            throw new ArgumentOutOfRangeException(nameof(options), "WorkerCount has to be at least 2 so the race is concurrent.");
        }

        if (options.ClusterCount < 2)
        {
            throw new ArgumentOutOfRangeException(nameof(options), "ClusterCount has to be at least 2 so unrelated clusters can stay apart.");
        }

        if (options.WorkerCount > NearDuplicateWorkload.MaxVariants)
        {
            throw new ArgumentOutOfRangeException(nameof(options), "WorkerCount can not exceed " + NearDuplicateWorkload.MaxVariants + ".");
        }

        if (options.MinHashThreshold != NearDuplicateWorkload.MinHashThreshold
            || options.SimHashMaxHammingDistance != NearDuplicateWorkload.SimHashMaxHammingDistance)
        {
            throw new ArgumentOutOfRangeException(
                nameof(options),
                "The race uses MinHash threshold "
                    + NearDuplicateWorkload.MinHashThreshold.ToString(CultureInfo.InvariantCulture)
                    + " and SimHash distance "
                    + NearDuplicateWorkload.SimHashMaxHammingDistance.ToString(CultureInfo.InvariantCulture)
                    + ".");
        }

        if (options.WorkerTimeout <= TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(options), "WorkerTimeout has to be positive.");
        }

        if (string.IsNullOrWhiteSpace(options.Scope))
        {
            throw new ArgumentException("Scope can not be blank.", nameof(options));
        }

        await NearDuplicateWorkload.EnsureClustersProveTheClaimAsync(
            options.Seed, options.ClusterCount, options.WorkerCount, ct).ConfigureAwait(false);

        var barrier = NearDuplicateWorkload.BarrierDirectory(options.Store.VectorDbPath);
        if (Directory.Exists(barrier))
        {
            Directory.Delete(barrier, recursive: true);
        }

        Directory.CreateDirectory(barrier);
        var clock = System.Diagnostics.Stopwatch.StartNew();
        await using var bundle = await ChaosStoreFactory.CreateAsync(options.Store, ct).ConfigureAwait(false);
        var store = options.Store with { KeyPrefix = bundle.KeyPrefix };
        var workers = await ChaosWorkerRun.RunAsync(
            new ChaosWorkerRunOptions
            {
                Store = store,
                Schedule = new FaultScheduleOptions
                {
                    Seed = options.Seed,
                    WorkerCount = options.WorkerCount,
                    OperationsPerWorker = options.ClusterCount,
                    KillCount = 0,
                },
                Scope = options.Scope,
                Timeout = options.WorkerTimeout,
                Workload = WorkerWorkloads.NearDuplicates,
            },
            ct).ConfigureAwait(false);

        if (workers.KillsFired != 0 || workers.OperationsCompleted != options.WorkerCount * options.ClusterCount)
        {
            throw new InvalidOperationException("Every worker has to finish every cluster with no kills.");
        }

        var retries = ReadRetries(barrier, options.WorkerCount);
        var winners = await ReadWinnersAsync(bundle, options, ct).ConfigureAwait(false);
        var vectors = await bundle.Vectors.CountAsync(options.Scope, ct).ConfigureAwait(false);
        if (vectors != options.ClusterCount)
        {
            throw new InvalidOperationException(
                "Stored vectors have to equal the cluster count. Found " + vectors.ToString(CultureInfo.InvariantCulture) + ".");
        }

        var report = await new InvariantChecker([new BijectionCheck()]).RunAsync(
            new InvariantContext
            {
                Scope = options.Scope,
                Store = bundle.Revisions,
                Vectors = bundle.Vectors,
                Fingerprints = bundle.Fingerprints,
            },
            ct).ConfigureAwait(false);
        if (!report.Passed)
        {
            throw new InvalidOperationException(report.ToSummary());
        }

        clock.Stop();
        return new NearDuplicateRaceResult(
            options.Seed,
            options.MinHashThreshold,
            options.SimHashMaxHammingDistance,
            options.ClusterCount,
            options.WorkerCount,
            winners,
            retries,
            report,
            clock.Elapsed);
    }

    private static int ReadRetries(string barrier, int workers)
    {
        var retries = 0;
        for (var worker = 0; worker < workers; worker++)
        {
            var path = Path.Combine(barrier, "retries-" + worker.ToString(CultureInfo.InvariantCulture));
            if (!File.Exists(path))
            {
                throw new InvalidOperationException("Worker " + worker.ToString(CultureInfo.InvariantCulture) + " did not write a retry count.");
            }

            var text = File.ReadAllText(path).Trim();
            if (!int.TryParse(text, NumberStyles.None, CultureInfo.InvariantCulture, out var count) || count < 0)
            {
                throw new InvalidOperationException("Worker " + worker.ToString(CultureInfo.InvariantCulture) + " wrote an invalid retry count.");
            }

            retries += count;
        }

        return retries;
    }

    private static async Task<IReadOnlyList<NearDuplicateRaceWinner>> ReadWinnersAsync(
        ChaosStoreBundle bundle, NearDuplicateRaceOptions options, CancellationToken ct)
    {
        var winners = new List<NearDuplicateRaceWinner>(options.ClusterCount);
        var seen = new HashSet<string>(StringComparer.Ordinal);
        for (var cluster = 0; cluster < options.ClusterCount; cluster++)
        {
            ct.ThrowIfCancellationRequested();
            NearDuplicateRaceWinner? winner = null;
            string? target = null;
            for (var variant = 0; variant < options.WorkerCount; variant++)
            {
                var document = NearDuplicateWorkload.Id(cluster, variant);
                var manifest = await bundle.Revisions.GetAsync(options.Scope, document, ct).ConfigureAwait(false);
                if (manifest is null || manifest.IsDeleted)
                {
                    throw new InvalidOperationException("Document " + document.Value + " is not committed.");
                }

                var entry = AssertSingle(manifest);
                target ??= entry.Target.Value;
                if (!string.Equals(target, entry.Target.Value, StringComparison.Ordinal))
                {
                    throw new InvalidOperationException("Cluster " + cluster.ToString(CultureInfo.InvariantCulture) + " stored more than one winner.");
                }

                if (entry.Id == entry.Target)
                {
                    if (winner is not null)
                    {
                        throw new InvalidOperationException("Cluster " + cluster.ToString(CultureInfo.InvariantCulture) + " has two stored variants.");
                    }

                    winner = new NearDuplicateRaceWinner(cluster, variant, entry.Target.Value);
                }
            }

            if (winner is null)
            {
                throw new InvalidOperationException("Cluster " + cluster.ToString(CultureInfo.InvariantCulture) + " has no stored winner.");
            }

            if (!seen.Add(winner.Value.ChunkId))
            {
                throw new InvalidOperationException("Two clusters share winner " + winner.Value.ChunkId + ".");
            }

            winners.Add(winner.Value);
        }

        return winners;
    }

    private static ManifestEntry AssertSingle(DocumentManifest manifest)
    {
        if (manifest.Entries.Count != 1)
        {
            throw new InvalidOperationException("Document " + manifest.Document.Value + " does not have exactly one chunk.");
        }

        return manifest.Entries[0];
    }
}
