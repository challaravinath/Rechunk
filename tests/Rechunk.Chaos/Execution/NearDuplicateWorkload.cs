using System.Globalization;
using System.Security.Cryptography;
using System.Text;

namespace Rechunk.Chaos;

/// <summary>
/// Concurrent near-duplicate ingest. Each worker owns one variant of every cluster, waits at a
/// per-cluster barrier, and retries a bounded number of times when an in-flight claim leaves the
/// revision incomplete. The similarity threshold is the library default, set here on purpose.
/// </summary>
public static class NearDuplicateWorkload
{
    public const double MinHashThreshold = 0.85;
    public const int SimHashMaxHammingDistance = 3;
    public const int MaxVariants = 16;
    public const int MaxIncompleteRetries = 40;
    public const int WordCount = 300;

    private static readonly string[] Syllables =
    [
        "ba", "ko", "ri", "lu", "me", "sa", "to", "ne", "vi", "do", "pa", "re", "ga", "shi", "mo", "ta",
    ];

    /// <summary>Document id for one cluster variant. Distinct across clusters and variants.</summary>
    public static DocumentId Id(int cluster, int variant) =>
        new("near-c" + cluster.ToString(CultureInfo.InvariantCulture) + "-v" + variant.ToString(CultureInfo.InvariantCulture));

    /// <summary>Folder beside the vector database where workers meet and write retry counts.</summary>
    public static string BarrierDirectory(string vectorDbPath)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(vectorDbPath);
        var directory = Path.GetDirectoryName(Path.GetFullPath(vectorDbPath));
        return Path.Combine(string.IsNullOrEmpty(directory) ? "." : directory, "near-dup-barrier");
    }

    /// <summary>
    /// One chunk of synthetic words. Variant 0 is the cluster base. Later variants swap one ordinary
    /// word for another ordinary word, so the texts are not exact copies and the number, negation,
    /// and identifier guards do not keep them apart.
    /// </summary>
    public static IReadOnlyList<ChunkInput> Chunks(int seed, int cluster, int variant)
    {
        if (cluster < 0)
        {
            throw new ArgumentOutOfRangeException(nameof(cluster), "cluster can not be negative.");
        }

        if ((uint)variant >= MaxVariants)
        {
            throw new ArgumentOutOfRangeException(nameof(variant), "variant has to be in [0, " + MaxVariants + ").");
        }

        var words = new string[WordCount];
        for (var i = 0; i < WordCount; i++)
        {
            words[i] = Word(seed, cluster, i);
        }

        if (variant > 0)
        {
            words[WordCount / 2] = "zqv" + (char)('a' + variant);
        }

        return new[] { new ChunkInput(0, string.Join(' ', words)) };
    }

    /// <summary>
    /// Checks that the generated clusters can prove the race claim at the explicit threshold:
    /// variants of one cluster merge, and different clusters do not.
    /// </summary>
    public static async Task EnsureClustersProveTheClaimAsync(
        int seed, int clusterCount, int variantCount, CancellationToken ct = default)
    {
        if (clusterCount < 2)
        {
            throw new ArgumentOutOfRangeException(nameof(clusterCount), "Need at least two clusters so unrelated texts can stay apart.");
        }

        if (variantCount < 2 || variantCount > MaxVariants)
        {
            throw new ArgumentOutOfRangeException(nameof(variantCount), "Need between 2 and " + MaxVariants + " variants.");
        }

        var pipeline = CreatePipeline(store: null, lease: TimeSpan.FromSeconds(5));
        for (var cluster = 0; cluster < clusterCount; cluster++)
        {
            ct.ThrowIfCancellationRequested();
            var first = Chunks(seed, cluster, 0)[0].Text;
            var stored = await pipeline.DeduplicateAsync("near-dup-check", [new ChunkInput(0, first)], ct).ConfigureAwait(false);
            if (stored.Decisions[0].Outcome != DedupOutcome.Unique)
            {
                throw new InvalidOperationException("Cluster " + cluster + " base text was not unique.");
            }

            for (var variant = 1; variant < variantCount; variant++)
            {
                var text = Chunks(seed, cluster, variant)[0].Text;
                if (string.Equals(text, first, StringComparison.Ordinal))
                {
                    throw new InvalidOperationException("Cluster " + cluster + " variant " + variant + " is an exact copy.");
                }

                var report = await pipeline.DeduplicateAsync("near-dup-check", [new ChunkInput(0, text)], ct).ConfigureAwait(false);
                if (report.Decisions[0].Outcome == DedupOutcome.Unique)
                {
                    throw new InvalidOperationException(
                        "Cluster " + cluster + " variant " + variant + " is outside the similarity threshold or blocked by a guard.");
                }
            }
        }

        for (var cluster = 1; cluster < clusterCount; cluster++)
        {
            var other = await pipeline.DeduplicateAsync(
                "near-dup-other",
                [new ChunkInput(0, Chunks(seed, 0, 0)[0].Text), new ChunkInput(1, Chunks(seed, cluster, 0)[0].Text)],
                ct).ConfigureAwait(false);
            if (other.Decisions[1].Outcome != DedupOutcome.Unique)
            {
                throw new InvalidOperationException("Cluster " + cluster + " is too close to cluster 0.");
            }
        }
    }

    /// <summary>Runs this worker's variants. Incomplete revisions are retried and counted.</summary>
    public static async Task<int> RunAsync(WorkerCommandOptions options, TextWriter output, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(options);
        ArgumentNullException.ThrowIfNull(output);
        var clusters = options.Schedule.OperationsPerWorker;
        var variants = options.Schedule.WorkerCount;
        var seed = options.Schedule.Seed;
        var holder = "chaos-worker-" + options.WorkerIndex.ToString(CultureInfo.InvariantCulture);
        var barrier = BarrierDirectory(options.Store.VectorDbPath);
        Directory.CreateDirectory(barrier);
        await using var bundle = await ChaosStoreFactory.CreateAsync(options.Store, ct).ConfigureAwait(false);
        var pipeline = CreatePipeline(bundle.Fingerprints, bundle.ClaimLeaseDuration);
        var tracker = new RevisionTracker(pipeline, bundle.Revisions, new InMemoryDeadLetterStore(), bundle.Audit);
        var embedder = new HashEmbedder();
        var completed = 0;
        var retries = 0;
        Write(output, WorkerCommand.StartPrefix
            + " worker=" + options.WorkerIndex.ToString(CultureInfo.InvariantCulture)
            + " start=" + options.StartOperation.ToString(CultureInfo.InvariantCulture)
            + " operations=" + clusters.ToString(CultureInfo.InvariantCulture)
            + " workload=" + WorkerWorkloads.NearDuplicates
            + " threshold=" + MinHashThreshold.ToString(CultureInfo.InvariantCulture));

        for (var cluster = options.StartOperation; cluster < clusters; cluster++)
        {
            ct.ThrowIfCancellationRequested();
            await WaitAtBarrierAsync(barrier, cluster, options.WorkerIndex, variants, ct).ConfigureAwait(false);
            var result = await ReviseWithRetryAsync(
                tracker, options, cluster, embedder, bundle.Vectors, holder, ct).ConfigureAwait(false);
            retries += result.Retries;
            completed++;
            Write(output, WorkerCommand.OperationPrefix
                + " worker=" + options.WorkerIndex.ToString(CultureInfo.InvariantCulture)
                + " operation=" + cluster.ToString(CultureInfo.InvariantCulture)
                + " status=" + result.Status
                + " embedded=" + result.Embedded.ToString(CultureInfo.InvariantCulture)
                + " skipped=" + result.Skipped.ToString(CultureInfo.InvariantCulture));
        }

        await File.WriteAllTextAsync(
            Path.Combine(barrier, "retries-" + options.WorkerIndex.ToString(CultureInfo.InvariantCulture)),
            retries.ToString(CultureInfo.InvariantCulture),
            ct).ConfigureAwait(false);
        Write(output, WorkerCommand.DonePrefix
            + " worker=" + options.WorkerIndex.ToString(CultureInfo.InvariantCulture)
            + " completed=" + completed.ToString(CultureInfo.InvariantCulture)
            + " fired=0 skipped=0 retries=" + retries.ToString(CultureInfo.InvariantCulture));
        return 0;
    }

    internal static RechunkPipeline CreatePipeline(IFingerprintStore? store, TimeSpan lease)
    {
        var builder = RechunkPipeline.CreateBuilder()
            .UseSimHash(o => o.MaxHammingDistance = SimHashMaxHammingDistance)
            .UseMinHash(o => o.Threshold = MinHashThreshold)
            .Configure(o => o.Store.LeaseDuration = lease);
        if (store is not null)
        {
            builder.UseFingerprintStore(store);
        }

        return builder.Build();
    }

    private static async Task<(RevisionStatus Status, int Embedded, int Skipped, int Retries)> ReviseWithRetryAsync(
        RevisionTracker tracker,
        WorkerCommandOptions options,
        int cluster,
        HashEmbedder embedder,
        IVectorSink sink,
        string holder,
        CancellationToken ct)
    {
        var retries = 0;
        for (var attempt = 0; ; attempt++)
        {
            ct.ThrowIfCancellationRequested();
            var result = await tracker.ReviseAsync(
                Id(cluster, options.WorkerIndex),
                options.Scope,
                Chunks(options.Schedule.Seed, cluster, options.WorkerIndex),
                embedder,
                sink,
                holder,
                ct).ConfigureAwait(false);
            if (result.Status is RevisionStatus.Applied or RevisionStatus.Unchanged)
            {
                return (result.Status, result.Embedded, result.Skipped, retries);
            }

            if (result.Status == RevisionStatus.Incomplete && attempt < MaxIncompleteRetries)
            {
                retries++;
                await Task.Delay(25, ct).ConfigureAwait(false);
                continue;
            }

            throw new InvalidOperationException(
                "cluster " + cluster.ToString(CultureInfo.InvariantCulture)
                + " ended with status " + result.Status
                + " after " + retries.ToString(CultureInfo.InvariantCulture) + " retries.");
        }
    }

    // Each worker writes its own ready file, then waits until every worker has reached this cluster.
    private static async Task WaitAtBarrierAsync(
        string directory, int cluster, int workerIndex, int workerCount, CancellationToken ct)
    {
        var ready = Path.Combine(
            directory,
            "c" + cluster.ToString(CultureInfo.InvariantCulture) + "-w" + workerIndex.ToString(CultureInfo.InvariantCulture));
        await File.WriteAllTextAsync(ready, "ready", ct).ConfigureAwait(false);
        var deadline = DateTime.UtcNow + TimeSpan.FromSeconds(20);
        while (true)
        {
            ct.ThrowIfCancellationRequested();
            var present = 0;
            for (var worker = 0; worker < workerCount; worker++)
            {
                var path = Path.Combine(
                    directory,
                    "c" + cluster.ToString(CultureInfo.InvariantCulture) + "-w" + worker.ToString(CultureInfo.InvariantCulture));
                if (File.Exists(path))
                {
                    present++;
                }
            }

            if (present >= workerCount)
            {
                return;
            }

            if (DateTime.UtcNow >= deadline)
            {
                throw new TimeoutException("Workers did not meet at the cluster barrier.");
            }

            await Task.Delay(10, ct).ConfigureAwait(false);
        }
    }

    private static string Word(int seed, int cluster, int index)
    {
        var material = "near-dup-" + seed.ToString(CultureInfo.InvariantCulture)
            + "-" + cluster.ToString(CultureInfo.InvariantCulture)
            + "-" + index.ToString(CultureInfo.InvariantCulture);
        var hash = SHA256.HashData(Encoding.UTF8.GetBytes(material));
        return Syllables[hash[0] % Syllables.Length]
            + Syllables[hash[1] % Syllables.Length]
            + Syllables[hash[2] % Syllables.Length];
    }

    private static void Write(TextWriter output, string line)
    {
        output.WriteLine(line);
        output.Flush();
    }
}
