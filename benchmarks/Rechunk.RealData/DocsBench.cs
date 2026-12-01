using System.Diagnostics;
using System.Globalization;

namespace Rechunk.RealData;

public static class DocsBench
{
    public static async Task RunAsync()
    {
        Console.WriteLine("## docs");
        BenchStore.PrintMachine();
        await DataCache.EnsureDocsAsync();
        var oldRoot = Path.Combine(Pins.CacheRoot, "docs-old", "docs");
        var newRoot = Path.Combine(Pins.CacheRoot, "docs-new", "docs");
        var shared = SampleShared(oldRoot, newRoot);
        Console.WriteLine("old commit: " + Pins.DocsOldCommit + " (" + Pins.DocsOldDate + ")");
        Console.WriteLine("new commit: " + Pins.DocsNewCommit + " (" + Pins.DocsNewDate + ")");
        Console.WriteLine("files in both trees, sampled: " + shared.Count.ToString(CultureInfo.InvariantCulture) + " seed " + Pins.DocsSampleSeed.ToString(CultureInfo.InvariantCulture));

        var oldChunks = Load(oldRoot, shared);
        var newChunks = Load(newRoot, shared);
        Console.WriteLine("chunks at old commit: " + oldChunks.Count.ToString(CultureInfo.InvariantCulture));
        Console.WriteLine("chunks at new commit: " + newChunks.Count.ToString(CultureInfo.InvariantCulture));
        Console.WriteLine();

        Console.WriteLine("Before Rechunk, every chunk of the old commit would be embedded. The counter below only receives the text. It is not a model.");
        var before = await CountEmbedAsync(oldChunks.Select(c => c.Text).ToList());
        Console.WriteLine("before chunks sent: " + before.Chunks.ToString(CultureInfo.InvariantCulture) + " calls " + before.Calls.ToString(CultureInfo.InvariantCulture) + " ms " + before.Milliseconds.ToString(CultureInfo.InvariantCulture));
        Console.WriteLine();

        var memory = await Program.MeasureAsync(oldChunks, 3, 0.85, null, countExactText: false);
        PrintRow("in memory", memory.Stats);

        await RunBackend("sqlite", () => BenchStore.OpenSqlite("docs-backend", keyed: false), oldChunks);
        var redis = BenchStore.TryOpenRedis("docs-backend");
        if (redis is not null)
        {
            await using (redis)
            {
                await PrintStore("redis", redis, oldChunks);
            }
        }

        var sql = BenchStore.TryOpenSqlServer("docs-backend");
        if (sql is not null)
        {
            await using (sql)
            {
                try
                {
                    await PrintStore("sql server", sql, oldChunks);
                }
                catch (Exception ex)
                {
                    Console.WriteLine("sql server: failed (" + ex.GetType().Name + ": " + ex.Message + "), skipping");
                }
            }
        }

        Console.WriteLine();
        await IncrementalAsync(oldRoot, newRoot, shared);
    }

    private static async Task RunBackend(string name, Func<BenchStore> open, IReadOnlyList<CorpusChunk> chunks)
    {
        await using var store = open();
        await PrintStore(name, store, chunks);
    }

    private static async Task PrintStore(string name, BenchStore store, IReadOnlyList<CorpusChunk> chunks)
    {
        var stats = await BenchStore.DedupStoreAsync(store, chunks);
        PrintRow(name, stats);
    }

    private static void PrintRow(string name, RunStats stats)
    {
        Console.WriteLine(
            name + ": chunks " + stats.Chunks.ToString(CultureInfo.InvariantCulture)
            + " exact " + stats.Exact.ToString(CultureInfo.InvariantCulture)
            + " simhash " + stats.SimHash.ToString(CultureInfo.InvariantCulture)
            + " minhash " + stats.MinHash.ToString(CultureInfo.InvariantCulture)
            + " saved " + stats.Saved.ToString(CultureInfo.InvariantCulture)
            + " (" + stats.SavedPercent.ToString("F1", CultureInfo.InvariantCulture) + "%)"
            + " left " + stats.Unique.ToString(CultureInfo.InvariantCulture)
            + " ms " + stats.Milliseconds.ToString(CultureInfo.InvariantCulture)
            + " chunks/s " + stats.ChunksPerSecond.ToString("F0", CultureInfo.InvariantCulture));
    }

    private static async Task IncrementalAsync(string oldRoot, string newRoot, IReadOnlyList<string> files)
    {
        Console.WriteLine("## docs incremental");
        var oldDocs = LoadDocuments(oldRoot, files);
        var newDocs = LoadDocuments(newRoot, files);
        var newChunkCount = newDocs.Sum(d => d.Chunks.Count);
        Console.WriteLine("documents: " + newDocs.Count.ToString(CultureInfo.InvariantCulture));
        Console.WriteLine("chunks in the new commit: " + newChunkCount.ToString(CultureInfo.InvariantCulture));

        var beforeWatch = Stopwatch.StartNew();
        var beforeEmbed = new CountingEmbedder();
        foreach (var doc in newDocs)
        {
            if (doc.Chunks.Count == 0)
            {
                continue;
            }

            await beforeEmbed.EmbedAsync(doc.Chunks.Select(c => c.Text).ToList());
        }

        beforeWatch.Stop();
        Console.WriteLine(
            "before re-ingest: sent " + beforeEmbed.Chunks.ToString(CultureInfo.InvariantCulture)
            + " unchanged skipped 0 orphan ids 0 ms " + beforeWatch.ElapsedMilliseconds.ToString(CultureInfo.InvariantCulture));

        await using var store = BenchStore.OpenSqlite("docs-incremental", keyed: false);
        var pipeline = store.Pipeline();
        var tracker = store.Tracker(pipeline);
        var sink = new RecordingSink();
        var first = new CountingEmbedder();
        for (var i = 0; i < oldDocs.Count; i++)
        {
            var doc = oldDocs[i];
            var result = await tracker.ReviseAsync(new DocumentId(doc.Path), "docs", doc.Chunks, first, sink, source: "dotnet-docs");
            if (result.Status is not (RevisionStatus.Applied or RevisionStatus.Unchanged))
            {
                throw new InvalidOperationException("First revision of " + doc.Path + " was " + result.Status);
            }
        }

        Console.WriteLine(
            "first ingest: sent " + first.Chunks.ToString(CultureInfo.InvariantCulture)
            + " calls " + first.Calls.ToString(CultureInfo.InvariantCulture));

        sink.Deleted.Clear();
        var second = new CountingEmbedder();
        var kept = 0;
        var skipped = 0;
        var embedded = 0;
        var deleted = 0;
        var secondWatch = Stopwatch.StartNew();
        for (var i = 0; i < newDocs.Count; i++)
        {
            var doc = newDocs[i];
            var result = await tracker.ReviseAsync(new DocumentId(doc.Path), "docs", doc.Chunks, second, sink, source: "dotnet-docs");
            if (result.Status is not (RevisionStatus.Applied or RevisionStatus.Unchanged))
            {
                throw new InvalidOperationException("Second revision of " + doc.Path + " was " + result.Status);
            }

            kept += result.Kept;
            skipped += result.Skipped;
            embedded += result.Embedded;
            deleted += result.Deleted;
        }

        secondWatch.Stop();
        var ids = sink.Deleted.Distinct(StringComparer.Ordinal).OrderBy(id => id, StringComparer.Ordinal).ToList();
        Console.WriteLine(
            "after re-ingest: sent " + second.Chunks.ToString(CultureInfo.InvariantCulture)
            + " kept " + kept.ToString(CultureInfo.InvariantCulture)
            + " dedup skipped " + skipped.ToString(CultureInfo.InvariantCulture)
            + " embedded " + embedded.ToString(CultureInfo.InvariantCulture)
            + " deleted count " + deleted.ToString(CultureInfo.InvariantCulture)
            + " orphan ids " + ids.Count.ToString(CultureInfo.InvariantCulture)
            + " sha256 " + BenchStore.IdSetHash(ids)
            + " ms " + secondWatch.ElapsedMilliseconds.ToString(CultureInfo.InvariantCulture));
        Console.WriteLine("orphan ids, one per line:");
        foreach (var id in ids)
        {
            Console.WriteLine(id);
        }
    }

    private static List<string> SampleShared(string oldRoot, string newRoot)
    {
        var oldFiles = Relatives(oldRoot);
        var shared = Relatives(newRoot).Where(oldFiles.Contains).ToList();
        shared.Sort(StringComparer.Ordinal);
        Console.WriteLine("markdown files in both commits: " + shared.Count.ToString(CultureInfo.InvariantCulture));
        return Sample(shared, Pins.DocsSampleFiles, Pins.DocsSampleSeed);
    }

    private static HashSet<string> Relatives(string root)
    {
        var set = new HashSet<string>(StringComparer.Ordinal);
        foreach (var file in Directory.EnumerateFiles(root, "*.md", SearchOption.AllDirectories))
        {
            set.Add(Path.GetRelativePath(root, file).Replace('\\', '/'));
        }

        return set;
    }

    private static List<string> Sample(List<string> files, int sample, uint seed)
    {
        if (sample <= 0 || sample >= files.Count)
        {
            return files;
        }

        var state = seed == 0 ? 1u : seed;
        for (var i = 0; i < sample; i++)
        {
            var j = i + Program.Next(ref state, files.Count - i);
            (files[i], files[j]) = (files[j], files[i]);
        }

        files.RemoveRange(sample, files.Count - sample);
        files.Sort(StringComparer.Ordinal);
        return files;
    }

    private static List<CorpusChunk> Load(string root, IReadOnlyList<string> files)
    {
        var chunks = new List<CorpusChunk>();
        foreach (var relative in files)
        {
            foreach (var chunk in MarkdownChunker.Chunk(File.ReadAllText(Path.Combine(root, relative.Replace('/', Path.DirectorySeparatorChar)))))
            {
                chunks.Add(new CorpusChunk(relative, chunk));
            }
        }

        return chunks;
    }

    private static List<DocText> LoadDocuments(string root, IReadOnlyList<string> files)
    {
        var docs = new List<DocText>(files.Count);
        foreach (var relative in files)
        {
            var chunks = MarkdownChunker.Chunk(File.ReadAllText(Path.Combine(root, relative.Replace('/', Path.DirectorySeparatorChar))));
            var inputs = new List<ChunkInput>(chunks.Count);
            for (var i = 0; i < chunks.Count; i++)
            {
                inputs.Add(new ChunkInput(i, chunks[i]));
            }

            docs.Add(new DocText(relative, inputs));
        }

        return docs;
    }

    private static async Task<(int Chunks, int Calls, long Milliseconds)> CountEmbedAsync(IReadOnlyList<string> texts)
    {
        var embedder = new CountingEmbedder();
        var watch = Stopwatch.StartNew();
        for (var start = 0; start < texts.Count; start += 400)
        {
            var count = Math.Min(400, texts.Count - start);
            var batch = new string[count];
            for (var i = 0; i < count; i++)
            {
                batch[i] = texts[start + i];
            }

            await embedder.EmbedAsync(batch);
        }

        watch.Stop();
        return (embedder.Chunks, embedder.Calls, watch.ElapsedMilliseconds);
    }

    private sealed record DocText(string Path, List<ChunkInput> Chunks);
}
