using System.Diagnostics;
using System.Globalization;
using Parquet.Serialization;

namespace Rechunk.RealData;

public static class InsuranceBench
{
    public static async Task RunAsync()
    {
        Console.WriteLine("## insurance");
        BenchStore.PrintMachine();
        var path = await DataCache.GetAsync("gnotheia.parquet", Pins.InsuranceUrl, Pins.InsuranceSha256);
        var claims = await ReadAsync(path);
        var types = new Dictionary<string, int>(StringComparer.Ordinal);
        var claimants = new Dictionary<string, int>(StringComparer.Ordinal);
        var chunks = new List<CorpusChunk>();
        var empty = 0;
        foreach (var claim in claims)
        {
            claimants.TryGetValue(claim.Claimant, out var n);
            claimants[claim.Claimant] = n + 1;
            foreach (var doc in claim.Documents)
            {
                if (string.IsNullOrWhiteSpace(doc.Text))
                {
                    empty++;
                    continue;
                }

                types.TryGetValue(doc.Type, out var count);
                types[doc.Type] = count + 1;
                chunks.Add(new CorpusChunk(claim.ClaimId + "/" + doc.Type, doc.Text));
            }
        }

        Console.WriteLine("claims: " + claims.Count.ToString(CultureInfo.InvariantCulture));
        Console.WriteLine("claimants: " + claimants.Count.ToString(CultureInfo.InvariantCulture));
        Console.WriteLine("documents: " + chunks.Count.ToString(CultureInfo.InvariantCulture));
        Console.WriteLine("empty documents skipped: " + empty.ToString(CultureInfo.InvariantCulture));
        Console.WriteLine("document types: " + types.Count.ToString(CultureInfo.InvariantCulture));
        foreach (var pair in types.OrderByDescending(p => p.Value).ThenBy(p => p.Key, StringComparer.Ordinal))
        {
            Console.WriteLine("  " + pair.Key + " " + pair.Value.ToString(CultureInfo.InvariantCulture));
        }

        var detector = new BuiltInPiiDetector();
        var piiChunks = 0;
        foreach (var chunk in chunks)
        {
            if (detector.Scan(chunk.Text).Count > 0)
            {
                piiChunks++;
            }
        }

        Console.WriteLine("chunks with a built-in finding: " + piiChunks.ToString(CultureInfo.InvariantCulture));
        Console.WriteLine("Names in this file look like SYN-Given-16. This run is dedup and erasure, not a test of name detection.");

        var memory = await Program.MeasureAsync(chunks, 3, 0.85, null, countExactText: false);
        Console.WriteLine(
            "before: sent " + chunks.Count.ToString(CultureInfo.InvariantCulture) + " skipped 0");
        Console.WriteLine(
            "after dedup: exact " + memory.Stats.Exact.ToString(CultureInfo.InvariantCulture)
            + " simhash " + memory.Stats.SimHash.ToString(CultureInfo.InvariantCulture)
            + " minhash " + memory.Stats.MinHash.ToString(CultureInfo.InvariantCulture)
            + " saved " + memory.Stats.Saved.ToString(CultureInfo.InvariantCulture)
            + " (" + memory.Stats.SavedPercent.ToString("F1", CultureInfo.InvariantCulture) + "%)"
            + " left " + memory.Stats.Unique.ToString(CultureInfo.InvariantCulture)
            + " ms " + memory.Stats.Milliseconds.ToString(CultureInfo.InvariantCulture)
            + " chunks/s " + memory.Stats.ChunksPerSecond.ToString("F0", CultureInfo.InvariantCulture));

        await using var store = BenchStore.OpenSqlite("insurance", keyed: true);
        await store.EnsureKeyAsync("insurance");
        var pipeline = store.Pipeline();
        var tracker = store.Tracker(pipeline);
        var embedder = new CountingEmbedder();
        var sink = new RecordingSink();
        var skipped = 0;
        var embedded = 0;
        var watch = Stopwatch.StartNew();
        foreach (var claim in claims)
        {
            var inputs = new List<ChunkInput>();
            var subject = new SubjectRef("claimant", claim.Claimant);
            var ordinal = 0;
            var preamble = "Claim " + claim.ClaimId + "\nClaimant: " + claim.Claimant + "\n" + claim.Summary;
            inputs.Add(new ChunkInput(ordinal++, preamble.Trim()) { Subjects = new[] { subject } });
            foreach (var doc in claim.Documents)
            {
                if (string.IsNullOrWhiteSpace(doc.Text))
                {
                    continue;
                }

                inputs.Add(new ChunkInput(ordinal++, doc.Text) { Subjects = new[] { subject } });
            }

            var result = await tracker.ReviseAsync(new DocumentId(claim.ClaimId), "insurance", inputs, embedder, sink, source: "gnotheia");
            if (result.Status is not (RevisionStatus.Applied or RevisionStatus.Unchanged))
            {
                throw new InvalidOperationException("Claim " + claim.ClaimId + " was " + result.Status);
            }

            skipped += result.Skipped;
            embedded += result.Embedded;
        }

        watch.Stop();
        Console.WriteLine(
            "ingest: sent " + embedder.Chunks.ToString(CultureInfo.InvariantCulture)
            + " embedded " + embedded.ToString(CultureInfo.InvariantCulture)
            + " dedup skipped " + skipped.ToString(CultureInfo.InvariantCulture)
            + " ms " + watch.ElapsedMilliseconds.ToString(CultureInfo.InvariantCulture));

        var names = claimants.Keys.OrderBy(n => n, StringComparer.Ordinal).ToList();
        var eraseMs = new List<double>(names.Count);
        var verified = 0;
        var removed = 0;
        var leftover = 0;
        foreach (var name in names)
        {
            var one = Stopwatch.StartNew();
            var receipt = await pipeline.EraseSubjectAsync("insurance", new SubjectRef("claimant", name));
            one.Stop();
            eraseMs.Add(one.Elapsed.TotalMilliseconds);
            if (!receipt.Available || !await pipeline.VerifyErasureReceiptAsync("insurance", receipt))
            {
                throw new InvalidOperationException("Receipt failed for a claimant.");
            }

            verified++;
            removed += receipt.ChunksRemoved;
            var after = await pipeline.AccessReportAsync("insurance", new SubjectRef("claimant", name));
            leftover += after.ChunkCount;
            if (verified == 1 && receipt.Signature is { Length: > 0 } signature)
            {
                var tampered = receipt with { Signature = new string('0', signature.Length) };
                var still = await pipeline.VerifyErasureReceiptAsync("insurance", tampered);
                Console.WriteLine("tampered receipt verifies: " + still.ToString());
                if (still)
                {
                    throw new InvalidOperationException("A tampered receipt verified.");
                }
            }
        }

        var summary = BenchStore.Summarize(eraseMs);
        Console.WriteLine(
            "erase: claimants " + summary.Count.ToString(CultureInfo.InvariantCulture)
            + " chunks removed " + removed.ToString(CultureInfo.InvariantCulture)
            + " receipts verified " + verified.ToString(CultureInfo.InvariantCulture)
            + " leftover chunks " + leftover.ToString(CultureInfo.InvariantCulture)
            + " total ms " + BenchStore.Ms(summary.TotalMs)
            + " min " + BenchStore.Ms(summary.MinMs)
            + " median " + BenchStore.Ms(summary.MedianMs)
            + " max " + BenchStore.Ms(summary.MaxMs));
        if (leftover != 0)
        {
            throw new InvalidOperationException("Erased claimants still had chunks.");
        }
    }

    private static async Task<List<ClaimRow>> ReadAsync(string path)
    {
        var claims = new List<ClaimRow>();
        await using var stream = File.OpenRead(path);
        var loaded = await ParquetSerializer.DeserializeAsync<InsuranceFileRow>(stream);
        foreach (var row in loaded.Data)
        {
            var data = row.data ?? throw new InvalidDataException("A row had no data.");
            var claim = data.claim ?? throw new InvalidDataException("A row had no claim.");
            var docs = new List<DocRow>();
            if (data.contextDocuments is not null)
            {
                foreach (var doc in data.contextDocuments)
                {
                    docs.Add(new DocRow(doc.documentType ?? string.Empty, doc.extractedDocumentId ?? string.Empty, doc.extractedDocumentContent ?? string.Empty));
                }
            }

            docs.Sort((a, b) =>
            {
                var byType = string.CompareOrdinal(a.Type, b.Type);
                return byType != 0 ? byType : string.CompareOrdinal(a.Id, b.Id);
            });
            var summary = (claim.lossEvent ?? string.Empty) + "\n" + (claim.lossSummary ?? string.Empty) + "\n" + (claim.damagedDescription ?? string.Empty);
            claims.Add(new ClaimRow(claim.claimId ?? row.id?.ToString(CultureInfo.InvariantCulture) ?? "0", claim.claimant ?? string.Empty, summary.Trim(), docs));
        }

        claims.Sort((a, b) => string.CompareOrdinal(a.ClaimId, b.ClaimId));
        return claims;
    }

    private sealed class InsuranceFileRow
    {
        public long? id { get; set; }

        public string? note { get; set; }

        public InsuranceData? data { get; set; }
    }

    private sealed class InsuranceData
    {
        public string? id { get; set; }

        public InsuranceClaim? claim { get; set; }

        public List<InsuranceDoc>? contextDocuments { get; set; }
    }

    private sealed class InsuranceClaim
    {
        public string? claimId { get; set; }

        public string? claimant { get; set; }

        public string? damagedDescription { get; set; }

        public string? lossEvent { get; set; }

        public string? lossSummary { get; set; }
    }

    private sealed class InsuranceDoc
    {
        public string? extractedDocumentId { get; set; }

        public string? extractedDocumentContent { get; set; }

        public string? documentType { get; set; }
    }

    private sealed record ClaimRow(string ClaimId, string Claimant, string Summary, List<DocRow> Documents);

    private sealed record DocRow(string Type, string Id, string Text);
}
