namespace Rechunk.RealData;

public static partial class BatchProof
{
    private static List<Piece> Fingerprint(RechunkOptions options, IReadOnlyList<CorpusChunk> chunks)
    {
        var printer = new ChunkFingerprinter(options);
        var pieces = new List<Piece>(chunks.Count);
        foreach (var chunk in chunks)
        {
            var fingerprint = printer.Compute(chunk.Text);
            var hash = fingerprint.ExactHash.ToArray();
            var id = LanguageTags.IdFor(hash, null);
            pieces.Add(new Piece(chunk.Text, fingerprint, id, hash, Convert.ToHexString(hash)));
        }

        return pieces;
    }

    private static async Task<Loaded> LoadAsync(ProofRequest request)
    {
        if (!string.IsNullOrWhiteSpace(request.Folder))
        {
            var local = MarkdownCorpus.Load(request.Folder, request.Sample, request.Seed);
            return new Loaded(
                Take(local.Chunks, request.Limit),
                new DatasetReport
                {
                    Source = "local-folder",
                    Note = "Files were passed with --folder. This run is not the pinned docs sample.",
                    Files = local.FilesUsed,
                    SampleFiles = request.Sample,
                    ChunkLimit = request.Limit,
                    Seed = request.Seed,
                });
        }

        await DataCache.EnsureDocsAsync();
        var root = Path.Combine(Pins.CacheRoot, "docs-old", "docs");
        var docs = MarkdownCorpus.Load(root, request.Sample, request.Seed);
        return new Loaded(
            Take(docs.Chunks, request.Limit),
            new DatasetReport
            {
                Source = "dotnet/docs",
                Url = Pins.DocsRepo,
                Pin = Pins.DocsOldCommit,
                PinDate = Pins.DocsOldDate,
                License = Pins.DocsLicense,
                LicenseName = Pins.DocsLicenseName,
                LicenseUrl = Pins.DocsLicenseUrl,
                Note = "Markdown under docs/ at the pinned commit. The harness samples files with the fixed shuffle, sorts those paths, then keeps the first chunks.",
                Files = docs.FilesUsed,
                SampleFiles = request.Sample,
                ChunkLimit = request.Limit,
                Seed = request.Seed,
            });
    }

    private static List<CorpusChunk> Take(List<CorpusChunk> chunks, int limit)
    {
        if (limit > 0 && chunks.Count > limit)
        {
            chunks.RemoveRange(limit, chunks.Count - limit);
        }

        return chunks;
    }

    private static RechunkOptions MakeOptions()
    {
        var options = new RechunkOptions();
        options.SimHash.Enabled = true;
        options.MinHash.Enabled = true;
        options.Store.AutoRenewLeases = false;
        return options;
    }
}
