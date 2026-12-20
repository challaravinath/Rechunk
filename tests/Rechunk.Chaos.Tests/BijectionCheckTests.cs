namespace Rechunk.Chaos.Tests;

public sealed class BijectionCheckTests : IDisposable
{
    private const string Scope = "docs";
    private static readonly DateTimeOffset At = new(2026, 4, 1, 9, 0, 0, TimeSpan.Zero);
    private readonly string _directory = Path.Combine(Path.GetTempPath(), "rechunk-bijection-" + Guid.NewGuid().ToString("N"));
    private readonly string _path;

    public BijectionCheckTests()
    {
        Directory.CreateDirectory(_directory);
        _path = Path.Combine(_directory, "vectors.db");
    }

    [Fact]
    public async Task Clean_committed_chunks_match_the_vector_sink()
    {
        var store = new InMemoryRevisionStore();
        await CommitAsync(store, "alpha", "beta", "gamma");
        await using var sink = Open();
        await sink.UpsertAsync(new[] { Chunk("alpha"), Chunk("beta"), Chunk("gamma") });

        var report = await RunAsync(store, sink);

        Assert.True(report.Passed);
        Assert.Empty(report.Violations);
        Assert.Equal(new[] { "bijection" }, report.ChecksRun);
        Assert.Contains("Passed.", report.ToSummary(), StringComparison.Ordinal);
    }

    [Fact]
    public async Task Missing_vector_fails_and_names_the_chunk()
    {
        var store = new InMemoryRevisionStore();
        await CommitAsync(store, "alpha", "beta");
        await using var sink = Open();
        await sink.UpsertAsync(new[] { Chunk("alpha"), Chunk("beta") });
        await sink.DeleteAsync(Scope, new ChunkId("beta"));

        var report = await RunAsync(store, sink);

        Assert.False(report.Passed);
        var violation = Assert.Single(report.Violations);
        Assert.Equal("bijection", violation.Check);
        Assert.Equal("missing-vector", violation.Code);
        Assert.Equal("beta", violation.Subject);
        Assert.Contains("beta", violation.Message, StringComparison.Ordinal);
        Assert.Contains("beta", report.ToSummary(), StringComparison.Ordinal);
    }

    [Fact]
    public async Task Orphan_vector_fails_and_names_the_vector()
    {
        var store = new InMemoryRevisionStore();
        await CommitAsync(store, "alpha");
        await using var sink = Open();
        await sink.UpsertAsync(new[] { Chunk("alpha"), Chunk("ghost") });

        var report = await RunAsync(store, sink);

        Assert.False(report.Passed);
        var violation = Assert.Single(report.Violations);
        Assert.Equal("orphan-vector", violation.Code);
        Assert.Equal("ghost", violation.Subject);
        Assert.Contains("ghost", violation.Message, StringComparison.Ordinal);
    }

    [Fact]
    public async Task Mixed_corruption_reports_missing_and_orphan()
    {
        var store = new InMemoryRevisionStore();
        await CommitAsync(store, "alpha", "beta");
        await using var sink = Open();
        await sink.UpsertAsync(new[] { Chunk("alpha"), Chunk("ghost") });

        var report = await RunAsync(store, sink);

        Assert.False(report.Passed);
        Assert.Equal(2, report.Violations.Count);
        Assert.Contains(report.Violations, v => v.Code == "missing-vector" && v.Subject == "beta");
        Assert.Contains(report.Violations, v => v.Code == "orphan-vector" && v.Subject == "ghost");
    }

    [Fact]
    public async Task Checker_runs_every_check_and_aggregates_violations()
    {
        var store = new InMemoryRevisionStore();
        await CommitAsync(store, "alpha");
        await using var sink = Open();
        await sink.UpsertAsync(new[] { Chunk("alpha"), Chunk("ghost") });
        var checker = new InvariantChecker(new IInvariantCheck[]
        {
            new BijectionCheck(),
            new FixedCheck("receipts", new InvariantViolation(
                "receipts", "bad-receipt", InvariantSeverity.Error, "Receipt r1 did not verify.", "r1")),
        });

        var report = await checker.RunAsync(Context(store, sink));

        Assert.False(report.Passed);
        Assert.Equal(new[] { "bijection", "receipts" }, report.ChecksRun);
        Assert.Equal(2, report.Violations.Count);
        Assert.Equal("orphan-vector", report.Violations[0].Code);
        Assert.Equal("ghost", report.Violations[0].Subject);
        Assert.Equal("bad-receipt", report.Violations[1].Code);
        Assert.Contains("Failed.", report.ToSummary(), StringComparison.Ordinal);
    }

    [Fact]
    public async Task Leftover_claim_fails_when_the_fingerprint_store_is_present()
    {
        var store = new InMemoryRevisionStore();
        await CommitAsync(store, "alpha");
        await using var sink = Open();
        await sink.UpsertAsync(new[] { Chunk("alpha") });
        var fingerprints = new InMemoryFingerprintStore();
        var hash = new byte[] { 1, 2, 3, 4 };
        var claimed = await fingerprints.ClaimAsync(
            new ClaimRequest(Scope, new ChunkId("pending"), hash, "worker-1", TimeSpan.FromMinutes(5)));
        Assert.True(claimed.Won);

        var report = await new InvariantChecker(new IInvariantCheck[] { new BijectionCheck() })
            .RunAsync(Context(store, sink) with { Fingerprints = fingerprints });

        Assert.False(report.Passed);
        var violation = Assert.Single(report.Violations);
        Assert.Equal("lingering-claim", violation.Code);
        Assert.Equal("pending", violation.Subject);
    }

    public void Dispose()
    {
        if (Directory.Exists(_directory))
        {
            Directory.Delete(_directory, recursive: true);
        }
    }

    private SqliteChaosVectorSink Open() => new(_path);

    private static InvariantContext Context(IRevisionStore store, SqliteChaosVectorSink sink) =>
        new() { Scope = Scope, Store = store, Vectors = sink, Now = At };

    private static Task<InvariantReport> RunAsync(IRevisionStore store, SqliteChaosVectorSink sink) =>
        new InvariantChecker(new IInvariantCheck[] { new BijectionCheck() }).RunAsync(Context(store, sink));

    private static async Task CommitAsync(IRevisionStore store, params string[] ids)
    {
        var entries = ids.Select((id, ordinal) =>
            new ManifestEntry(ordinal, new ChunkId(id), new ChunkId(id), "en", 1)).ToArray();
        var result = await store.CommitAsync(new CommitRevisionRequest(
            Scope, new DocumentId("doc-1"), 0, entries, At));
        Assert.Equal(CommitRevisionStatus.Committed, result.Status);
    }

    private static EmbeddedChunk Chunk(string id) =>
        new(new ChunkId(id), new DocumentId("document-" + id), 1, "text-" + id, new[] { 1f, 0.5f }, "chaos-model", Scope, "en");

    private sealed class FixedCheck : IInvariantCheck
    {
        private readonly InvariantViolation _violation;

        public FixedCheck(string name, InvariantViolation violation)
        {
            Name = name;
            _violation = violation;
        }

        public string Name { get; }

        public Task<IReadOnlyList<InvariantViolation>> CheckAsync(InvariantContext context, CancellationToken ct)
        {
            ArgumentNullException.ThrowIfNull(context);
            ct.ThrowIfCancellationRequested();
            return Task.FromResult<IReadOnlyList<InvariantViolation>>(new[] { _violation });
        }
    }
}
