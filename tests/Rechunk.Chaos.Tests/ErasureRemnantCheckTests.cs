namespace Rechunk.Chaos.Tests;

public sealed class ErasureRemnantCheckTests : IDisposable
{
    private const string Scope = "docs";
    private const string Alice = "alice";
    private const string Bob = "bob";
    private const string AliceChunk = "alice-1";
    private const string BobChunk = "bob-1";
    private static readonly DateTimeOffset At = new(2026, 4, 1, 9, 0, 0, TimeSpan.Zero);
    private readonly string _directory = Path.Combine(Path.GetTempPath(), "rechunk-erasure-" + Guid.NewGuid().ToString("N"));
    private readonly string _path;

    public ErasureRemnantCheckTests()
    {
        Directory.CreateDirectory(_directory);
        _path = Path.Combine(_directory, "vectors.db");
    }

    [Fact]
    public async Task Clean_erasure_passes_and_leaves_other_subjects_intact()
    {
        var store = new InMemoryRevisionStore();
        await CommitSubjectAsync(store, Alice, AliceChunk);
        await CommitSubjectAsync(store, Bob, BobChunk);
        await using var sink = Open();
        await sink.UpsertAsync(new[] { Chunk(Alice, AliceChunk), Chunk(Bob, BobChunk) });
        await EraseSubjectAsync(store, sink, Alice, AliceChunk);

        var report = await RunAsync(store, sink, Alice);

        Assert.True(report.Passed);
        Assert.Empty(report.Violations);
        Assert.Equal(new[] { "erasure-remnant" }, report.ChecksRun);
        Assert.NotNull(await store.GetRefAsync(Scope, new ChunkId(BobChunk)));
        Assert.NotNull(await sink.FindAsync(Scope, new ChunkId(BobChunk)));
        Assert.Null(await store.GetRefAsync(Scope, new ChunkId(AliceChunk)));
        Assert.Null(await sink.FindAsync(Scope, new ChunkId(AliceChunk)));
    }

    [Fact]
    public async Task Vector_remnant_fails_and_names_the_subject_and_vector()
    {
        var store = new InMemoryRevisionStore();
        await CommitSubjectAsync(store, Alice, AliceChunk);
        await using var sink = Open();
        await sink.UpsertAsync(new[] { Chunk(Alice, AliceChunk) });
        await ClearRevisionAsync(store, Alice, AliceChunk);

        var report = await RunAsync(store, sink, Alice);

        Assert.False(report.Passed);
        var violation = Assert.Single(report.Violations);
        Assert.Equal("erasure-remnant", violation.Check);
        Assert.Equal("vector-row", violation.Code);
        Assert.Equal(Alice, violation.Subject);
        Assert.Contains(Alice, violation.Message, StringComparison.Ordinal);
        Assert.Contains(AliceChunk, violation.Message, StringComparison.Ordinal);
    }

    [Fact]
    public async Task Revision_remnant_fails_and_names_the_subject_and_chunk()
    {
        var store = new InMemoryRevisionStore();
        await CommitSubjectAsync(store, Alice, AliceChunk);
        await using var sink = Open();
        await sink.UpsertAsync(new[] { Chunk(Alice, AliceChunk) });
        await sink.DeleteAsync(Scope, new ChunkId(AliceChunk));

        var report = await RunAsync(store, sink, Alice);

        Assert.False(report.Passed);
        Assert.Contains(report.Violations, v => v.Code == "revision-ref" && v.Subject == Alice);
        Assert.Contains(report.Violations, v => v.Message.Contains(AliceChunk, StringComparison.Ordinal));
        Assert.All(report.Violations, v => Assert.Equal("erasure-remnant", v.Check));
    }

    [Fact]
    public async Task Remnants_in_both_stores_and_several_subjects_are_all_reported()
    {
        var store = new InMemoryRevisionStore();
        await CommitSubjectAsync(store, Alice, AliceChunk);
        await CommitSubjectAsync(store, Bob, BobChunk);
        await using var sink = Open();
        await sink.UpsertAsync(new[] { Chunk(Alice, AliceChunk), Chunk(Bob, BobChunk) });
        await ClearRevisionAsync(store, Alice, AliceChunk);
        await sink.DeleteAsync(Scope, new ChunkId(BobChunk));

        var report = await new InvariantChecker(new IInvariantCheck[] { new ErasureRemnantCheck() })
            .RunAsync(Context(store, sink, Alice, Bob));

        Assert.False(report.Passed);
        Assert.Contains(report.Violations, v => v.Code == "vector-row" && v.Subject == Alice && v.Message.Contains(AliceChunk, StringComparison.Ordinal));
        Assert.Contains(report.Violations, v => v.Code == "revision-ref" && v.Subject == Bob && v.Message.Contains(BobChunk, StringComparison.Ordinal));
    }

    [Fact]
    public async Task Checker_runs_cleanly_alongside_bijection_check()
    {
        var store = new InMemoryRevisionStore();
        await CommitSubjectAsync(store, Alice, AliceChunk);
        await CommitSubjectAsync(store, Bob, BobChunk);
        await using var sink = Open();
        await sink.UpsertAsync(new[] { Chunk(Alice, AliceChunk), Chunk(Bob, BobChunk) });
        await EraseSubjectAsync(store, sink, Alice, AliceChunk);

        var checker = new InvariantChecker(new IInvariantCheck[] { new BijectionCheck(), new ErasureRemnantCheck() });
        var report = await checker.RunAsync(Context(store, sink, Alice));

        Assert.True(report.Passed);
        Assert.Empty(report.Violations);
        Assert.Equal(new[] { "bijection", "erasure-remnant" }, report.ChecksRun);
    }

    [Fact]
    public async Task No_erased_subjects_returns_no_violations()
    {
        var store = new InMemoryRevisionStore();
        await CommitSubjectAsync(store, Alice, AliceChunk);
        await using var sink = Open();
        await sink.UpsertAsync(new[] { Chunk(Alice, AliceChunk) });

        var report = await new InvariantChecker(new IInvariantCheck[] { new ErasureRemnantCheck() })
            .RunAsync(new InvariantContext { Scope = Scope, Store = store, Vectors = sink, Now = At });

        Assert.True(report.Passed);
        Assert.Empty(report.Violations);
    }

    [Fact]
    public async Task Fingerprint_remnant_fails_when_the_store_is_present()
    {
        var store = new InMemoryRevisionStore();
        await CommitSubjectAsync(store, Alice, AliceChunk);
        await using var sink = Open();
        await sink.UpsertAsync(new[] { Chunk(Alice, AliceChunk) });
        await EraseSubjectAsync(store, sink, Alice, AliceChunk);
        var fingerprints = new InMemoryFingerprintStore();
        var hash = new byte[] { 9, 8, 7, 6 };
        var claimed = await fingerprints.ClaimAsync(
            new ClaimRequest(Scope, new ChunkId(AliceChunk), hash, "worker-1", TimeSpan.FromMinutes(5)));
        Assert.True(claimed.Won);
        Assert.Equal(CommitStatus.Committed, (await fingerprints.CommitAsync(
            new CommitRequest(Scope, new ChunkId(AliceChunk), hash, "worker-1"))).Status);

        var report = await new InvariantChecker(new IInvariantCheck[] { new ErasureRemnantCheck() })
            .RunAsync(Context(store, sink, Alice) with { Fingerprints = fingerprints });

        Assert.False(report.Passed);
        var violation = Assert.Single(report.Violations);
        Assert.Equal("fingerprint-row", violation.Code);
        Assert.Equal(Alice, violation.Subject);
        Assert.Contains(AliceChunk, violation.Message, StringComparison.Ordinal);
    }

    public void Dispose()
    {
        if (Directory.Exists(_directory))
        {
            Directory.Delete(_directory, recursive: true);
        }
    }

    private SqliteChaosVectorSink Open() => new(_path);

    private static InvariantContext Context(IRevisionStore store, SqliteChaosVectorSink sink, params string[] subjects) =>
        new()
        {
            Scope = Scope,
            Store = store,
            Vectors = sink,
            Now = At,
            ErasedSubjects = subjects,
            ErasedSubjectChunks = subjects.ToDictionary(
                subject => subject,
                subject => (IReadOnlyList<ChunkId>)new[] { new ChunkId(subject + "-1") },
                StringComparer.Ordinal),
        };

    private static Task<InvariantReport> RunAsync(IRevisionStore store, SqliteChaosVectorSink sink, params string[] subjects) =>
        new InvariantChecker(new IInvariantCheck[] { new ErasureRemnantCheck() }).RunAsync(Context(store, sink, subjects));

    private static async Task CommitSubjectAsync(IRevisionStore store, string subject, string chunk)
    {
        var entries = new[] { new ManifestEntry(0, new ChunkId(chunk), new ChunkId(chunk), "en", 1) };
        var result = await store.CommitAsync(new CommitRevisionRequest(
            Scope, new DocumentId(subject), 0, entries, At));
        Assert.Equal(CommitRevisionStatus.Committed, result.Status);
    }

    private static async Task EraseSubjectAsync(
        IRevisionStore store, SqliteChaosVectorSink sink, string subject, string chunk)
    {
        await ClearRevisionAsync(store, subject, chunk);
        await sink.DeleteAsync(Scope, new ChunkId(chunk));
    }

    private static async Task ClearRevisionAsync(IRevisionStore store, string subject, string chunk)
    {
        var cleared = await store.CommitAsync(new CommitRevisionRequest(
            Scope, new DocumentId(subject), 1, Array.Empty<ManifestEntry>(), At));
        Assert.Equal(CommitRevisionStatus.Committed, cleared.Status);
        var claim = await store.BeginRetireAsync(Scope, new ChunkId(chunk), "sweep", TimeSpan.FromMinutes(5), At);
        Assert.NotNull(claim);
        Assert.True(await store.FinishRetireAsync(Scope, new ChunkId(chunk), "sweep"));
    }

    private static EmbeddedChunk Chunk(string subject, string id) =>
        new(new ChunkId(id), new DocumentId(subject), 1, "text-" + id, new[] { 1f, 0.5f }, "chaos-model", Scope, "en");
}
