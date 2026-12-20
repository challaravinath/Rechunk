namespace Rechunk.Chaos.Tests;

public sealed class ReceiptVerificationCheckTests : IDisposable
{
    private const string Scope = "docs";
    private const string Alice = "s1." + "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
    private const string Bob = "s1." + "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
    private const string AliceChunk = "k2." + "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc";
    private const string BobChunk = "k2." + "dddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddd";
    private static readonly DateTimeOffset At = new(2026, 4, 1, 9, 0, 0, TimeSpan.Zero);
    private static readonly byte[] WrappingKey = Enumerable.Repeat((byte)6, 32).ToArray();
    private static readonly byte[] OtherWrappingKey = Enumerable.Repeat((byte)9, 32).ToArray();
    private readonly string _directory = Path.Combine(Path.GetTempPath(), "rechunk-receipt-" + Guid.NewGuid().ToString("N"));
    private readonly string _path;

    public ReceiptVerificationCheckTests()
    {
        Directory.CreateDirectory(_directory);
        _path = Path.Combine(_directory, "vectors.db");
    }

    [Fact]
    public async Task Valid_signed_receipts_matching_erased_subjects_pass()
    {
        using var keys = await KeysAsync(WrappingKey);
        var alice = await SignedAsync(keys, "receipt-alice", Alice, AliceChunk, 2);
        var bob = await SignedAsync(keys, "receipt-bob", Bob, BobChunk, 1);
        var store = new InMemoryRevisionStore();
        await using var sink = Open();

        var report = await RunAsync(store, sink, keys, new[] { alice, bob }, Alice, Bob);

        Assert.True(report.Passed);
        Assert.Empty(report.Violations);
        Assert.Equal(new[] { "receipt-verification" }, report.ChecksRun);
    }

    [Fact]
    public async Task Tampered_receipt_fails_signature_verification()
    {
        using var keys = await KeysAsync(WrappingKey);
        var signed = await SignedAsync(keys, "receipt-alice", Alice, AliceChunk, 2);
        var tampered = signed with { ChunksRemoved = signed.ChunksRemoved + 1, Timestamp = signed.Timestamp.AddMinutes(1) };
        var store = new InMemoryRevisionStore();
        await using var sink = Open();

        var report = await RunAsync(store, sink, keys, new[] { tampered }, Alice);

        Assert.False(report.Passed);
        var violation = Assert.Single(report.Violations);
        Assert.Equal("receipt-verification", violation.Check);
        Assert.Equal("invalid-signature", violation.Code);
        Assert.Equal("receipt-alice", violation.Subject);
        Assert.Contains("receipt-alice", violation.Message, StringComparison.Ordinal);
        Assert.Contains("signature", violation.Message, StringComparison.Ordinal);
    }

    [Fact]
    public async Task Invalid_signature_fails_with_a_clear_violation()
    {
        using var keys = await KeysAsync(WrappingKey);
        var signed = await SignedAsync(keys, "receipt-alice", Alice, AliceChunk, 2);
        var forged = signed with { Signature = new string('0', 64) };
        var store = new InMemoryRevisionStore();
        await using var sink = Open();

        var report = await RunAsync(store, sink, keys, new[] { forged }, Alice);

        Assert.False(report.Passed);
        var violation = Assert.Single(report.Violations);
        Assert.Equal("invalid-signature", violation.Code);
        Assert.Equal("receipt-alice", violation.Subject);
        Assert.Contains("signature", violation.Message, StringComparison.Ordinal);
    }

    [Fact]
    public async Task Wrong_verification_key_fails_with_a_clear_violation()
    {
        using var signer = await KeysAsync(WrappingKey);
        using var other = await KeysAsync(OtherWrappingKey);
        var signed = await SignedAsync(signer, "receipt-alice", Alice, AliceChunk, 2);
        var store = new InMemoryRevisionStore();
        await using var sink = Open();

        var report = await RunAsync(store, sink, other, new[] { signed }, Alice);

        Assert.False(report.Passed);
        var violation = Assert.Single(report.Violations);
        Assert.Equal("invalid-signature", violation.Code);
        Assert.Equal("receipt-alice", violation.Subject);
        Assert.Contains("key", violation.Message, StringComparison.Ordinal);
    }

    [Fact]
    public async Task Missing_receipt_for_an_erased_subject_fails_and_names_the_subject()
    {
        using var keys = await KeysAsync(WrappingKey);
        var alice = await SignedAsync(keys, "receipt-alice", Alice, AliceChunk, 2);
        var store = new InMemoryRevisionStore();
        await using var sink = Open();

        var report = await RunAsync(store, sink, keys, new[] { alice }, Alice, Bob);

        Assert.False(report.Passed);
        var violation = Assert.Single(report.Violations);
        Assert.Equal("missing-receipt", violation.Code);
        Assert.Equal(Bob, violation.Subject);
        Assert.Contains(Bob, violation.Message, StringComparison.Ordinal);
    }

    [Fact]
    public async Task Checker_runs_cleanly_alongside_bijection_and_erasure_checks()
    {
        using var keys = await KeysAsync(WrappingKey);
        var store = new InMemoryRevisionStore();
        await CommitSubjectAsync(store, "alice", "alice-1");
        await CommitSubjectAsync(store, "bob", "bob-1");
        await using var sink = Open();
        await sink.UpsertAsync(new[] { Chunk("alice", "alice-1"), Chunk("bob", "bob-1") });
        await EraseSubjectAsync(store, sink, "alice", "alice-1");
        var receipt = await SignedAsync(keys, "receipt-alice", "alice", "alice-1", 1);

        var checker = new InvariantChecker(new IInvariantCheck[]
        {
            new BijectionCheck(),
            new ErasureRemnantCheck(),
            new ReceiptVerificationCheck(),
        });
        var report = await checker.RunAsync(Context(store, sink, keys, new[] { receipt }, "alice") with
        {
            ErasedSubjectChunks = new Dictionary<string, IReadOnlyList<ChunkId>>(StringComparer.Ordinal)
            {
                ["alice"] = new[] { new ChunkId("alice-1") },
            },
        });

        Assert.True(report.Passed);
        Assert.Empty(report.Violations);
        Assert.Equal(new[] { "bijection", "erasure-remnant", "receipt-verification" }, report.ChecksRun);
    }

    [Fact]
    public async Task No_receipts_and_no_erased_subjects_returns_no_violations()
    {
        var store = new InMemoryRevisionStore();
        await using var sink = Open();

        var report = await new InvariantChecker(new IInvariantCheck[] { new ReceiptVerificationCheck() })
            .RunAsync(new InvariantContext { Scope = Scope, Store = store, Vectors = sink, Now = At });

        Assert.True(report.Passed);
        Assert.Empty(report.Violations);
    }

    public void Dispose()
    {
        if (Directory.Exists(_directory))
        {
            Directory.Delete(_directory, recursive: true);
        }
    }

    private SqliteChaosVectorSink Open() => new(_path);

    private static async Task<LocalWrappedKeyProvider> KeysAsync(byte[] wrapping)
    {
        var keys = new LocalWrappedKeyProvider(wrapping.ToArray(), new InMemoryWrappedKeyStore());
        await keys.CreateAsync(Scope);
        return keys;
    }

    private static async Task<ErasureReceipt> SignedAsync(
        LocalWrappedKeyProvider keys, string id, string subject, string chunk, int chunks)
    {
        var key = await keys.GetRequiredAsync(Scope);
        var receipt = new ErasureReceipt
        {
            Available = true,
            Id = id,
            Scope = Scope,
            SubjectId = subject,
            Timestamp = At,
            ChunksRemoved = chunks,
            ReferencesRemoved = chunks,
            RevisionsAffected = chunks > 0 ? 1 : 0,
            SubjectLinksRemoved = chunks,
            ChunkIds = chunks > 0 ? new[] { chunk } : Array.Empty<string>(),
            KeyVersion = key.Version,
        };
        return receipt with { Signature = ErasureReceipts.Sign(key, receipt) };
    }

    private static InvariantContext Context(
        IRevisionStore store,
        SqliteChaosVectorSink sink,
        IKeyProvider keys,
        IReadOnlyList<ErasureReceipt> receipts,
        params string[] subjects) =>
        new()
        {
            Scope = Scope,
            Store = store,
            Vectors = sink,
            Now = At,
            Keys = keys,
            Receipts = receipts,
            ErasedSubjects = subjects,
            ErasedSubjectChunks = subjects.ToDictionary(
                subject => subject,
                subject => (IReadOnlyList<ChunkId>)new[]
                {
                    new ChunkId(subject == Alice ? AliceChunk : subject == Bob ? BobChunk : subject + "-1"),
                },
                StringComparer.Ordinal),
        };

    private static Task<InvariantReport> RunAsync(
        IRevisionStore store,
        SqliteChaosVectorSink sink,
        IKeyProvider keys,
        IReadOnlyList<ErasureReceipt> receipts,
        params string[] subjects) =>
        new InvariantChecker(new IInvariantCheck[] { new ReceiptVerificationCheck() })
            .RunAsync(Context(store, sink, keys, receipts, subjects));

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
        var cleared = await store.CommitAsync(new CommitRevisionRequest(
            Scope, new DocumentId(subject), 1, Array.Empty<ManifestEntry>(), At));
        Assert.Equal(CommitRevisionStatus.Committed, cleared.Status);
        var claim = await store.BeginRetireAsync(Scope, new ChunkId(chunk), "sweep", TimeSpan.FromMinutes(5), At);
        Assert.NotNull(claim);
        Assert.True(await store.FinishRetireAsync(Scope, new ChunkId(chunk), "sweep"));
        await sink.DeleteAsync(Scope, new ChunkId(chunk));
    }

    private static EmbeddedChunk Chunk(string subject, string id) =>
        new(new ChunkId(id), new DocumentId(subject), 1, "text-" + id, new[] { 1f, 0.5f }, "chaos-model", Scope, "en");
}
