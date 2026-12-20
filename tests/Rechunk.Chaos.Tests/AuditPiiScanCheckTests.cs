namespace Rechunk.Chaos.Tests;

public sealed class AuditPiiScanCheckTests : IDisposable
{
    private const string Scope = "docs";
    private const string AliceEmail = "alice@example.test";
    private const string SyntheticSsn = "123-45-6789";
    private const string Canary = "canary-token-rechunk-pii-scan-01";
    private static readonly DateTimeOffset At = new(2026, 4, 1, 9, 0, 0, TimeSpan.Zero);
    private static readonly byte[] WrappingKey = Enumerable.Repeat((byte)6, 32).ToArray();
    private readonly string _directory = Path.Combine(Path.GetTempPath(), "rechunk-audit-pii-" + Guid.NewGuid().ToString("N"));
    private readonly string _path;

    public AuditPiiScanCheckTests()
    {
        Directory.CreateDirectory(_directory);
        _path = Path.Combine(_directory, "vectors.db");
    }

    [Fact]
    public async Task Clean_ingest_and_erasure_audit_events_pass()
    {
        var store = new InMemoryRevisionStore();
        await using var sink = Open();
        var log = new InMemoryAuditLog();
        foreach (var auditEvent in CleanEvents())
        {
            await log.AppendAsync(auditEvent);
        }

        var report = await RunAsync(Context(store, sink) with { Audit = log });

        Assert.True(report.Passed);
        Assert.Empty(report.Violations);
        Assert.Equal(new[] { "audit-pii-scan" }, report.ChecksRun);
    }

    [Fact]
    public async Task Leaked_synthetic_email_fails_and_names_the_entry_and_field()
    {
        var store = new InMemoryRevisionStore();
        await using var sink = Open();
        var leaked = CleanEvents()[0] with { Reason = "wrote " + AliceEmail };

        var report = await RunAsync(Context(store, sink) with { AuditEvents = new[] { leaked } });

        Assert.False(report.Passed);
        var violation = Assert.Single(report.Violations);
        Assert.Equal("audit-pii-scan", violation.Check);
        Assert.Equal("raw-pii", violation.Code);
        Assert.Equal(leaked.Id, violation.Subject);
        Assert.Contains(leaked.Id, violation.Message, StringComparison.Ordinal);
        Assert.Contains("email", violation.Message, StringComparison.Ordinal);
        Assert.Contains("Reason", violation.Message, StringComparison.Ordinal);
        Assert.DoesNotContain(AliceEmail, violation.Message, StringComparison.OrdinalIgnoreCase);
    }

    [Fact]
    public async Task Leaked_synthetic_ssn_in_a_serialized_line_fails()
    {
        var store = new InMemoryRevisionStore();
        await using var sink = Open();
        var line = AuditEventJson.Serialize(CleanEvents()[0])[..^1] + ",\"note\":\"SSN " + SyntheticSsn + "\"}";

        var report = await RunAsync(Context(store, sink) with { AuditLines = new[] { line } });

        Assert.False(report.Passed);
        var violation = Assert.Single(report.Violations);
        Assert.Equal("raw-pii", violation.Code);
        Assert.Equal("line-0", violation.Subject);
        Assert.Contains("ssn", violation.Message, StringComparison.Ordinal);
        Assert.Contains("serialized", violation.Message, StringComparison.Ordinal);
        Assert.DoesNotContain(SyntheticSsn, violation.Message, StringComparison.Ordinal);
    }

    [Fact]
    public async Task Leaked_canary_token_fails_without_echoing_the_secret()
    {
        var store = new InMemoryRevisionStore();
        await using var sink = Open();
        var leaked = CleanEvents()[1] with { Actor = "support " + Canary.ToUpperInvariant() };

        var report = await RunAsync(Context(store, sink) with { AuditEvents = new[] { leaked } });

        Assert.False(report.Passed);
        var violation = Assert.Single(report.Violations);
        Assert.Equal("canary-leak", violation.Code);
        Assert.Equal(leaked.Id, violation.Subject);
        Assert.Contains("canary-0", violation.Message, StringComparison.Ordinal);
        Assert.Contains("Actor", violation.Message, StringComparison.Ordinal);
        Assert.DoesNotContain(Canary, violation.Message, StringComparison.OrdinalIgnoreCase);
    }

    [Fact]
    public async Task Empty_or_null_audit_collection_returns_no_violations()
    {
        var store = new InMemoryRevisionStore();
        await using var sink = Open();
        var checker = new InvariantChecker(new IInvariantCheck[] { new AuditPiiScanCheck() });

        var missing = await checker.RunAsync(new InvariantContext { Scope = Scope, Store = store, Vectors = sink, Now = At });
        var empty = await checker.RunAsync(Context(store, sink) with
        {
            AuditEvents = Array.Empty<AuditEvent>(),
            AuditLines = Array.Empty<string>(),
        });

        Assert.True(missing.Passed);
        Assert.Empty(missing.Violations);
        Assert.True(empty.Passed);
        Assert.Empty(empty.Violations);
    }

    [Fact]
    public async Task Checker_runs_cleanly_alongside_the_three_prior_checks()
    {
        using var keys = await KeysAsync();
        var store = new InMemoryRevisionStore();
        await CommitSubjectAsync(store, "alice", "alice-1");
        await CommitSubjectAsync(store, "bob", "bob-1");
        await using var sink = Open();
        await sink.UpsertAsync(new[] { Chunk("alice", "alice-1"), Chunk("bob", "bob-1") });
        await EraseSubjectAsync(store, sink, "alice", "alice-1");
        var receipt = await SignedAsync(keys, "receipt-alice", "alice", "alice-1", 1);
        var log = new InMemoryAuditLog();
        foreach (var auditEvent in CleanEvents())
        {
            await log.AppendAsync(auditEvent);
        }

        var checker = new InvariantChecker(new IInvariantCheck[]
        {
            new BijectionCheck(),
            new ErasureRemnantCheck(),
            new ReceiptVerificationCheck(),
            new AuditPiiScanCheck(),
        });
        var report = await checker.RunAsync(Context(store, sink) with
        {
            Keys = keys,
            Receipts = new[] { receipt },
            ErasedSubjects = new[] { "alice" },
            ErasedSubjectChunks = new Dictionary<string, IReadOnlyList<ChunkId>>(StringComparer.Ordinal)
            {
                ["alice"] = new[] { new ChunkId("alice-1") },
            },
            Audit = log,
        });

        Assert.True(report.Passed);
        Assert.Empty(report.Violations);
        Assert.Equal(
            new[] { "bijection", "erasure-remnant", "receipt-verification", "audit-pii-scan" },
            report.ChecksRun);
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
        new()
        {
            Scope = Scope,
            Store = store,
            Vectors = sink,
            Now = At,
            PiiDetector = new BuiltInPiiDetector(),
            CanaryTokens = new[] { Canary },
        };

    private static Task<InvariantReport> RunAsync(InvariantContext context) =>
        new InvariantChecker(new IInvariantCheck[] { new AuditPiiScanCheck() }).RunAsync(context);

    private static AuditEvent[] CleanEvents() =>
        new[]
        {
            Event("evt-new", "chunk-new", "doc-1", AuditKind.New, "new text", AuditStages.Embed, "revision"),
            Event("evt-erased", "chunk-old", "doc-1", AuditKind.Erased, "ticket 4711", AuditStages.Erasure, "support") with
            {
                Findings = new[] { new PiiHit(PiiType.Email, 10, 18, PiiPolicy.Mask) },
            },
            Event("evt-receipt", "erasure", string.Empty, AuditKind.SubjectErased, "subject erased", AuditStages.Erasure, "support") with
            {
                Counts = new Dictionary<string, int> { ["chunks"] = 1, ["subject_links"] = 1 },
            },
        };

    private static AuditEvent Event(
        string id, string chunk, string document, AuditKind kind, string reason, string stage, string actor) =>
        new(new ChunkId(chunk), new DocumentId(document), 1, "wiki", At, "chaos-model", kind, reason)
        {
            Id = id,
            Scope = Scope,
            Language = "en",
            Stage = stage,
            Actor = actor,
        };

    private static async Task<LocalWrappedKeyProvider> KeysAsync()
    {
        var keys = new LocalWrappedKeyProvider(WrappingKey.ToArray(), new InMemoryWrappedKeyStore());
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
