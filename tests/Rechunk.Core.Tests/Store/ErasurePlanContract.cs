using Rechunk.Storage.Redis;
using Rechunk.Storage.SqlServer;
using Rechunk.Storage.Sqlite;

namespace Rechunk.Core.Tests.Store;

/// <summary>
/// The durable erasure plan, on every backend. A sink failure leaves the plan, a later resume finishes it, and a finished
/// plan returns the same signed receipt.
/// </summary>
public abstract class ErasurePlanContract : IDisposable
{
    protected const string Scope = "tenant-erase";

    private readonly ManualTimeProvider _clock = new();
    private readonly List<IDisposable> _held = new();
    private static readonly byte[] WrappingKey = Enumerable.Repeat((byte)9, 32).ToArray();

    protected abstract ErasureRig Open(RechunkOptions options, TimeProvider time, LocalWrappedKeyProvider keys);

    protected static ErasureRig Build(
        RechunkOptions options,
        TimeProvider time,
        LocalWrappedKeyProvider keys,
        IFingerprintStore fingerprints,
        IRevisionStore revisions,
        ISubjectIndex subjects,
        IErasurePlanStore plans,
        IDeadLetterStore letters,
        IAuditLog audit,
        Action? release)
    {
        var pipeline = new RechunkPipeline(
            options,
            new ChunkFingerprinter(options),
            fingerprints.Exact,
            null,
            fingerprints.SimHash,
            fingerprints.MinHash,
            fingerprints,
            keys,
            subjects,
            revisions,
            new AuditWriter(audit, time: time),
            plans);
        var tracker = new RevisionTracker(pipeline, revisions, letters, audit, time: time, plans: plans);
        return new ErasureRig
        {
            Tracker = tracker,
            Pipeline = pipeline,
            Plans = plans,
            Subjects = subjects,
            Revisions = revisions,
            DeadLetters = letters,
            Audit = audit,
            Embedder = new ScriptedEmbedder(),
            Keys = keys,
            Release = release,
        };
    }

    public virtual void Dispose()
    {
        foreach (var item in _held)
        {
            item.Dispose();
        }
    }

    [SkippableFact]
    public async Task A_sink_failure_mid_batch_leaves_a_plan_that_a_later_resume_finishes()
    {
        var rig = await StartAsync();
        var sink = new RecordingSink();
        var subject = new SubjectRef(SubjectKinds.Customer, "cust-42");
        var first = string.Join(' ', TestText.Words(3, 40));
        var second = string.Join(' ', TestText.Words(9, 40));
        await rig.Tracker.ReviseAsync(
            new DocumentId("handbook"),
            Scope,
            new[]
            {
                new ChunkInput(0, first) { Subjects = new[] { subject } },
                new ChunkInput(1, second) { Subjects = new[] { subject } },
            },
            rig.Embedder,
            sink,
            source: "wiki");
        Assert.Equal(2, sink.StoredIds.Count);

        var plan = await rig.Tracker.PlanErasureAsync(
            new ErasureRequest(Scope, ErasureTargetKind.Subject, "ticket 12", "support", Subject: subject, BatchSize: 1));
        Assert.Equal(ErasurePlanStatus.Planned, plan.Status);
        Assert.Equal(2, plan.RemainingTargets.Count());

        var deletes = 0;
        sink.OnDelete = _ => Interlocked.Increment(ref deletes) >= 2 ? new IOException("vector store is down") : null;
        await Assert.ThrowsAnyAsync<Exception>(async () => await rig.Tracker.ResumeErasureAsync(Scope, plan.Id, sink));

        var pending = await rig.Tracker.ListIncompleteErasuresAsync(Scope);
        var found = Assert.Single(pending);
        Assert.Equal(plan.Id, found.Id);
        Assert.NotEqual(ErasurePlanStatus.Completed, found.Status);
        Assert.Equal(1, found.Chunks.Count(c => c.Role == ErasureChunkRole.Target && c.Done));
        Assert.Single(sink.StoredIds);

        sink.OnDelete = null;
        var restarted = Restart(rig);
        await restarted.ResumeErasureAsync(Scope, plan.Id, sink);
        var outcome = await restarted.ConfirmErasureAsync(Scope, plan.Id);

        Assert.NotNull(outcome.Receipt);
        Assert.True(outcome.Receipt!.Available);
        Assert.Equal(2, outcome.Receipt.ChunksRemoved);
        Assert.True(await rig.Pipeline.VerifyErasureReceiptAsync(Scope, outcome.Receipt));
        Assert.False(await rig.Pipeline.VerifyErasureReceiptAsync(Scope, outcome.Receipt with { ChunksRemoved = outcome.Receipt.ChunksRemoved + 1 }));
        Assert.Empty(sink.StoredIds);
        await AssertGone(rig, subject, outcome.Receipt.ChunkIds);
        Assert.Empty(await restarted.ListIncompleteErasuresAsync(Scope));

        var calls = sink.DeleteCalls;
        var resumed = await restarted.ResumeErasureAsync(Scope, plan.Id, sink);
        var confirmed = await restarted.ConfirmErasureAsync(Scope, plan.Id);
        Assert.Equal(outcome.Receipt.Id, resumed.Receipt!.Id);
        Assert.Equal(outcome.Receipt.Signature, resumed.Receipt.Signature);
        Assert.Equal(outcome.Receipt.Id, confirmed.Receipt!.Id);
        Assert.Equal(outcome.Receipt.Signature, confirmed.Receipt.Signature);
        Assert.Equal(calls, sink.DeleteCalls);
    }

    [SkippableFact]
    public async Task A_revision_during_an_erasure_plan_does_not_keep_the_erased_chunks()
    {
        var rig = await StartAsync();
        var sink = new RecordingSink();
        var subject = new SubjectRef(SubjectKinds.Customer, "cust-42");
        var text = string.Join(' ', TestText.Words(4, 40));
        var document = new DocumentId("handbook");
        await rig.Tracker.ReviseAsync(
            document,
            Scope,
            new[] { new ChunkInput(0, text) { Subjects = new[] { subject } } },
            rig.Embedder,
            sink,
            source: "wiki");
        var stored = Assert.Single(sink.StoredIds);

        var plan = await rig.Tracker.PlanErasureAsync(
            new ErasureRequest(Scope, ErasureTargetKind.Subject, "ticket 13", "support", Subject: subject, BatchSize: 1));
        var blocked = await rig.Tracker.ReviseAsync(
            document,
            Scope,
            new[] { new ChunkInput(0, text) { Subjects = new[] { subject } } },
            rig.Embedder,
            sink,
            source: "wiki");
        Assert.Equal(RevisionStatus.Blocked, blocked.Status);

        var other = await rig.Tracker.ReviseAsync(
            new DocumentId("copy"),
            Scope,
            new[] { new ChunkInput(0, text) { Subjects = new[] { subject } } },
            rig.Embedder,
            sink,
            source: "wiki");
        Assert.Equal(RevisionStatus.Blocked, other.Status);
        Assert.Equal(new[] { stored }, sink.StoredIds);

        await rig.Tracker.ResumeErasureAsync(Scope, plan.Id, sink);
        var outcome = await rig.Tracker.ConfirmErasureAsync(Scope, plan.Id);
        Assert.NotNull(outcome.Receipt);
        Assert.True(await rig.Pipeline.VerifyErasureReceiptAsync(Scope, outcome.Receipt!));
        Assert.Empty(sink.StoredIds);
        await AssertGone(rig, subject, outcome.Receipt.ChunkIds);

        var fresh = string.Join(' ', TestText.Words(11, 40));
        var later = await rig.Tracker.ReviseAsync(
            new DocumentId("after"),
            Scope,
            new[] { new ChunkInput(0, fresh) },
            rig.Embedder,
            sink,
            source: "wiki");
        Assert.Equal(RevisionStatus.Applied, later.Status);
        Assert.Single(sink.StoredIds);
        Assert.DoesNotContain(stored, sink.StoredIds);
    }

    private async Task<ErasureRig> StartAsync()
    {
        var keys = new LocalWrappedKeyProvider(WrappingKey.ToArray(), new InMemoryWrappedKeyStore());
        await keys.CreateAsync(Scope);
        var options = new RechunkOptions { KeyProvider = keys };
        options.SimHash.Enabled = true;
        options.MinHash.Enabled = true;
        options.Revisions.ConflictDelay = TimeSpan.Zero;
        options.Revisions.ErasureBatchSize = 1;
        var rig = Open(options, _clock, keys);
        _held.Add(rig);
        return rig;
    }

    private RevisionTracker Restart(ErasureRig rig) =>
        new(rig.Pipeline, rig.Revisions, rig.DeadLetters, rig.Audit, time: _clock, plans: rig.Plans);

    private static async Task AssertGone(ErasureRig rig, SubjectRef subject, IReadOnlyList<string> chunkIds)
    {
        var key = await rig.Keys.GetRequiredAsync(Scope);
        var keyed = SubjectIds.TryKey(subject.Kind, subject.Value, key);
        Assert.NotNull(keyed);
        Assert.Equal(0, await rig.Subjects.CountAsync(Scope, keyed.Value));
        foreach (var id in chunkIds)
        {
            Assert.Null(await rig.Revisions.GetRefAsync(Scope, new ChunkId(id)));
            Assert.Equal(0, await rig.Subjects.CountLinksAsync(Scope, new ChunkId(id)));
        }
    }

    protected sealed class ErasureRig : IDisposable
    {
        public required RevisionTracker Tracker { get; init; }

        public required RechunkPipeline Pipeline { get; init; }

        public required IErasurePlanStore Plans { get; init; }

        public required ISubjectIndex Subjects { get; init; }

        public required IRevisionStore Revisions { get; init; }

        public required IDeadLetterStore DeadLetters { get; init; }

        public required IAuditLog Audit { get; init; }

        public required ScriptedEmbedder Embedder { get; init; }

        public required LocalWrappedKeyProvider Keys { get; init; }

        public Action? Release { get; init; }

        public void Dispose() => Release?.Invoke();
    }
}

public sealed class InMemoryErasurePlanTests : ErasurePlanContract
{
    protected override ErasureRig Open(RechunkOptions options, TimeProvider time, LocalWrappedKeyProvider keys)
    {
        var fingerprints = new InMemoryFingerprintStore(options, time, keys);
        var revisions = new InMemoryRevisionStore();
        var subjects = new InMemorySubjectIndex();
        var plans = new InMemoryErasurePlanStore();
        var letters = new InMemoryDeadLetterStore();
        var audit = new InMemoryAuditLog();
        return Build(options, time, keys, fingerprints, revisions, subjects, plans, letters, audit, null);
    }
}

public sealed class SqliteErasurePlanTests : ErasurePlanContract
{
    protected override ErasureRig Open(RechunkOptions options, TimeProvider time, LocalWrappedKeyProvider keys)
    {
        var file = new TempSqlite();
        var fingerprints = new BackedFingerprintStore(new SqliteFingerprintBackend(file.ConnectionString), options, time);
        var revisions = new SqliteRevisionStore(file.ConnectionString);
        var subjects = new SqliteSubjectIndex(file.ConnectionString);
        var plans = new SqliteErasurePlanStore(file.ConnectionString);
        var letters = new SqliteDeadLetterStore(file.ConnectionString);
        var audit = new SqliteAuditLog(file.ConnectionString);
        return Build(options, time, keys, fingerprints, revisions, subjects, plans, letters, audit, file.Dispose);
    }

    [Fact]
    public async Task An_older_sqlite_file_gains_the_erasure_tables()
    {
        using var file = new TempSqlite();
        await using (var connection = new Microsoft.Data.Sqlite.SqliteConnection(file.ConnectionString))
        {
            await connection.OpenAsync();
            await using var command = connection.CreateCommand();
            command.CommandText = """
                CREATE TABLE rechunk_doc (
                    scope TEXT NOT NULL,
                    document TEXT NOT NULL,
                    revision INTEGER NOT NULL,
                    updated_at INTEGER NOT NULL,
                    PRIMARY KEY (scope, document)
                );
                """;
            await command.ExecuteNonQueryAsync();
        }

        var plans = new SqliteErasurePlanStore(file.ConnectionString);
        var now = DateTimeOffset.UnixEpoch;
        var plan = new ErasurePlan
        {
            Id = "plan-old",
            Scope = "legacy",
            Kind = ErasureTargetKind.Document,
            Selector = "document:handbook\n",
            DocumentId = "handbook",
            Reason = "ticket 1",
            RequestedBy = "support",
            Status = ErasurePlanStatus.Planned,
            CreatedAt = now,
            UpdatedAt = now,
            BatchSize = 1,
            Chunks = new[] { new ErasurePlanChunk("chunk-1", ErasureChunkRole.Target, false, "handbook", "wiki") },
            DocumentsToClear = new[] { new ErasurePlanDocument("handbook", false) },
        };
        var stored = await plans.CreateAsync(plan);
        var loaded = await plans.GetAsync("legacy", stored.Id);
        Assert.NotNull(loaded);
        Assert.Equal("chunk-1", Assert.Single(loaded!.Chunks).Id);
        Assert.False(loaded.Chunks[0].Done);
        Assert.True(await plans.IsChunkFrozenAsync("legacy", "chunk-1"));
        Assert.True(await plans.IsDocumentFrozenAsync("legacy", "handbook"));

        var again = new SqliteErasurePlanStore(file.ConnectionString);
        Assert.Equal(stored.Id, (await again.GetAsync("legacy", stored.Id))!.Id);
    }
}

public sealed class RedisErasurePlanTests : ErasurePlanContract
{
    protected override ErasureRig Open(RechunkOptions options, TimeProvider time, LocalWrappedKeyProvider keys)
    {
        var redis = new RedisTestEnvironment();
        var storage = new RedisStorageOptions { KeyPrefix = redis.Prefix };
        var fingerprints = new BackedFingerprintStore(new RedisFingerprintBackend(redis.Redis, storage), options, time);
        var revisions = new RedisRevisionStore(redis.Redis, storage);
        var subjects = new RedisSubjectIndex(redis.Redis, storage);
        var plans = new RedisErasurePlanStore(redis.Redis, storage);
        var letters = new RedisDeadLetterStore(redis.Redis, storage);
        var audit = new RedisAuditLog(redis.Redis, storage);
        return Build(options, time, keys, fingerprints, revisions, subjects, plans, letters, audit, redis.Dispose);
    }
}

public sealed class SqlServerErasurePlanTests : ErasurePlanContract
{
    protected override ErasureRig Open(RechunkOptions options, TimeProvider time, LocalWrappedKeyProvider keys)
    {
        var env = new SqlServerTestEnvironment();
        var sql = env.Options;
        var fingerprints = new BackedFingerprintStore(new SqlServerFingerprintBackend(sql), options, time);
        var revisions = new SqlServerRevisionStore(sql);
        var subjects = new SqlServerSubjectIndex(sql);
        var plans = new SqlServerErasurePlanStore(sql);
        var letters = new SqlServerDeadLetterStore(sql);
        var audit = new SqlServerAuditLog(sql);
        return Build(options, time, keys, fingerprints, revisions, subjects, plans, letters, audit, env.Dispose);
    }
}

