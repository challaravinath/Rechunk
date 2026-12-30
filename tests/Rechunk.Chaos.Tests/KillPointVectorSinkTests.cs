namespace Rechunk.Chaos.Tests;

public sealed class KillPointVectorSinkTests : IDisposable
{
    private static readonly TimeSpan Wait = TimeSpan.FromSeconds(10);
    private readonly string _directory = Path.Combine(Path.GetTempPath(), "rechunk-chaos-kill-" + Guid.NewGuid().ToString("N"));
    private readonly string _vectorPath;

    public KillPointVectorSinkTests()
    {
        Directory.CreateDirectory(_directory);
        _vectorPath = Path.Combine(_directory, "vectors.db");
    }


    [Fact]
    public async Task Kill_before_upsert_leaves_the_inner_sink_empty()
    {
        await using var inner = Open();
        var park = new ParkGate();
        var signal = new StringWriter();
        var sink = Sink(inner, Fault(0, FaultKind.KillBeforeUpsert), signal, park);
        sink.BeginOperation(0);

        var upsert = sink.UpsertAsync(new[] { Chunk("before") }).AsTask();
        await park.Reached.WaitAsync(Wait);

        Assert.False(upsert.IsCompleted);
        Assert.True(sink.CurrentFaultFired);
        Assert.Equal(0, await inner.CountAsync());
        Assert.True(KillPointVectorSink.TryParseKillSignal(signal.ToString().TrimEnd(), out var parsed));
        Assert.Equal(new KillSignal(1, 0, FaultKind.KillBeforeUpsert), parsed);

        park.Release();
        await upsert.WaitAsync(Wait);
        Assert.Equal(0, await inner.CountAsync());
    }

    [Fact]
    public async Task Kill_after_upsert_is_visible_from_a_second_sink_while_parked()
    {
        await using var inner = Open();
        var park = new ParkGate();
        var signal = new StringWriter();
        var sink = Sink(inner, Fault(0, FaultKind.KillAfterUpsert), signal, park);
        sink.BeginOperation(0);
        var chunk = Chunk("after");

        var upsert = sink.UpsertAsync(new[] { chunk }).AsTask();
        await park.Reached.WaitAsync(Wait);

        Assert.False(upsert.IsCompleted);
        Assert.True(sink.CurrentFaultFired);
        await using (var reader = Open())
        {
            Assert.Equal(1, await reader.CountAsync());
            var stored = await reader.FindAsync("docs", chunk.Id);
            Assert.NotNull(stored);
            Assert.Equal(chunk.Text, stored!.Text);
        }

        Assert.True(KillPointVectorSink.TryParseKillSignal(signal.ToString().TrimEnd(), out var parsed));
        Assert.Equal(new KillSignal(1, 0, FaultKind.KillAfterUpsert), parsed);
        park.Release();
        await upsert.WaitAsync(Wait);
    }

    [Fact]
    public async Task Delays_run_in_order_with_the_scheduled_duration()
    {
        var inner = new RecordingSink();
        var delays = new List<int>();
        var order = new List<string>();
        var sink = new KillPointVectorSink(
            inner,
            1,
            new[] { Fault(0, FaultKind.DelayBeforeUpsert, 7), Fault(1, FaultKind.DelayAfterUpsert, 11) },
            new StringWriter(),
            (ms, _) =>
            {
                delays.Add(ms);
                order.Add("delay-" + ms);
                return Task.CompletedTask;
            });

        sink.BeginOperation(0);
        inner.OnUpsert = () => order.Add("upsert-0");
        await sink.UpsertAsync(new[] { Chunk("d0") });
        Assert.True(sink.CurrentFaultFired);
        Assert.Equal(new[] { "delay-7", "upsert-0" }, order);

        sink.BeginOperation(1);
        inner.OnUpsert = () => order.Add("upsert-1");
        await sink.UpsertAsync(new[] { Chunk("d1") });
        Assert.True(sink.CurrentFaultFired);
        Assert.Equal(new[] { 7, 11 }, delays);
        Assert.Equal(new[] { "delay-7", "upsert-0", "upsert-1", "delay-11" }, order);
        Assert.Equal(2, inner.Upserts);
    }

    [Fact]
    public async Task No_fault_and_KillAfterCommit_pass_through()
    {
        var inner = new RecordingSink();
        var signal = new StringWriter();
        var sink = new KillPointVectorSink(
            inner, 1, new[] { Fault(1, FaultKind.KillAfterCommit) }, signal, NeverDelay);

        sink.BeginOperation(0);
        await sink.UpsertAsync(new[] { Chunk("plain") });
        Assert.False(sink.CurrentFaultFired);

        sink.BeginOperation(1);
        await sink.UpsertAsync(new[] { Chunk("commit") });
        Assert.False(sink.CurrentFaultFired);
        Assert.Equal(2, inner.Upserts);
        Assert.Equal(string.Empty, signal.ToString());

        await sink.DeleteAsync("docs", new[] { new ChunkId("plain") });
        Assert.Equal(1, inner.Deletes);
        var ids = new List<string>();
        await foreach (var id in sink.ListIdsAsync("docs"))
        {
            ids.Add(id.Value);
        }

        Assert.Equal(new[] { "commit" }, ids);
    }

    [Fact]
    public async Task A_fault_fires_once_when_the_same_operation_upserts_again()
    {
        var inner = new RecordingSink();
        var delays = 0;
        var sink = new KillPointVectorSink(
            inner,
            1,
            new[] { Fault(0, FaultKind.DelayAfterUpsert, 4) },
            new StringWriter(),
            (_, _) =>
            {
                delays++;
                return Task.CompletedTask;
            });

        sink.BeginOperation(0);
        await sink.UpsertAsync(new[] { Chunk("one") });
        await sink.UpsertAsync(new[] { Chunk("two") });

        Assert.True(sink.CurrentFaultFired);
        Assert.Equal(1, delays);
        Assert.Equal(2, inner.Upserts);
    }

    [Fact]
    public void A_skipped_upsert_is_reported_as_not_fired()
    {
        var sink = new KillPointVectorSink(
            new RecordingSink(), 1, new[] { Fault(0, FaultKind.KillBeforeUpsert) }, new StringWriter(), parkAsync: () => Task.CompletedTask);

        sink.BeginOperation(0);

        Assert.Equal(0, sink.CurrentOperationIndex);
        Assert.False(sink.CurrentFaultFired);
    }

    [Theory]
    [InlineData(FaultKind.KillAfterUpsert)]
    [InlineData(FaultKind.DelayAfterUpsert)]
    public async Task A_failed_inner_upsert_does_not_fire_an_after_fault(FaultKind kind)
    {
        var inner = new RecordingSink { FailUpsert = new IOException("vector store is down") };
        var signal = new StringWriter();
        var delays = 0;
        var park = new ParkGate();
        var sink = new KillPointVectorSink(
            inner,
            1,
            new[] { Fault(0, kind, kind == FaultKind.DelayAfterUpsert ? 9 : 0) },
            signal,
            (_, _) =>
            {
                delays++;
                return Task.CompletedTask;
            },
            park.Park);

        sink.BeginOperation(0);
        var error = await Assert.ThrowsAsync<IOException>(() => sink.UpsertAsync(new[] { Chunk("fail") }).AsTask());

        Assert.Equal("vector store is down", error.Message);
        Assert.False(sink.CurrentFaultFired);
        Assert.Equal(0, delays);
        Assert.False(park.Reached.IsCompleted);
        Assert.Equal(string.Empty, signal.ToString());
        Assert.Equal(0, inner.Upserts);
    }

    [Fact]
    public async Task A_cancelled_token_does_not_end_a_parked_kill()
    {
        var park = new ParkGate();
        var sink = Sink(new RecordingSink(), Fault(0, FaultKind.KillBeforeUpsert), new StringWriter(), park);
        sink.BeginOperation(0);
        using var cts = new CancellationTokenSource();

        var upsert = sink.UpsertAsync(new[] { Chunk("hold") }, cts.Token).AsTask();
        await park.Reached.WaitAsync(Wait);
        cts.Cancel();

        Assert.False(upsert.IsCompleted);
        park.Release();
        await upsert.WaitAsync(Wait);
    }

    [Fact]
    public void Kill_signal_round_trips_and_junk_is_rejected()
    {
        foreach (var kind in new[] { FaultKind.KillBeforeUpsert, FaultKind.KillAfterUpsert, FaultKind.KillAfterCommit })
        {
            var line = KillPointVectorSink.FormatKillSignal(2, 5, kind);
            Assert.Equal("chaos-kill worker=2 operation=5 kind=" + kind, line);
            Assert.True(KillPointVectorSink.TryParseKillSignal(line, out var parsed));
            Assert.Equal(new KillSignal(2, 5, kind), parsed);
        }

        Assert.False(KillPointVectorSink.TryParseKillSignal(null, out _));
        Assert.False(KillPointVectorSink.TryParseKillSignal("", out _));
        Assert.False(KillPointVectorSink.TryParseKillSignal("chaos-kill worker=2 operation=5 kind=DelayAfterUpsert", out _));
        Assert.False(KillPointVectorSink.TryParseKillSignal("chaos-kill worker=2 operation=5 kind=killAfterUpsert", out _));
        Assert.False(KillPointVectorSink.TryParseKillSignal("chaos-kill worker=-1 operation=5 kind=KillAfterUpsert", out _));
        Assert.False(KillPointVectorSink.TryParseKillSignal("chaos-kill worker=2 operation=5", out _));
        Assert.False(KillPointVectorSink.TryParseKillSignal("ready", out _));
        Assert.False(KillPointVectorSink.TryParseKillSignal("chaos-kill worker=2 operation=5 kind=KillAfterUpsert extra", out _));
        Assert.Throws<ArgumentOutOfRangeException>(() => KillPointVectorSink.FormatKillSignal(0, 0, FaultKind.DelayBeforeUpsert));
        Assert.Throws<ArgumentOutOfRangeException>(() => KillPointVectorSink.FormatKillSignal(-1, 0, FaultKind.KillAfterCommit));
    }

    [Fact]
    public async Task Invalid_input_is_rejected()
    {
        var inner = new RecordingSink();
        var signal = new StringWriter();
        var faults = new[] { Fault(0, FaultKind.KillBeforeUpsert) };

        Assert.Throws<ArgumentNullException>(() => new KillPointVectorSink(null!, 1, faults, signal));
        Assert.Throws<ArgumentNullException>(() => new KillPointVectorSink(inner, 1, null!, signal));
        Assert.Throws<ArgumentNullException>(() => new KillPointVectorSink(inner, 1, faults, null!));
        Assert.Throws<ArgumentOutOfRangeException>(() => new KillPointVectorSink(inner, -1, faults, signal));
        Assert.Throws<ArgumentException>(() => new KillPointVectorSink(inner, 1, new[] { Fault(0, FaultKind.KillBeforeUpsert) with { WorkerIndex = 2 } }, signal));
        Assert.Throws<ArgumentException>(() => new KillPointVectorSink(inner, 1, new[] { Fault(0, FaultKind.None) }, signal));
        Assert.Throws<ArgumentException>(() => new KillPointVectorSink(inner, 1, new[] { Fault(0, FaultKind.KillBeforeUpsert), Fault(0, FaultKind.KillAfterUpsert) }, signal));
        Assert.Throws<ArgumentOutOfRangeException>(() => new KillPointVectorSink(inner, 1, new[] { Fault(0, FaultKind.DelayBeforeUpsert, -1) }, signal));
        Assert.Throws<ArgumentOutOfRangeException>(() => new KillPointVectorSink(inner, 1, new[] { Fault(0, FaultKind.KillAfterUpsert, 3) }, signal));

        var sink = new KillPointVectorSink(inner, 1, faults, signal, parkAsync: () => Task.CompletedTask);
        Assert.Throws<ArgumentOutOfRangeException>(() => sink.BeginOperation(-1));
        await Assert.ThrowsAsync<InvalidOperationException>(() => sink.UpsertAsync(new[] { Chunk("early") }).AsTask());
        sink.BeginOperation(0);
        await Assert.ThrowsAsync<ArgumentNullException>(() => sink.UpsertAsync(null!).AsTask());
    }

    [Fact]
    public async Task Parked_ingest_leaves_the_claim_uncommitted()
    {
        var store = new InMemoryFingerprintStore();
        await using var inner = Open();
        var park = new ParkGate();
        var sink = Sink(inner, Fault(0, FaultKind.KillAfterUpsert), new StringWriter(), park);
        var pipeline = RechunkPipeline.CreateBuilder().UseFingerprintStore(store)
            .Configure(o => { o.Failures.MaxAttempts = 3; o.Failures.RetryDelay = TimeSpan.Zero; }).Build();
        var ingestor = new ChunkIngestor(pipeline, new FixedEmbedder(), sink, new InMemoryDeadLetterStore());
        const string text = "chaos kill point leaves this claim pending until commit";
        var hash = new ChunkFingerprinter(new RechunkOptions()).Compute(text).ExactHash;

        sink.BeginOperation(0);
        var ingest = ingestor.IngestAsync(new IngestRequest("docs", new DocumentId("doc-1"), new[] { new ChunkInput(0, text) }, "worker-1")).AsTask();
        await park.Reached.WaitAsync(Wait);

        Assert.False(ingest.IsCompleted);
        Assert.True(sink.CurrentFaultFired);
        Assert.Equal(1, await inner.CountAsync());
        Assert.Null(await store.Exact.FindAsync("docs", hash));
        var other = await pipeline.DeduplicateAsync("docs", new[] { new ChunkInput(0, text) }, new DedupClaimOptions("worker-2", TimeSpan.FromMinutes(5)));
        Assert.Equal(DedupOutcome.InFlight, Assert.Single(other.Decisions).Outcome);

        park.Release();
        var result = await ingest.WaitAsync(Wait);
        Assert.Equal(1, result.Embedded);
        Assert.NotNull(await store.Exact.FindAsync("docs", hash));
    }

    public void Dispose()
    {
        if (Directory.Exists(_directory))
        {
            Directory.Delete(_directory, recursive: true);
        }
    }

    private SqliteChaosVectorSink Open() => new(_vectorPath);

    private static KillPointVectorSink Sink(IVectorSink inner, ScheduledFault fault, TextWriter signal, ParkGate park) =>
        new(inner, 1, new[] { fault }, signal, NeverDelay, park.Park);

    private static ScheduledFault Fault(int operation, FaultKind kind, int delayMs = 0) =>
        new(1, operation, kind, delayMs);

    private static Task NeverDelay(int delayMs, CancellationToken ct) => Task.CompletedTask;

    private static EmbeddedChunk Chunk(string id) =>
        new(new ChunkId(id), new DocumentId("document-" + id), 1, "text-" + id, new[] { 1f, 0.5f }, "chaos-model", "docs", "en");

    private sealed class ParkGate
    {
        private readonly TaskCompletionSource _reached = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private readonly TaskCompletionSource _release = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public Task Reached => _reached.Task;

        public Task Park()
        {
            _reached.TrySetResult();
            return _release.Task;
        }

        public void Release() => _release.TrySetResult();
    }

    private sealed class RecordingSink : IVectorSink
    {
        private readonly Dictionary<string, EmbeddedChunk> _stored = new(StringComparer.Ordinal);

        public int Upserts { get; private set; }

        public int Deletes { get; private set; }

        public Exception? FailUpsert { get; init; }

        public Action? OnUpsert { get; set; }

        public ValueTask UpsertAsync(IReadOnlyList<EmbeddedChunk> chunks, CancellationToken ct = default)
        {
            if (FailUpsert is not null)
            {
                throw FailUpsert;
            }

            Upserts++;
            OnUpsert?.Invoke();
            foreach (var chunk in chunks)
            {
                _stored[chunk.Id.Value] = chunk;
            }

            return ValueTask.CompletedTask;
        }

        public ValueTask DeleteAsync(string scope, IReadOnlyList<ChunkId> ids, CancellationToken ct = default)
        {
            Deletes++;
            foreach (var id in ids) _stored.Remove(id.Value);
            return ValueTask.CompletedTask;
        }

        public async IAsyncEnumerable<ChunkId> ListIdsAsync(
            string scope, [System.Runtime.CompilerServices.EnumeratorCancellation] CancellationToken ct = default)
        {
            await Task.CompletedTask.ConfigureAwait(false);
            foreach (var id in _stored.Keys.OrderBy(value => value, StringComparer.Ordinal)) yield return new ChunkId(id);
        }
    }

    private sealed class FixedEmbedder : IChunkEmbedder
    {
        public string ModelId => "chaos-model";

        public ValueTask<IReadOnlyList<ReadOnlyMemory<float>>> EmbedAsync(IReadOnlyList<string> texts, CancellationToken ct = default) =>
            ValueTask.FromResult<IReadOnlyList<ReadOnlyMemory<float>>>(texts.Select(_ => (ReadOnlyMemory<float>)new float[] { 1f, 0.5f }).ToList());
    }
}
