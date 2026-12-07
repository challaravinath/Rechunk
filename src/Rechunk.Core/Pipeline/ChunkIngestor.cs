using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;

namespace Rechunk;

/// <summary>A batch of chunks from one document. Holder names this piece of work, the queue message id is a good one.</summary>
public sealed record IngestRequest(
    string? Scope,
    DocumentId Document,
    IReadOnlyList<ChunkInput> Chunks,
    string? Holder = null,
    int Revision = 1,
    IReadOnlySet<ChunkId>? NearExclude = null,
    string? Source = null)
{
    /// <summary>People this document is about. They are linked to every chunk of the request that ends up stored.</summary>
    public IReadOnlyList<SubjectRef>? Subjects { get; init; }
}

public enum ChunkStatus
{
    /// <summary>The chunk was embedded, written and committed under its own id.</summary>
    Stored,

    /// <summary>A copy of a chunk that is stored. Target says which one.</summary>
    Duplicate,

    /// <summary>Another worker holds the same text right now. Try again later.</summary>
    InFlight,

    /// <summary>The chunk went to the dead letter store, or it waited for a chunk that did.</summary>
    Failed,

    /// <summary>A PII finding with the Block policy kept the chunk out. Nothing of it was stored.</summary>
    Blocked,
}

/// <summary>
/// What became of one chunk of a request. Target is the id the chunk is stored under, which is the chunk's own id unless
/// it is a duplicate. Matched is the chunk it was found to duplicate: set for a duplicate, and for a stored chunk that was
/// flagged. Findings are the PII findings, types and spans only.
/// </summary>
public sealed record ChunkOutcome(
    int Ordinal,
    ChunkId Id,
    ChunkId Target,
    string? Language,
    ChunkStatus Status,
    ChunkId? Matched = null,
    MatchStage? Stage = null,
    IReadOnlyList<PiiHit>? Findings = null)
{
    /// <summary>Subject links written for this chunk, counted by kind. Empty when nothing was linked.</summary>
    public IReadOnlyDictionary<string, int> SubjectCounts { get; init; } = EmptySubjectCounts;

    internal static readonly IReadOnlyDictionary<string, int> EmptySubjectCounts = new Dictionary<string, int>();
}

public sealed record IngestResult(
    string Scope,
    string Holder,
    int Embedded,
    int Duplicates,
    int InFlight,
    IReadOnlyList<DeadLetter> DeadLetters,
    int LostClaims = 0,
    IReadOnlyList<ChunkOutcome>? Chunks = null,
    int Blocked = 0)
{
    /// <summary>One entry per chunk of the request, in the same order.</summary>
    public IReadOnlyList<ChunkOutcome> Outcomes => Chunks ?? Array.Empty<ChunkOutcome>();

    public int DeadLetterCount => DeadLetters.Count;

    /// <summary>True when every chunk is either stored or a duplicate of one that is.</summary>
    public bool IsComplete => InFlight == 0 && DeadLetters.Count == 0;
}

public sealed record ReplayResult(int Attempted, int Succeeded, int Failed, int Deferred, int SkippedNoText);

/// <summary>
/// What an expired-claim sweep did. ClaimsRemoved is how many pending rows were dropped.
/// VectorsDeleted is how many chunk ids were handed to the sink. Failed is how many claims were left because the sink or the store call failed.
/// </summary>
public sealed record ExpiredClaimSweepResult(int ClaimsRemoved, int VectorsDeleted, int Failed);

/// <summary>
/// Runs the whole ingest for a batch of chunks: dedup and claim, embed, write the vectors, commit the claims.
/// A chunk that fails is tried again up to Failures.MaxAttempts times. If it still fails it is written to the dead
/// letter store and its claim is released, so it is never left marked as seen without a vector.
///
/// Without a shared store on the pipeline it still retries and writes dead letters, but a failed chunk stays
/// remembered by the in memory indexes, so use a store when failures matter.
/// </summary>
public sealed class ChunkIngestor
{
    private readonly RechunkPipeline _pipeline;
    private readonly IChunkEmbedder _embedder;
    private readonly IVectorSink _sink;
    private readonly IDeadLetterStore _deadLetters;
    private readonly RechunkOptions _options;
    private readonly ILogger _logger;
    private readonly TimeProvider _time;
    private readonly AuditWriter? _audit;

    public ChunkIngestor(
        RechunkPipeline pipeline,
        IChunkEmbedder embedder,
        IVectorSink sink,
        IDeadLetterStore deadLetters,
        ILogger? logger = null,
        TimeProvider? time = null,
        AuditWriter? audit = null)
    {
        _audit = audit;
        _pipeline = pipeline ?? throw new ArgumentNullException(nameof(pipeline));
        _embedder = embedder ?? throw new ArgumentNullException(nameof(embedder));
        _sink = sink ?? throw new ArgumentNullException(nameof(sink));
        _deadLetters = deadLetters ?? throw new ArgumentNullException(nameof(deadLetters));
        _options = pipeline.Options;
        _logger = logger ?? NullLogger.Instance;
        _time = time ?? TimeProvider.System;
    }

    /// <summary>
    /// Deletes vectors left by a worker that died after the vector write and before commit, then drops those pending claims.
    /// The vector delete runs first. The claim stays until that delete succeeds, so a failed delete can be tried again
    /// and the orphan vector is not forgotten. A committed chunk is left alone, and so is a claim that is still inside its lease.
    /// Pass a null scope to sweep every scope.
    /// </summary>
    public async ValueTask<ExpiredClaimSweepResult> SweepExpiredClaimsAsync(string? scope = null, CancellationToken ct = default)
    {
        if (scope is not null && string.IsNullOrWhiteSpace(scope))
        {
            throw new ArgumentException("Scope cannot be empty.", nameof(scope));
        }

        var store = _pipeline.Store;
        if (store is null)
        {
            return new ExpiredClaimSweepResult(0, 0, 0);
        }

        const int batch = 128;
        var removed = 0;
        var deleted = 0;
        var failed = 0;
        while (true)
        {
            ct.ThrowIfCancellationRequested();
            var now = _time.GetUtcNow();
            var page = await store.ListExpiredClaimsAsync(scope, now, batch, ct).ConfigureAwait(false);
            if (page.Count == 0)
            {
                break;
            }

            var progress = 0;
            foreach (var group in page.GroupBy(c => c.Scope, StringComparer.Ordinal))
            {
                var claims = group.ToList();
                var ids = claims.Select(c => c.Id).Distinct().ToList();
                try
                {
                    await _sink.DeleteAsync(group.Key, ids, ct).ConfigureAwait(false);
                }
                catch (Exception ex) when (!(ex is OperationCanceledException && ct.IsCancellationRequested))
                {
                    failed += claims.Count;
                    _logger.LogWarning(
                        "Deleting {Count} vectors for expired claims failed, the claims stay until the next sweep: {Error}",
                        claims.Count, ex.GetType().Name);
                    continue;
                }

                deleted += ids.Count;
                foreach (var claim in claims)
                {
                    try
                    {
                        if (await store.RemoveExpiredClaimAsync(claim, now, ct).ConfigureAwait(false))
                        {
                            removed++;
                            progress++;
                        }
                    }
                    catch (Exception ex) when (!(ex is OperationCanceledException && ct.IsCancellationRequested))
                    {
                        failed++;
                        _logger.LogWarning(
                            "Could not drop the expired claim for chunk {Chunk}, the next sweep tries again: {Error}",
                            Short(claim.Id.Value), ex.GetType().Name);
                    }
                }
            }

            if (progress == 0)
            {
                break;
            }
        }

        return new ExpiredClaimSweepResult(removed, deleted, failed);
    }

    public async ValueTask<IngestResult> IngestAsync(IngestRequest request, CancellationToken ct = default)
    {
        var result = await RunAsync(request, ct).ConfigureAwait(false);
        foreach (var deadLetter in result.DeadLetters)
        {
            await _deadLetters.AddAsync(deadLetter, ct).ConfigureAwait(false);
        }

        return result;
    }

    /// <summary>
    /// Tries the dead letters that match the query again. The text comes from the record when it was stored,
    /// otherwise from textSource (reload the chunk from your own source, it should return the current text).
    /// A record that works now is removed, one that fails again is updated, one that is still being handled by another
    /// worker is left alone.
    /// </summary>
    public async ValueTask<ReplayResult> ReplayAsync(
        DeadLetterQuery query,
        Func<DeadLetter, CancellationToken, ValueTask<string?>>? textSource = null,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(query);
        var items = await _deadLetters.ListAsync(query, ct).ConfigureAwait(false);
        int succeeded = 0, failed = 0, deferred = 0, skipped = 0;

        foreach (var item in items)
        {
            ct.ThrowIfCancellationRequested();
            var text = item.Text;
            if (text is null && textSource is not null)
            {
                text = await textSource(item, ct).ConfigureAwait(false);
            }

            if (text is null)
            {
                skipped++;
                continue;
            }

            var request = new IngestRequest(
                item.Scope,
                item.Document ?? default,
                new[] { new ChunkInput(item.Ordinal, text, item.Language) },
                "replay-" + item.Id);
            var result = await RunAsync(request, ct).ConfigureAwait(false);

            if (result.InFlight > 0)
            {
                deferred++;
            }
            else if (result.DeadLetters.Count > 0)
            {
                var again = result.DeadLetters[0];
                await _deadLetters.AddAsync(
                    item with
                    {
                        Stage = again.Stage,
                        Reason = again.Reason,
                        Attempts = item.Attempts + again.Attempts,
                        FailedAt = again.FailedAt,
                    },
                    ct).ConfigureAwait(false);
                failed++;
            }
            else
            {
                await _deadLetters.RemoveAsync(item.Id, ct).ConfigureAwait(false);
                succeeded++;
            }
        }

        return new ReplayResult(items.Count, succeeded, failed, deferred, skipped);
    }

    private async ValueTask<IngestResult> RunAsync(IngestRequest request, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(request);
        ArgumentNullException.ThrowIfNull(request.Chunks);

        var scope = request.Scope ?? _options.DefaultScope;
        var holder = request.Holder ?? "ingest-" + Guid.NewGuid().ToString("N");
        var max = _options.Failures.MaxAttempts;
        var deadLetters = new List<DeadLetter>();

        // Step 1: dedup and claim. A retry with the same holder gets its own claims back.
        DedupReport? report = null;
        Exception? failure = null;
        for (var attempt = 1; attempt <= max && report is null; attempt++)
        {
            try
            {
                await Pause(attempt, ct).ConfigureAwait(false);
                var chunks = SubjectRefs.MergeOnto(request.Chunks, request.Subjects);
                report = await _pipeline.DeduplicateAsync(scope, chunks, new DedupClaimOptions(holder, null, request.NearExclude), ct).ConfigureAwait(false);
            }
            catch (Exception ex) when (!IsCancelled(ex, ct)
                && ex is not KeyUnavailableException
                && ex is not MixedHashVersionException
                && ex is not System.Security.Cryptography.CryptographicException)
            {
                failure = ex;
                _logger.LogWarning("Dedup failed for {Count} chunks in {Scope}, attempt {Attempt} of {Max}: {Error}",
                    request.Chunks.Count, scope, attempt, max, ex.GetType().Name);
            }
        }

        if (report is null)
        {
            return await DedupFailedAsync(request, scope, holder, failure!, deadLetters, ct).ConfigureAwait(false);
        }

        var todo = report.Decisions
            .Where(d => d.Outcome is DedupOutcome.Unique or DedupOutcome.Flagged)
            .ToList();
        var committedIds = new HashSet<string>(StringComparer.Ordinal);
        var nearLosses = new Dictionary<string, CommitResult>(StringComparer.Ordinal);
        var done = 0;
        var lost = 0;

        try
        {
            if (todo.Count > 0)
            {
                var written = await WithLeaseRenewalAsync(
                    report.Claims, token => WriteAsync(request, scope, todo, deadLetters, token), ct).ConfigureAwait(false);
                var committed = await CommitWrittenAsync(request, scope, written, deadLetters, ct).ConfigureAwait(false);
                foreach (var (decision, status) in committed)
                {
                    if (status is null)
                    {
                        continue;
                    }

                    if (status.Value.Status == CommitStatus.NearDuplicate)
                    {
                        if (await DropLoserVectorAsync(request, scope, decision, deadLetters, ct).ConfigureAwait(false))
                        {
                            nearLosses[decision.Id.Value] = status.Value;
                            _logger.LogDebug(
                                "Chunk {Chunk} in {Scope} lost at commit to near duplicate {Winner}",
                                Short(decision.Id.Value), scope, Short(status.Value.NearDuplicateOf?.Value ?? string.Empty));
                        }

                        continue;
                    }

                    committedIds.Add(decision.Id.Value);
                    done++;
                    if (status.Value.Status == CommitStatus.NotHeld)
                    {
                        lost++;
                    }
                }
            }
        }
        catch (Exception ex) when (IsCancelled(ex, ct))
        {
            await ReleaseAllAsync(report.Claims).ConfigureAwait(false);
            throw;
        }

        var settled = await SettleAliasesAsync(report, committedIds).ConfigureAwait(false);
        var outcomes = await FinishSubjectsAsync(scope, report, committedIds, settled, nearLosses, ct).ConfigureAwait(false);

        var finished = new IngestResult(
            scope, holder, done, report.DuplicateCount + nearLosses.Count, report.InFlightCount, deadLetters, lost,
            outcomes, report.BlockedCount);
        await WriteAuditAsync(request, scope, holder, finished, ct).ConfigureAwait(false);
        return finished;
    }

    // Dedup itself failed. The chunks are scanned once more, if scanning is on, so nothing that came from the raw text is
    // used for an id: with scanning on and the scan not working, the dead letter gets an id that comes from the position
    // and holds no text.
    private async ValueTask<IngestResult> DedupFailedAsync(
        IngestRequest request, string scope, string holder, Exception failure, List<DeadLetter> deadLetters, CancellationToken ct)
    {
        var max = _options.Failures.MaxAttempts;
        IReadOnlyList<ChunkInput> chunks = request.Chunks;
        var safe = !_options.Pii.Enabled;
        if (!safe)
        {
            try
            {
                chunks = await _pipeline.ScanAsync(request.Chunks, ct).ConfigureAwait(false);
                safe = true;
            }
            catch (Exception ex) when (!IsCancelled(ex, ct))
            {
                _logger.LogWarning("The PII scan failed too, the dead letters will carry no text: {Error}", ex.GetType().Name);
            }
        }

        var failed = new List<ChunkOutcome>(chunks.Count);
        var blocked = 0;
        foreach (var chunk in chunks)
        {
            if (chunk.Scan?.Blocked == true)
            {
                blocked++;
                failed.Add(new ChunkOutcome(chunk.Ordinal, new ChunkId(string.Empty), new ChunkId(string.Empty), null, ChunkStatus.Blocked, Findings: chunk.PiiFindings));
                continue;
            }

            var language = SafeLanguage(chunk);
            ChunkId id;
            ChunkInput stored = chunk;
            if (safe)
            {
                id = _pipeline.IdFor(scope, chunk.Text, language);
            }
            else
            {
                var seed = scope + "\n" + request.Document.Value + "\n" + request.Revision + "\n" + chunk.Ordinal;
                var hash = System.Security.Cryptography.SHA256.HashData(System.Text.Encoding.UTF8.GetBytes(seed));
                id = new ChunkId("unscanned-" + Convert.ToHexString(hash, 0, 16).ToLowerInvariant());
                stored = chunk with { Text = string.Empty };
            }

            deadLetters.Add(MakeDeadLetter(scope, id, request.Document, stored, language, DeadLetterStage.Dedup, failure, max, safe ? null : chunk.Text));
            failed.Add(new ChunkOutcome(chunk.Ordinal, id, id, language, ChunkStatus.Failed));
        }

        var result = new IngestResult(scope, holder, 0, 0, 0, deadLetters, 0, failed, blocked);
        await WriteAuditAsync(request, scope, holder, result, ct).ConfigureAwait(false);
        return result;
    }

    private async ValueTask WriteAuditAsync(IngestRequest request, string scope, string holder, IngestResult result, CancellationToken ct)
    {
        if (_audit is null)
        {
            return;
        }

        var context = new AuditContext(
            scope, request.Document, request.Revision, request.Source ?? string.Empty, _embedder.ModelId, "ingest",
            _time.GetUtcNow(), _options.OnDuplicate);
        await _audit.WriteAsync(AuditEvents.FromIngest(context, result), ct).ConfigureAwait(false);
    }

    // A chunk that is close to another chunk of the same batch waits for it: it is committed when that chunk is,
    // and given back when that chunk failed, so it is never left pointing at nothing.
    // Returns the ids of the waiting chunks that ended up committed.
    private async ValueTask<HashSet<string>> SettleAliasesAsync(DedupReport report, HashSet<string> committedIds)
    {
        var settled = new HashSet<string>(StringComparer.Ordinal);
        var store = _pipeline.Store;
        if (store is null)
        {
            return settled;
        }

        var ready = new List<ChunkClaim>();
        foreach (var claim in report.Claims.Where(c => c.AliasOf is not null))
        {
            if (committedIds.Contains(claim.AliasOf!.Value.Value))
            {
                ready.Add(claim);
            }
            else
            {
                await ReleaseAllAsync(new[] { claim }).ConfigureAwait(false);
            }
        }

        var index = 0;
        while (index < ready.Count)
        {
            var slice = ready.GetRange(index, ready.Count - index);
            try
            {
                await store.CommitBatchAsync(slice.Select(c => c.ToCommit()).ToList(), CancellationToken.None).ConfigureAwait(false);
                foreach (var claim in slice)
                {
                    settled.Add(claim.Id.Value);
                }

                break;
            }
            catch (BatchFailedException<CommitResult> failed)
            {
                var error = failed.InnerException ?? failed;
                for (var i = 0; i < failed.Completed.Count; i++)
                {
                    settled.Add(slice[i].Id.Value);
                }

                var failedAt = failed.Completed.Count;
                _logger.LogWarning(
                    "Could not commit the claim for chunk {Chunk}: {Error}",
                    Short(slice[failedAt].Id.Value), error.GetType().Name);
                await ReleaseAllAsync(new[] { slice[failedAt] }).ConfigureAwait(false);
                index += failedAt + 1;
            }
            catch (Exception ex)
            {
                _logger.LogWarning("Could not commit the claim for chunk {Chunk}: {Error}", Short(slice[0].Id.Value), ex.GetType().Name);
                await ReleaseAllAsync(new[] { slice[0] }).ConfigureAwait(false);
                index++;
            }
        }

        return settled;
    }

    // The pipeline already linked chunks it stored itself. Claims are linked here, after the commit.
    private async ValueTask<List<ChunkOutcome>> FinishSubjectsAsync(
        string scope, DedupReport report, HashSet<string> committedIds, HashSet<string> settled,
        Dictionary<string, CommitResult> nearLosses, CancellationToken ct)
    {
        var outcomes = Outcomes(report, committedIds, settled, nearLosses);
        if (report.DryRun || _pipeline.Subjects is null)
        {
            return outcomes;
        }

        var key = await _pipeline.KeyForAsync(scope, ct).ConfigureAwait(false);
        if (key is null)
        {
            return outcomes;
        }

        var links = new List<SubjectLink>();
        for (var i = 0; i < outcomes.Count; i++)
        {
            var outcome = outcomes[i];
            if (outcome.Status is not (ChunkStatus.Stored or ChunkStatus.Duplicate))
            {
                continue;
            }

            var decision = report.Decisions[i];
            var counts = SubjectIds.CountByKind(SubjectIds.KeyAll(decision.Input.Subjects, key.Value));
            if (counts.Count > 0)
            {
                outcomes[i] = outcome with { SubjectCounts = counts };
            }

            if (LinkedDuringDedup(report.Decisions, decision))
            {
                continue;
            }

            links.Add(new SubjectLink(outcomes[i].Target, decision.Input, outcomes[i].Id == outcomes[i].Target));
        }

        await SubjectLinker.ApplyAsync(_pipeline.Subjects, scope, key.Value, links, ct).ConfigureAwait(false);
        return outcomes;
    }

    // True when Deduplicate already wrote the links, so this call must not write them again.
    private static bool LinkedDuringDedup(IReadOnlyList<DedupDecision> decisions, DedupDecision decision)
    {
        if (decision.Claim is not null || decision.Outcome is not (DedupOutcome.Unique or DedupOutcome.Flagged or DedupOutcome.Duplicate))
        {
            return false;
        }

        var stored = decision.Outcome == DedupOutcome.Duplicate ? decision.DuplicateOf ?? decision.Id : decision.Id;
        foreach (var other in decisions)
        {
            if (other.Claim is not null && other.Claim.Id == stored)
            {
                return false;
            }
        }

        return true;
    }

    private static List<ChunkOutcome> Outcomes(
        DedupReport report, HashSet<string> committedIds, HashSet<string> settled, Dictionary<string, CommitResult> nearLosses)
    {
        var embeddedInBatch = report.Decisions
            .Where(d => d.Outcome is DedupOutcome.Unique or DedupOutcome.Flagged)
            .Select(d => d.Id.Value)
            .ToHashSet(StringComparer.Ordinal);
        var list = new List<ChunkOutcome>(report.Decisions.Count);

        foreach (var d in report.Decisions)
        {
            ChunkOutcome outcome;
            switch (d.Outcome)
            {
                case DedupOutcome.InFlight:
                    outcome = new ChunkOutcome(d.Input.Ordinal, d.Id, d.Id, d.Language, ChunkStatus.InFlight, Findings: d.Findings);
                    break;
                case DedupOutcome.Blocked:
                    outcome = new ChunkOutcome(d.Input.Ordinal, d.Id, d.Id, d.Language, ChunkStatus.Blocked, Findings: d.Findings);
                    break;
                case DedupOutcome.Unique or DedupOutcome.Flagged:
                    if (nearLosses.TryGetValue(d.Id.Value, out var lost))
                    {
                        var winner = lost.NearDuplicateOf ?? d.Id;
                        outcome = new ChunkOutcome(
                            d.Input.Ordinal, d.Id, winner, d.Language, ChunkStatus.Duplicate, winner, lost.Stage, d.Findings);
                        break;
                    }

                    outcome = new ChunkOutcome(
                        d.Input.Ordinal, d.Id, d.Id, d.Language,
                        committedIds.Contains(d.Id.Value) ? ChunkStatus.Stored : ChunkStatus.Failed,
                        d.Outcome == DedupOutcome.Flagged ? d.DuplicateOf : null, d.Stage, d.Findings);
                    break;
                default:
                    var target = d.DuplicateOf ?? d.Id;
                    var ok = true;
                    if (d.Claim?.AliasOf is not null)
                    {
                        ok = settled.Contains(d.Id.Value);
                    }
                    else if (embeddedInBatch.Contains(target.Value))
                    {
                        // a copy of a chunk of this same request, so it only counts when that chunk was written
                        ok = committedIds.Contains(target.Value);
                    }

                    outcome = new ChunkOutcome(
                        d.Input.Ordinal, d.Id, target, d.Language, ok ? ChunkStatus.Duplicate : ChunkStatus.Failed,
                        target, d.Stage, d.Findings);
                    break;
            }

            list.Add(outcome);
        }

        return list;
    }

    private string? SafeLanguage(ChunkInput chunk)
    {
        try
        {
            return _pipeline.LanguageFor(chunk);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            // a detector that throws is probably why the dedup failed too, so fall back to the tag the caller gave
            return LanguageTags.Normalize(chunk.Language, _options.Language.PrimarySubtagOnly);
        }
    }

    // Embeds and writes the vectors. The whole batch is tried first, and if that fails every chunk is retried alone,
    // so one bad chunk does not hold back the rest. Returns the chunks whose vector is written.
    private async ValueTask<List<DedupDecision>> WriteAsync(
        IngestRequest request, string scope, List<DedupDecision> todo, List<DeadLetter> deadLetters, CancellationToken ct)
    {
        var max = _options.Failures.MaxAttempts;
        var stage = DeadLetterStage.Embed;

        try
        {
            var vectors = await _embedder.EmbedAsync(todo.Select(d => d.Input.Text).ToList(), ct).ConfigureAwait(false);
            if (vectors.Count != todo.Count)
            {
                throw new InvalidOperationException($"The embedder returned {vectors.Count} vectors for {todo.Count} chunks.");
            }

            stage = DeadLetterStage.VectorWrite;
            await _sink.UpsertAsync(
                todo.Select((d, i) => ToEmbedded(request, d, vectors[i])).ToList(), ct).ConfigureAwait(false);
            return todo;
        }
        catch (Exception ex) when (!IsCancelled(ex, ct))
        {
            _logger.LogWarning("Batch of {Count} chunks failed at {Stage}, trying them one by one: {Error}",
                todo.Count, stage, ex.GetType().Name);

            if (max == 1)
            {
                foreach (var d in todo)
                {
                    await GiveUpAsync(request, scope, d, stage, ex, 1, deadLetters).ConfigureAwait(false);
                }

                return new List<DedupDecision>();
            }
        }

        var written = new List<DedupDecision>();
        foreach (var d in todo)
        {
            Exception? last = null;
            var lastStage = stage;
            var ok = false;

            for (var attempt = 2; attempt <= max && !ok; attempt++)
            {
                try
                {
                    await Pause(attempt, ct).ConfigureAwait(false);
                    lastStage = DeadLetterStage.Embed;
                    var vectors = await _embedder.EmbedAsync(new[] { d.Input.Text }, ct).ConfigureAwait(false);
                    if (vectors.Count != 1)
                    {
                        throw new InvalidOperationException($"The embedder returned {vectors.Count} vectors for 1 chunk.");
                    }

                    lastStage = DeadLetterStage.VectorWrite;
                    await _sink.UpsertAsync(new[] { ToEmbedded(request, d, vectors[0]) }, ct).ConfigureAwait(false);
                    ok = true;
                }
                catch (Exception ex) when (!IsCancelled(ex, ct))
                {
                    last = ex;
                }
            }

            if (ok)
            {
                written.Add(d);
            }
            else
            {
                await GiveUpAsync(request, scope, d, lastStage, last!, max, deadLetters).ConfigureAwait(false);
            }
        }

        return written;
    }

    // Commits the chunks whose vectors are already written. One batch when the store accepts the whole list, and the
    // old per chunk retry when a call in that list throws, so a later chunk is not stuck behind an earlier failure.
    private async ValueTask<List<(DedupDecision Decision, CommitResult? Result)>> CommitWrittenAsync(
        IngestRequest request, string scope, List<DedupDecision> written, List<DeadLetter> deadLetters, CancellationToken ct)
    {
        var store = _pipeline.Store;
        var items = new List<PendingCommit>(written.Count);
        foreach (var decision in written)
        {
            if (store is null || decision.Claim is null)
            {
                items.Add(PendingCommit.Finished(decision, new CommitResult(CommitStatus.Committed)));
                continue;
            }

            var commit = decision.Claim.ToCommit();
            if (request.NearExclude is { Count: > 0 })
            {
                commit = commit with { NearExclude = request.NearExclude };
            }

            items.Add(PendingCommit.Open(decision, commit));
        }

        var max = _options.Failures.MaxAttempts;
        while (items.Exists(item => !item.Done && item.Attempts < max))
        {
            var ready = items.Where(item => !item.Done && item.Attempts < max).ToList();
            await Pause(ready[0].Attempts + 1, ct).ConfigureAwait(false);
            try
            {
                var results = await store!.CommitBatchAsync(ready.Select(item => item.Commit!).ToList(), ct).ConfigureAwait(false);
                for (var i = 0; i < ready.Count; i++)
                {
                    ready[i].Result = results[i];
                    ready[i].Done = true;
                }
            }
            catch (Exception ex) when (!IsCancelled(ex, ct))
            {
                var completed = 0;
                var error = ex;
                if (ex is BatchFailedException<CommitResult> failed)
                {
                    for (var i = 0; i < failed.Completed.Count; i++)
                    {
                        ready[i].Result = failed.Completed[i];
                        ready[i].Done = true;
                    }

                    completed = failed.Completed.Count;
                    error = failed.InnerException ?? ex;
                }

                if (completed >= ready.Count)
                {
                    continue;
                }

                var failedItem = ready[completed];
                failedItem.Attempts++;
                failedItem.Error = error;
                while (!failedItem.Done && failedItem.Attempts < max)
                {
                    await Pause(failedItem.Attempts + 1, ct).ConfigureAwait(false);
                    try
                    {
                        failedItem.Result = await store!.CommitAsync(failedItem.Commit!, ct).ConfigureAwait(false);
                        failedItem.Done = true;
                    }
                    catch (Exception one) when (!IsCancelled(one, ct))
                    {
                        failedItem.Attempts++;
                        failedItem.Error = one;
                    }
                }
            }
        }

        var output = new List<(DedupDecision, CommitResult?)>(items.Count);
        foreach (var item in items)
        {
            if (!item.Done)
            {
                await GiveUpAsync(request, scope, item.Decision, DeadLetterStage.Commit, item.Error!, max, deadLetters).ConfigureAwait(false);
                output.Add((item.Decision, null));
            }
            else
            {
                output.Add((item.Decision, item.Result));
            }
        }

        return output;
    }

    // The vector was written before the commit. A loser must not leave that vector behind, because the chunk is not stored.
    private async ValueTask<bool> DropLoserVectorAsync(
        IngestRequest request, string scope, DedupDecision decision, List<DeadLetter> deadLetters, CancellationToken ct)
    {
        var max = _options.Failures.MaxAttempts;
        Exception? last = null;
        for (var attempt = 1; attempt <= max; attempt++)
        {
            try
            {
                await Pause(attempt, ct).ConfigureAwait(false);
                await _sink.DeleteAsync(scope, new[] { decision.Id }, ct).ConfigureAwait(false);
                return true;
            }
            catch (Exception ex) when (!IsCancelled(ex, ct))
            {
                last = ex;
            }
        }

        await GiveUpAsync(request, scope, decision, DeadLetterStage.VectorWrite, last!, max, deadLetters).ConfigureAwait(false);
        return false;
    }

    private async ValueTask GiveUpAsync(
        IngestRequest request, string scope, DedupDecision decision, DeadLetterStage stage, Exception error, int attempts,
        List<DeadLetter> deadLetters)
    {
        _logger.LogError("Chunk {Chunk} in {Scope} is going to the dead letter store after {Attempts} attempts at {Stage}: {Error}",
            Short(decision.Id.Value), scope, attempts, stage, error.GetType().Name);

        deadLetters.Add(MakeDeadLetter(scope, decision.Id, request.Document, decision.Input, decision.Language, stage, error, attempts));
        await ReleaseAllAsync(decision.Claim is null ? Array.Empty<ChunkClaim>() : new[] { decision.Claim }).ConfigureAwait(false);
    }

    private async ValueTask ReleaseAllAsync(IEnumerable<ChunkClaim> claims)
    {
        var store = _pipeline.Store;
        if (store is null)
        {
            return;
        }

        foreach (var claim in claims)
        {
            try
            {
                // not cancellable on purpose, a cancelled run still has to give its claims back
                await store.ReleaseAsync(claim.ToRelease(), CancellationToken.None).ConfigureAwait(false);
            }
            catch (Exception ex)
            {
                // if this fails the lease will run out by itself
                _logger.LogWarning("Could not release the claim for chunk {Chunk}: {Error}", Short(claim.Id.Value), ex.GetType().Name);
            }
        }
    }

    private DeadLetter MakeDeadLetter(
        string scope, ChunkId id, DocumentId document, ChunkInput chunk, string? language, DeadLetterStage stage, Exception error, int attempts, string? scrub = null) =>
        new(
            DeadLetterId(scope, id),
            scope,
            id,
            document,
            chunk.Ordinal,
            stage,
            Describe(error, scrub ?? chunk.Text),
            attempts,
            _time.GetUtcNow(),
            _options.Failures.StoreTextInDeadLetters ? chunk.Text : null,
            language);

    // The same chunk in the same scope always gets the same id, so a queue message that is delivered again and fails
    // again updates its record and does not add a second one.
    private static string DeadLetterId(string scope, ChunkId chunk)
    {
        var bytes = System.Security.Cryptography.SHA256.HashData(System.Text.Encoding.UTF8.GetBytes(scope + "\n" + chunk.Value));
        return Convert.ToHexString(bytes, 0, 16).ToLowerInvariant();
    }

    // The type of the error and a shortened message. If the message repeats the chunk text, that part is cut out.
    private string Describe(Exception error, string text)
    {
        var message = error.Message ?? string.Empty;
        if (text.Length > 0)
        {
            message = message.Replace(text, "[chunk text]", StringComparison.Ordinal);
        }

        message = message.ReplaceLineEndings(" ");
        var reason = $"{error.GetType().Name}: {message}";
        var limit = Math.Max(20, _options.Failures.MaxReasonLength);
        return reason.Length <= limit ? reason : reason[..limit];
    }

    private EmbeddedChunk ToEmbedded(IngestRequest request, DedupDecision decision, ReadOnlyMemory<float> vector) =>
        new(
            decision.Id, request.Document, request.Revision, decision.Input.Text, vector, _embedder.ModelId,
            request.Scope ?? _options.DefaultScope, decision.Language);

    // Keeps every claim in the batch alive while embedding runs. Stops when the call returns, fails, or is cancelled.
    // A renewal that comes back false means the lease was lost, so later commit and release still carry the old token
    // and leave a newer worker's row alone.
    private async ValueTask<T> WithLeaseRenewalAsync<T>(
        IEnumerable<ChunkClaim> claims, Func<CancellationToken, ValueTask<T>> work, CancellationToken ct)
    {
        if (!_options.Store.RenewsLeases || _pipeline.Store is not { } store)
        {
            return await work(ct).ConfigureAwait(false);
        }

        var held = new List<ChunkClaim>();
        foreach (var claim in claims)
        {
            if (!string.IsNullOrEmpty(claim.LeaseToken))
            {
                held.Add(claim);
            }
        }

        if (held.Count == 0)
        {
            return await work(ct).ConfigureAwait(false);
        }

        using var linked = CancellationTokenSource.CreateLinkedTokenSource(ct);
        var heartbeat = RenewLoopAsync(store, held, _options.Store.LeaseDuration, _options.Store.RenewEvery, linked.Token);
        try
        {
            return await work(ct).ConfigureAwait(false);
        }
        finally
        {
            linked.Cancel();
            try
            {
                await heartbeat.ConfigureAwait(false);
            }
            catch (OperationCanceledException)
            {
                // the loop stops when the embedding call does
            }
            catch (Exception ex)
            {
                _logger.LogWarning("Lease renewal stopped: {Error}", ex.GetType().Name);
            }
        }
    }

    private async Task RenewLoopAsync(
        IFingerprintStore store, IReadOnlyList<ChunkClaim> claims, TimeSpan lease, TimeSpan interval, CancellationToken ct)
    {
        var lost = new HashSet<string>(StringComparer.Ordinal);
        try
        {
            while (!ct.IsCancellationRequested)
            {
                await Task.Delay(interval, _time, ct).ConfigureAwait(false);
                foreach (var claim in claims)
                {
                    if (ct.IsCancellationRequested)
                    {
                        break;
                    }

                    if (string.IsNullOrEmpty(claim.LeaseToken) || lost.Contains(claim.Id.Value))
                    {
                        continue;
                    }

                    try
                    {
                        var renewed = await store.TryRenewLeaseAsync(claim.ToRenew(lease), ct).ConfigureAwait(false);
                        if (!renewed && lost.Add(claim.Id.Value))
                        {
                            _logger.LogWarning(
                                "The lease for chunk {Chunk} was not renewed. This worker will not commit or release over a newer claim.",
                                Short(claim.Id.Value));
                        }
                    }
                    catch (Exception ex) when (!IsCancelled(ex, ct))
                    {
                        _logger.LogWarning(
                            "Could not renew the lease for chunk {Chunk}: {Error}",
                            Short(claim.Id.Value), ex.GetType().Name);
                    }
                }
            }
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            // the embedding call finished or the caller cancelled
        }
    }

    private async ValueTask Pause(int attempt, CancellationToken ct)
    {
        if (attempt <= 1 || _options.Failures.RetryDelay <= TimeSpan.Zero)
        {
            return;
        }

        var wait = TimeSpan.FromTicks((long)(_options.Failures.RetryDelay.Ticks * Math.Pow(_options.Failures.RetryBackoff, attempt - 2)));
        await Task.Delay(wait, _time, ct).ConfigureAwait(false);
    }

    private static bool IsCancelled(Exception ex, CancellationToken ct) => ex is OperationCanceledException && ct.IsCancellationRequested;

    private static string Short(string value) => value.Length <= 8 ? value : value[..8];

    private sealed class PendingCommit
    {
        private PendingCommit(DedupDecision decision, CommitRequest? commit, bool done, CommitResult? result)
        {
            Decision = decision;
            Commit = commit;
            Done = done;
            Result = result;
        }

        public DedupDecision Decision { get; }

        public CommitRequest? Commit { get; }

        public int Attempts { get; set; }

        public Exception? Error { get; set; }

        public CommitResult? Result { get; set; }

        public bool Done { get; set; }

        public static PendingCommit Open(DedupDecision decision, CommitRequest commit) => new(decision, commit, false, null);

        public static PendingCommit Finished(DedupDecision decision, CommitResult result) => new(decision, null, true, result);
    }
}
