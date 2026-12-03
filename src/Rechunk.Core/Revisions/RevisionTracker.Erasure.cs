using Microsoft.Extensions.Logging;

namespace Rechunk;

/// <summary>How a text is looked up when chunks are found by their content.</summary>
public enum TextMatch
{
    /// <summary>Only the chunk that has exactly this text (after masking and normalizing).</summary>
    Exact,

    /// <summary>Also the chunks that are near duplicates of it (SimHash or MinHash).</summary>
    Near,
}

public sealed partial class RevisionTracker
{
    private const int ReasonLimit = 200;

    /// <summary>
    /// Freezes a document, a source, a subject or a set of chunk ids and stores the plan. Nothing is deleted yet.
    /// An unfinished plan for the same target is returned as it is.
    /// </summary>
    public ValueTask<ErasurePlan> PlanErasureAsync(ErasureRequest request, CancellationToken ct = default) =>
        _runner.PlanAsync(request, ct);

    /// <summary>
    /// Deletes the next batches of an unfinished plan and records each finished batch. A finished plan returns its receipt
    /// and does not delete again. Pass the vector sink the chunks were written to.
    /// </summary>
    public ValueTask<ErasureOutcome> ResumeErasureAsync(string scope, string planId, IVectorSink sink, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(sink);
        return _runner.ResumeAsync(scope, planId, sink, ct);
    }

    /// <summary>
    /// Signs the receipt and writes the audit event once every planned delete has succeeded. A finished plan returns the
    /// same receipt again.
    /// </summary>
    public ValueTask<ErasureOutcome> ConfirmErasureAsync(string scope, string planId, CancellationToken ct = default) =>
        _runner.ConfirmAsync(scope, planId, ct: ct);

    /// <summary>Unfinished erasure plans, oldest first. A null scope lists every scope in this plan store.</summary>
    public ValueTask<IReadOnlyList<ErasurePlan>> ListIncompleteErasuresAsync(string? scope = null, CancellationToken ct = default) =>
        _runner.ListIncompleteAsync(scope, ct);

    /// <summary>The stored plan, or null when this scope has no plan with that id.</summary>
    public ValueTask<ErasurePlan?> GetErasurePlanAsync(string scope, string planId, CancellationToken ct = default) =>
        _runner.GetAsync(scope, planId, ct);

    /// <summary>
    /// Right to erasure. Name a document, a source, or both. A document is erased with its vectors, fingerprints and dead
    /// letters, and keeps a manifest with no entries and no text. A source erases every document that was revised with that
    /// source. With both, the document has to belong to the source, or nothing is erased and this throws. A chunk that
    /// another document uses is not deleted, it stays as long as that document does.
    /// The erase writes a receipt to the audit log: counts and who asked, no content. The Reason is kept in it, so it must
    /// not contain personal data. Documents that were revised before sources were tracked have no source and are not found
    /// by a source, erase them by document.
    /// </summary>
    public async ValueTask<EraseResult> EraseAsync(EraseRequest request, IVectorSink sink, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(request);
        ArgumentNullException.ThrowIfNull(sink);
        var source = string.IsNullOrWhiteSpace(request.Source) ? null : request.Source;
        if (request.Document is null && source is null)
        {
            throw new ArgumentException("An erase has to name a document or a source.", nameof(request));
        }

        await DrainSafelyAsync(ct).ConfigureAwait(false);
        var scope = string.IsNullOrWhiteSpace(request.Scope) ? _options.DefaultScope : request.Scope;
        var actor = string.IsNullOrWhiteSpace(request.RequestedBy) ? "erase" : request.RequestedBy;
        var reason = string.IsNullOrWhiteSpace(request.Reason) ? "erased on request" : request.Reason;
        if (request.Document is { } named && source is not null)
        {
            var manifest = await _store.GetAsync(scope, named, ct).ConfigureAwait(false);
            if (manifest?.Source != source)
            {
                throw new InvalidOperationException("The document does not belong to that source, so nothing was erased.");
            }
        }

        ErasurePlan? plan = null;
        try
        {
            var kind = request.Document is null ? ErasureTargetKind.Source : ErasureTargetKind.Document;
            plan = await _runner.PlanAsync(new ErasureRequest(scope, kind, reason, actor, request.Document, source), ct).ConfigureAwait(false);
            await _runner.ResumeAsync(scope, plan.Id, sink, ct).ConfigureAwait(false);
            return (await _runner.ConfirmAsync(scope, plan.Id, ct: ct).ConfigureAwait(false)).Result;
        }
        catch (Exception ex) when (!(ex is OperationCanceledException && ct.IsCancellationRequested))
        {
            var current = plan is null ? null : await _runner.GetAsync(scope, plan.Id, ct).ConfigureAwait(false);
            var counts = current ?? plan;
            await WriteReceiptAsync(
                scope, request.Document, source, actor, reason,
                counts?.Documents ?? 0, counts?.VectorsDeleted ?? 0, counts?.VectorsDeleted ?? 0, counts?.StateRowsDeleted ?? 0, true, ct)
                .ConfigureAwait(false);
            System.Runtime.ExceptionServices.ExceptionDispatchInfo.Capture(ex).Throw();
            throw;
        }
    }

    /// <summary>
    /// Erases chunks by id wherever they are used. Every document that uses one of them is revised without it (the entries
    /// that are the chunk or point at it are dropped, the rest of the document stays), then the vectors and fingerprints go.
    /// A chunk that no revision knows (stored with the plain ingestor) is deleted directly. The text comes back if the
    /// source document is revised again with it, so fix the source too.
    /// </summary>
    public async ValueTask<EraseResult> EraseChunksAsync(
        string? scope, IReadOnlyCollection<ChunkId> chunks, IVectorSink sink, string reason, string requestedBy, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(chunks);
        ArgumentNullException.ThrowIfNull(sink);
        scope ??= _options.DefaultScope;
        var actor = string.IsNullOrWhiteSpace(requestedBy) ? "erase" : requestedBy;
        reason = string.IsNullOrWhiteSpace(reason) ? "erased on request" : reason;

        await DrainSafelyAsync(ct).ConfigureAwait(false);
        var ids = chunks.Where(c => !string.IsNullOrEmpty(c.Value)).Distinct().ToList();
        if (ids.Count == 0)
        {
            var empty = await WriteReceiptAsync(scope, null, null, actor, reason, 0, 0, 0, 0, false, ct).ConfigureAwait(false);
            return new EraseResult(0, 0, 0, 0, empty);
        }

        try
        {
            var plan = await _runner.PlanAsync(
                new ErasureRequest(scope, ErasureTargetKind.Chunks, reason, actor, Chunks: ids), ct).ConfigureAwait(false);
            await _runner.ResumeAsync(scope, plan.Id, sink, ct).ConfigureAwait(false);
            return (await _runner.ConfirmAsync(scope, plan.Id, ct: ct).ConfigureAwait(false)).Result;
        }
        catch (Exception ex) when (!(ex is OperationCanceledException && ct.IsCancellationRequested))
        {
            await WriteReceiptAsync(scope, null, null, actor, reason, 0, 0, 0, 0, true, ct).ConfigureAwait(false);
            System.Runtime.ExceptionServices.ExceptionDispatchInfo.Capture(ex).Throw();
            throw;
        }
    }

    /// <summary>
    /// Finds the stored chunks that match a text, as the pipeline would match it (masked first, so a text with a secret in
    /// it finds the chunk that was stored without it). Changes nothing.
    /// </summary>
    public async ValueTask<IReadOnlyList<ChunkId>> FindByTextAsync(
        string? scope, string text, string? language = null, TextMatch mode = TextMatch.Exact, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(text);
        var matches = await _pipeline.FindStoredAsync(scope, new ChunkInput(0, text, language), mode == TextMatch.Near, ct).ConfigureAwait(false);
        return matches.Select(m => m.Existing).Distinct().ToList();
    }

    /// <summary>
    /// Erases every chunk that matches a text, and the fingerprint rows of the text itself (also when it was stored as an
    /// alias of another chunk, the case where an exact row can outlive a delete). Returns what was removed, with a receipt.
    /// </summary>
    public async ValueTask<EraseResult> EraseTextAsync(
        string? scope, string text, IVectorSink sink, string reason, string requestedBy,
        string? language = null, TextMatch mode = TextMatch.Exact, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(text);
        ArgumentNullException.ThrowIfNull(sink);
        scope ??= _options.DefaultScope;
        var actor = string.IsNullOrWhiteSpace(requestedBy) ? "erase" : requestedBy;
        reason = string.IsNullOrWhiteSpace(reason) ? "erased on request" : reason;
        await DrainSafelyAsync(ct).ConfigureAwait(false);

        var input = new ChunkInput(0, text, language);
        var matches = await _pipeline.FindStoredAsync(scope, input, mode == TextMatch.Near, ct).ConfigureAwait(false);
        var ids = matches.Select(m => m.Existing).Distinct().ToList();
        var described = await _pipeline.DescribeAsync(scope, input, ct).ConfigureAwait(false);
        var own = described.Id;

        try
        {
            ErasurePlan? plan = null;
            if (ids.Count > 0)
            {
                plan = await _runner.PlanAsync(
                    new ErasureRequest(scope, ErasureTargetKind.Chunks, reason, actor, Chunks: ids), ct).ConfigureAwait(false);
                await _runner.ResumeAsync(scope, plan.Id, sink, ct).ConfigureAwait(false);
            }

            var rows = 0;
            // the row of the text itself: it points at the owner, which is the chunk when the text was stored as it is
            if (described.Digest is { Length: > 0 } hash)
            {
                var effective = LanguageTags.ScopeFor(scope, described.Language);
                foreach (var owner in ids.Prepend(own).Distinct())
                {
                    rows += await _fingerprints.ForgetExactAsync(effective, owner, new ReadOnlyMemory<byte>[] { hash }, ct).ConfigureAwait(false);
                }
            }

            if (plan is null)
            {
                var receipt = await WriteReceiptAsync(scope, null, null, actor, reason, 0, 0, 0, rows, false, ct).ConfigureAwait(false);
                return new EraseResult(0, rows, 0, 0, receipt);
            }

            return (await _runner.ConfirmAsync(scope, plan.Id, rows, ct).ConfigureAwait(false)).Result;
        }
        catch (Exception ex) when (!(ex is OperationCanceledException && ct.IsCancellationRequested))
        {
            await WriteReceiptAsync(scope, null, null, actor, reason, 0, 0, 0, 0, true, ct).ConfigureAwait(false);
            System.Runtime.ExceptionServices.ExceptionDispatchInfo.Capture(ex).Throw();
            throw;
        }
    }

    /// <summary>
    /// Finds the chunks that had a PII finding of this type when they were ingested, from the audit trail. The log holds
    /// the type and span of findings, never the value, so this answers "everything that had a card number", not "everything
    /// with this card number". For one known value use FindByTextAsync. Only as complete as the audit log: an in memory log
    /// with a limit, or events that are still in the outbox, are not seen.
    /// </summary>
    public async ValueTask<IReadOnlyList<ChunkId>> FindByFindingAsync(
        string? scope, PiiType type, DateTimeOffset? from = null, DateTimeOffset? to = null, CancellationToken ct = default)
    {
        if (_audit is null)
        {
            throw new InvalidOperationException("Finding chunks by a PII finding needs an audit log.");
        }

        scope ??= _options.DefaultScope;
        await DrainSafelyAsync(ct).ConfigureAwait(false);
        var found = new HashSet<ChunkId>();
        var skip = 0;
        while (true)
        {
            var count = 0;
            var query = new AuditQuery(From: from, To: to) { Scope = scope, FindingType = type, Skip = skip, Take = 500 };
            await foreach (var e in _audit.Log.QueryAsync(query, ct).WithCancellation(ct).ConfigureAwait(false))
            {
                count++;
                if (e.Kind is AuditKind.New or AuditKind.Revised or AuditKind.Flagged or AuditKind.Aliased or AuditKind.Skipped
                    && !string.IsNullOrEmpty(e.Chunk.Value))
                {
                    found.Add(e.Chunk);
                }
            }

            if (count < 500)
            {
                break;
            }

            skip += count;
        }

        return found.OrderBy(c => c.Value, StringComparer.Ordinal).ToList();
    }

    /// <summary>Finds the chunks that had a finding of this type (see FindByFindingAsync) and erases them.</summary>
    public async ValueTask<EraseResult> EraseFindingsAsync(
        string? scope, PiiType type, IVectorSink sink, string reason, string requestedBy,
        DateTimeOffset? from = null, DateTimeOffset? to = null, CancellationToken ct = default)
    {
        var ids = await FindByFindingAsync(scope, type, from, to, ct).ConfigureAwait(false);
        return await EraseChunksAsync(scope, ids, sink, reason, requestedBy, ct).ConfigureAwait(false);
    }


    // A duplicate that was stored as an alias has an exact row of its own, pointing at the chunk it duplicates. When the
    // document that had it lets go, the row goes too, unless another document still has the same text. When the chunk it
    // points at is deleted this happens anyway; this is for the chunk that stays because someone else uses it.
    private async ValueTask<int> ForgetDroppedAliasesAsync(
        string scope, DocumentId document, IReadOnlyList<ManifestEntry> old, HashSet<string> newIds, CancellationToken ct)
    {
        var rows = 0;
        foreach (var entry in old.Where(e => e.Id != e.Target && !newIds.Contains(e.Id.Value)))
        {
            var language = entry.Language ?? LanguageTags.FromId(entry.Id);
            var effective = LanguageTags.ScopeFor(scope, language);
            byte[]? hash;
            if (LanguageTags.TryParseId(entry.Id, out var parsed, out _))
            {
                hash = parsed;
            }
            else
            {
                hash = await _fingerprints.FindHashByTextIdAsync(effective, entry.Id, ct).ConfigureAwait(false);
            }

            if (hash is null)
            {
                continue;
            }

            IReadOnlyList<DocumentRef> others;
            try
            {
                others = await _store.ListDocumentsUsingAsync(scope, new[] { entry.Id }, null, 2, ct).ConfigureAwait(false);
            }
            catch (NotSupportedException)
            {
                _logger.LogWarning("The revision store can not tell which documents use a chunk, so duplicate rows are left to the sweep.");
                return rows;
            }

            if (others.Any(d => d.Document != document))
            {
                continue;
            }

            rows += await _fingerprints.ForgetExactAsync(effective, entry.Target, new ReadOnlyMemory<byte>[] { hash }, ct)
                .ConfigureAwait(false);
        }

        return rows;
    }

    private async ValueTask<string?> WriteReceiptAsync(
        string scope, DocumentId? document, string? source, string actor, string reason,
        int documents, int chunks, int vectors, int rows, bool incomplete, CancellationToken ct)
    {
        if (_audit is null)
        {
            return null;
        }

        var text = reason.ReplaceLineEndings(" ");
        if (text.Length > ReasonLimit)
        {
            text = text[..ReasonLimit];
        }

        var counts = new Dictionary<string, int>(StringComparer.Ordinal)
        {
            ["documents"] = documents,
            ["chunks"] = chunks,
            ["vectors"] = vectors,
            ["state_rows"] = rows,
        };
        if (incomplete)
        {
            counts["incomplete"] = 1;
        }

        var receipt = new AuditEvent(
            new ChunkId(string.Empty), document ?? new DocumentId(string.Empty), 0, source ?? string.Empty,
            _time.GetUtcNow(), string.Empty, AuditKind.ErasureReceipt, text)
        {
            Scope = scope,
            Stage = AuditStages.Erasure,
            Actor = actor,
            Counts = counts,
        };
        await WriteEventsAsync(new List<AuditEvent> { receipt }, ct).ConfigureAwait(false);
        return receipt.Id;
    }
}
