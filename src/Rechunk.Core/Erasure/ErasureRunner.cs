using System.Security.Cryptography;
using System.Text;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;

namespace Rechunk;

/// <summary>
/// Freeze, delete and confirm. Plan writes the frozen chunk ids and does not delete. Resume deletes in batches and
/// records each finished batch on the plan. Confirm signs the receipt and writes the audit event only after every
/// planned delete has succeeded. A finished plan returns the same receipt again and does not delete again.
/// </summary>
public sealed class ErasureRunner
{
    private const int PageSize = 200;
    private const int ReasonLimit = 200;

    private readonly IErasurePlanStore _plans;
    private readonly IRevisionStore _revisions;
    private readonly IFingerprintStore? _fingerprints;
    private readonly IDeadLetterStore? _deadLetters;
    private readonly ISubjectIndex? _subjects;
    private readonly IKeyProvider? _keys;
    private readonly AuditWriter? _audit;
    private readonly RechunkOptions _options;
    private readonly TimeProvider _time;
    private readonly ILogger _logger;

    public ErasureRunner(
        IErasurePlanStore plans,
        IRevisionStore revisions,
        IFingerprintStore? fingerprints,
        IDeadLetterStore? deadLetters,
        ISubjectIndex? subjects,
        IKeyProvider? keys,
        AuditWriter? audit,
        RechunkOptions options,
        TimeProvider? time = null,
        ILogger? logger = null)
    {
        _plans = plans ?? throw new ArgumentNullException(nameof(plans));
        _revisions = revisions ?? throw new ArgumentNullException(nameof(revisions));
        _fingerprints = fingerprints;
        _deadLetters = deadLetters;
        _subjects = subjects;
        _keys = keys;
        _audit = audit;
        _options = options ?? throw new ArgumentNullException(nameof(options));
        _time = time ?? TimeProvider.System;
        _logger = logger ?? NullLogger.Instance;
    }

    public IErasurePlanStore Plans => _plans;

    public async ValueTask<ErasurePlan> PlanAsync(ErasureRequest request, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(request);
        var scope = string.IsNullOrWhiteSpace(request.Scope) ? _options.DefaultScope : request.Scope;
        var actor = string.IsNullOrWhiteSpace(request.RequestedBy) ? "erase" : request.RequestedBy;
        var reason = Sanitize(string.IsNullOrWhiteSpace(request.Reason) ? "erased on request" : request.Reason);
        var batch = request.BatchSize ?? _options.Revisions.ErasureBatchSize;
        if (batch < 1)
        {
            batch = 1;
        }

        return request.Kind switch
        {
            ErasureTargetKind.Subject => await PlanSubjectAsync(scope, request, reason, actor, batch, ct).ConfigureAwait(false),
            ErasureTargetKind.Document or ErasureTargetKind.Source => await PlanDocumentsAsync(scope, request, reason, actor, batch, ct).ConfigureAwait(false),
            ErasureTargetKind.Chunks => await PlanChunksAsync(scope, request, reason, actor, batch, ct).ConfigureAwait(false),
            _ => throw new ArgumentOutOfRangeException(nameof(request), "The erasure target is not a known kind."),
        };
    }

    public ValueTask<ErasurePlan?> GetAsync(string scope, string planId, CancellationToken ct = default) =>
        _plans.GetAsync(scope, planId, ct);

    public ValueTask<IReadOnlyList<ErasurePlan>> ListIncompleteAsync(string? scope, CancellationToken ct = default) =>
        _plans.ListIncompleteAsync(scope, ct);

    /// <summary>
    /// True when this revision would write a document, a chunk or a subject that an unfinished plan has frozen.
    /// </summary>
    public async ValueTask<bool> BlocksRevisionAsync(
        string scope, DocumentId document, IReadOnlyList<(ChunkId Id, IReadOnlyList<SubjectRef>? Subjects)> chunks, CancellationToken ct = default)
    {
        if (await _plans.IsDocumentFrozenAsync(scope, document.Value, ct).ConfigureAwait(false))
        {
            return true;
        }

        ScopeKey? key = null;
        foreach (var chunk in chunks)
        {
            if (!string.IsNullOrEmpty(chunk.Id.Value)
                && await _plans.IsChunkFrozenAsync(scope, chunk.Id.Value, ct).ConfigureAwait(false))
            {
                return true;
            }

            if (chunk.Subjects is null || _keys is null)
            {
                continue;
            }

            foreach (var subject in chunk.Subjects)
            {
                if (key is null)
                {
                    try
                    {
                        key = await _keys.GetRequiredAsync(scope, ct).ConfigureAwait(false);
                    }
                    catch (KeyUnavailableException)
                    {
                        break;
                    }
                }

                var keyed = SubjectIds.TryKey(subject.Kind, subject.Value, key.Value);
                if (keyed is { } item && await _plans.IsSubjectFrozenAsync(scope, item.Id, ct).ConfigureAwait(false))
                {
                    return true;
                }
            }
        }

        return false;
    }

    public async ValueTask<ErasureOutcome> ResumeAsync(string scope, string planId, IVectorSink? sink, CancellationToken ct = default)
    {
        var plan = await RequireAsync(scope, planId, ct).ConfigureAwait(false);
        if (plan.IsComplete)
        {
            return Outcome(plan);
        }

        if (plan.Status == ErasurePlanStatus.Planned)
        {
            plan = plan with { Status = ErasurePlanStatus.InProgress, UpdatedAt = _time.GetUtcNow() };
            await _plans.SaveAsync(plan, ct).ConfigureAwait(false);
        }

        plan = await ClearManifestsAsync(plan, ct).ConfigureAwait(false);
        plan = await RemoveLettersAsync(plan, ct).ConfigureAwait(false);

        while (plan.RemainingTargets.Any())
        {
            ct.ThrowIfCancellationRequested();
            plan = await DeleteBatchAsync(plan, sink, ct).ConfigureAwait(false);
        }

        return Outcome(plan);
    }

    public async ValueTask<ErasureOutcome> ConfirmAsync(string scope, string planId, int extraStateRows = 0, CancellationToken ct = default)
    {
        var plan = await RequireAsync(scope, planId, ct).ConfigureAwait(false);
        if (plan.IsComplete)
        {
            return Outcome(plan);
        }

        if (!plan.ManifestsDone || !plan.LettersDone || plan.RemainingTargets.Any())
        {
            throw new InvalidOperationException("This erasure plan still has work left. Resume it before confirming it.");
        }

        if (extraStateRows > 0 && plan.ExtraStateRows == 0)
        {
            plan = plan with
            {
                ExtraStateRows = extraStateRows,
                StateRowsDeleted = plan.StateRowsDeleted + extraStateRows,
                UpdatedAt = _time.GetUtcNow(),
            };
            await _plans.SaveAsync(plan, ct).ConfigureAwait(false);
        }

        plan = await EnsureReceiptAsync(plan, ct).ConfigureAwait(false);
        await WriteAuditAsync(plan, ct).ConfigureAwait(false);
        plan = plan with { Status = ErasurePlanStatus.Completed, UpdatedAt = _time.GetUtcNow() };
        await _plans.SaveAsync(plan, ct).ConfigureAwait(false);
        return Outcome(plan);
    }

    private async ValueTask<ErasurePlan> PlanSubjectAsync(
        string scope, ErasureRequest request, string reason, string actor, int batch, CancellationToken ct)
    {
        if (request.Subject is not { } subject)
        {
            throw new ArgumentException("A subject erasure has to name a subject.", nameof(request));
        }

        if (_keys is null || _subjects is null)
        {
            throw new InvalidOperationException("Erasing a subject needs a key provider and a subject index.");
        }

        var key = await _keys.GetRequiredAsync(scope, ct).ConfigureAwait(false);
        var keyed = SubjectIds.TryKey(subject.Kind, subject.Value, key);
        var subjectId = keyed?.Id;
        var selector = subjectId is null ? "subject:empty:" + subject.Kind : "subject:" + subjectId;
        var existing = await _plans.FindIncompleteAsync(scope, selector, ct).ConfigureAwait(false);
        if (existing is not null)
        {
            return existing;
        }

        var linked = keyed is null
            ? new List<ChunkId>()
            : (await _subjects.ListChunksAsync(scope, keyed.Value, ct).ConfigureAwait(false)).ToList();
        var snapshot = await SnapshotAsync(scope, linked, ct).ConfigureAwait(false);
        var links = 0;
        foreach (var id in linked)
        {
            links += await _subjects.CountLinksAsync(scope, id, ct).ConfigureAwait(false);
        }

        var plan = NewPlan(scope, ErasureTargetKind.Subject, selector, reason, actor, batch, snapshot, links, linked.Count);
        plan = plan with { SubjectKind = subject.Kind, SubjectId = subjectId, LettersDone = true };
        return await _plans.CreateAsync(plan, ct).ConfigureAwait(false);
    }

    private async ValueTask<ErasurePlan> PlanDocumentsAsync(
        string scope, ErasureRequest request, string reason, string actor, int batch, CancellationToken ct)
    {
        var source = string.IsNullOrWhiteSpace(request.Source) ? null : request.Source;
        if (request.Kind == ErasureTargetKind.Document && request.Document is null)
        {
            throw new ArgumentException("A document erasure has to name a document.", nameof(request));
        }

        if (request.Kind == ErasureTargetKind.Source && source is null)
        {
            throw new ArgumentException("A source erasure has to name a source.", nameof(request));
        }

        if (request.Document is { } named && source is not null)
        {
            var manifest = await _revisions.GetAsync(scope, named, ct).ConfigureAwait(false);
            if (manifest?.Source != source)
            {
                throw new InvalidOperationException("The document does not belong to that source, so nothing was erased.");
            }
        }

        var selector = request.Document is { } document
            ? "document:" + document.Value + "\n" + (source ?? string.Empty)
            : "source:" + source;
        var existing = await _plans.FindIncompleteAsync(scope, selector, ct).ConfigureAwait(false);
        if (existing is not null)
        {
            return existing;
        }

        var documents = new List<DocumentId>();
        if (request.Document is { } one)
        {
            documents.Add(one);
        }
        else
        {
            string? after = null;
            while (true)
            {
                var page = await _revisions.ListDocumentsAsync(scope, source, after, PageSize, ct).ConfigureAwait(false);
                documents.AddRange(page.Select(d => d.Document));
                if (page.Count < PageSize)
                {
                    break;
                }

                after = page[^1].Document.Value;
            }
        }

        var snapshot = await SnapshotDocumentsAsync(scope, documents, wanted: null, ct).ConfigureAwait(false);
        var links = await CountLinksAsync(scope, snapshot.Chunks, ct).ConfigureAwait(false);
        var plan = NewPlan(scope, request.Kind, selector, reason, actor, batch, snapshot, links, snapshot.TargetCount);
        plan = plan with
        {
            DocumentId = request.Document?.Value,
            Source = source,
            LettersDone = false,
        };
        return await _plans.CreateAsync(plan, ct).ConfigureAwait(false);
    }

    private async ValueTask<ErasurePlan> PlanChunksAsync(
        string scope, ErasureRequest request, string reason, string actor, int batch, CancellationToken ct)
    {
        var ids = (request.Chunks ?? Array.Empty<ChunkId>())
            .Where(c => !string.IsNullOrEmpty(c.Value))
            .Select(c => c.Value)
            .Distinct(StringComparer.Ordinal)
            .OrderBy(id => id, StringComparer.Ordinal)
            .ToList();
        var selector = "chunks:" + Hash(string.Join('\n', ids));
        var existing = await _plans.FindIncompleteAsync(scope, selector, ct).ConfigureAwait(false);
        if (existing is not null)
        {
            return existing;
        }

        var linked = ids.Select(id => new ChunkId(id)).ToList();
        var snapshot = await SnapshotAsync(scope, linked, ct).ConfigureAwait(false);
        var linkCount = await CountLinksAsync(scope, snapshot.Chunks, ct).ConfigureAwait(false);
        var plan = NewPlan(scope, ErasureTargetKind.Chunks, selector, reason, actor, batch, snapshot, linkCount, ids.Count);
        plan = plan with { LettersDone = true };
        return await _plans.CreateAsync(plan, ct).ConfigureAwait(false);
    }

    private ErasurePlan NewPlan(
        string scope, ErasureTargetKind kind, string selector, string reason, string actor, int batch, Snapshot snapshot, int links, int linked)
    {
        var now = _time.GetUtcNow();
        return new ErasurePlan
        {
            Id = Guid.NewGuid().ToString("N"),
            Scope = scope,
            Kind = kind,
            Selector = selector,
            Reason = reason,
            RequestedBy = actor,
            Status = ErasurePlanStatus.Planned,
            CreatedAt = now,
            UpdatedAt = now,
            BatchSize = batch,
            Chunks = snapshot.Chunks,
            DocumentsToClear = snapshot.Documents,
            Documents = snapshot.DocumentsChanged,
            ReferencesRemoved = snapshot.References,
            RevisionsAffected = snapshot.DocumentsChanged,
            SubjectLinksRemoved = links,
            LinkedChunks = linked,
            ManifestsDone = snapshot.Documents.Count == 0,
            LettersDone = true,
        };
    }

    private async ValueTask<ErasurePlan> ClearManifestsAsync(ErasurePlan plan, CancellationToken ct)
    {
        if (plan.ManifestsDone)
        {
            return plan;
        }

        var clearAll = plan.Kind is ErasureTargetKind.Document or ErasureTargetKind.Source;
        var drop = plan.Chunks.Select(c => c.Id).ToHashSet(StringComparer.Ordinal);
        foreach (var document in plan.DocumentsToClear.Where(d => !d.Cleared))
        {
            ct.ThrowIfCancellationRequested();
            var rows = await ClearOneAsync(plan, new DocumentId(document.Id), clearAll, drop, ct).ConfigureAwait(false);
            var docs = plan.DocumentsToClear.Select(d => d.Id == document.Id ? d with { Cleared = true } : d).ToList();
            plan = plan with
            {
                DocumentsToClear = docs,
                StateRowsDeleted = plan.StateRowsDeleted + rows,
                UpdatedAt = _time.GetUtcNow(),
            };
            await _plans.SaveAsync(plan, ct).ConfigureAwait(false);
        }

        var chunks = plan.Chunks.Select(c => c.Role == ErasureChunkRole.Alias ? c with { Done = true } : c).ToList();
        plan = plan with { Chunks = chunks, ManifestsDone = true, UpdatedAt = _time.GetUtcNow() };
        await _plans.SaveAsync(plan, ct).ConfigureAwait(false);
        return plan;
    }

    private async ValueTask<int> ClearOneAsync(
        ErasurePlan plan, DocumentId document, bool clearAll, HashSet<string> drop, CancellationToken ct)
    {
        var rows = 0;
        var retries = _options.Revisions.MaxConflictRetries;
        for (var attempt = 0; ; attempt++)
        {
            ct.ThrowIfCancellationRequested();
            var manifest = await _revisions.GetAsync(plan.Scope, document, ct).ConfigureAwait(false);
            if (manifest is null || (clearAll && manifest.IsDeleted))
            {
                return rows;
            }

            var keep = clearAll
                ? new List<ManifestEntry>()
                : manifest.Entries.Where(e => !drop.Contains(e.Id.Value) && !drop.Contains(e.Target.Value)).ToList();
            if (!clearAll && keep.Count == manifest.Entries.Count)
            {
                return rows;
            }

            var keepIds = keep.Select(e => e.Id.Value).ToHashSet(StringComparer.Ordinal);
            rows += await ForgetDroppedAliasesAsync(plan.Scope, document, manifest.Entries, keepIds, ct).ConfigureAwait(false);
            var commit = await _revisions.CommitAsync(
                new CommitRevisionRequest(plan.Scope, document, manifest.Revision, keep, _time.GetUtcNow(), manifest.Source), ct)
                .ConfigureAwait(false);
            if (commit.Status == CommitRevisionStatus.Committed)
            {
                await WriteErasedAsync(plan, document, manifest, keepIds, commit.Revision, ct).ConfigureAwait(false);
                return rows;
            }

            if (attempt >= retries)
            {
                throw new InvalidOperationException(
                    "A document could not be changed because it kept changing or a chunk was busy (" + commit.Status + "). Try again.");
            }

            if (_options.Revisions.ConflictDelay > TimeSpan.Zero)
            {
                await Task.Delay(_options.Revisions.ConflictDelay, _time, ct).ConfigureAwait(false);
            }
        }
    }

    private async ValueTask<ErasurePlan> RemoveLettersAsync(ErasurePlan plan, CancellationToken ct)
    {
        if (plan.LettersDone || !plan.ManifestsDone)
        {
            return plan;
        }

        if (plan.Kind is not (ErasureTargetKind.Document or ErasureTargetKind.Source) || _deadLetters is null)
        {
            plan = plan with { LettersDone = true, UpdatedAt = _time.GetUtcNow() };
            await _plans.SaveAsync(plan, ct).ConfigureAwait(false);
            return plan;
        }

        var removed = 0;
        var seen = new HashSet<string>(StringComparer.Ordinal);
        foreach (var document in plan.DocumentsToClear)
        {
            if (seen.Add(document.Id))
            {
                removed += await RemoveDeadLettersAsync(plan.Scope, new DocumentId(document.Id), ct).ConfigureAwait(false);
            }
        }

        if (plan.DocumentId is { } named && seen.Add(named))
        {
            removed += await RemoveDeadLettersAsync(plan.Scope, new DocumentId(named), ct).ConfigureAwait(false);
        }

        plan = plan with
        {
            LettersDone = true,
            StateRowsDeleted = plan.StateRowsDeleted + removed,
            UpdatedAt = _time.GetUtcNow(),
        };
        await _plans.SaveAsync(plan, ct).ConfigureAwait(false);
        return plan;
    }

    private async ValueTask<int> RemoveDeadLettersAsync(string scope, DocumentId document, CancellationToken ct)
    {
        if (_deadLetters is null)
        {
            return 0;
        }

        var removed = 0;
        while (true)
        {
            var batch = await _deadLetters.ListAsync(new DeadLetterQuery(scope, Document: document, Take: 100), ct).ConfigureAwait(false);
            var progress = 0;
            foreach (var item in batch)
            {
                if (await _deadLetters.RemoveAsync(item.Id, ct).ConfigureAwait(false))
                {
                    progress++;
                }
            }

            removed += progress;
            if (batch.Count < 100 || progress == 0)
            {
                return removed;
            }
        }
    }

    private async ValueTask<ErasurePlan> DeleteBatchAsync(ErasurePlan plan, IVectorSink? sink, CancellationToken ct)
    {
        var pending = plan.RemainingTargets.OrderBy(c => c.Id, StringComparer.Ordinal).Take(Math.Max(1, plan.BatchSize)).ToList();
        if (pending.Count == 0)
        {
            return plan;
        }

        var holder = "erase-" + plan.Id;
        var now = _time.GetUtcNow();
        var claims = new Dictionary<string, RetireClaim?>(StringComparer.Ordinal);
        foreach (var chunk in pending)
        {
            var id = new ChunkId(chunk.Id);
            if (sink is null)
            {
                claims[chunk.Id] = null;
                continue;
            }

            var claim = await _revisions.BeginRetireAsync(plan.Scope, id, holder, _options.Revisions.RetireLease, now, ct).ConfigureAwait(false);
            if (claim is null)
            {
                var refs = await _revisions.GetRefAsync(plan.Scope, id, ct).ConfigureAwait(false);
                if (refs is { Count: > 0 })
                {
                    throw new InvalidOperationException("A chunk is still in use, so the erase cannot delete it yet. Resume the plan again.");
                }
            }

            claims[chunk.Id] = claim;
        }

        if (sink is not null)
        {
            await sink.DeleteAsync(plan.Scope, pending.Select(c => new ChunkId(c.Id)).ToList(), ct).ConfigureAwait(false);
        }

        var rows = 0;
        foreach (var chunk in pending)
        {
            var id = new ChunkId(chunk.Id);
            claims.TryGetValue(chunk.Id, out var claim);
            rows += await ForgetChunkAsync(plan.Scope, id, claim?.Aliases, ct).ConfigureAwait(false);
            if (_subjects is not null)
            {
                await _subjects.RemoveAsync(plan.Scope, id, ct).ConfigureAwait(false);
            }

            if (claim is not null)
            {
                var finished = await _revisions.FinishRetireAsync(plan.Scope, id, holder, ct).ConfigureAwait(false);
                if (!finished && await _revisions.GetRefAsync(plan.Scope, id, ct).ConfigureAwait(false) is not null)
                {
                    throw new InvalidOperationException("A chunk could not be removed from the revision store. Resume the plan again.");
                }
            }
        }

        var done = pending.Select(c => c.Id).ToHashSet(StringComparer.Ordinal);
        plan = plan with
        {
            Chunks = plan.Chunks.Select(c => done.Contains(c.Id) ? c with { Done = true } : c).ToList(),
            VectorsDeleted = plan.VectorsDeleted + (sink is null ? 0 : pending.Count),
            StateRowsDeleted = plan.StateRowsDeleted + rows,
            Status = ErasurePlanStatus.InProgress,
            UpdatedAt = _time.GetUtcNow(),
        };
        await _plans.SaveAsync(plan, ct).ConfigureAwait(false);
        return plan;
    }

    private async ValueTask<ErasurePlan> EnsureReceiptAsync(ErasurePlan plan, CancellationToken ct)
    {
        if (plan.ReceiptReady)
        {
            return plan;
        }

        var now = _time.GetUtcNow();
        var id = Guid.NewGuid().ToString("N");
        string? signature = null;
        int? version = null;
        var available = false;
        if (_keys is not null)
        {
            try
            {
                var key = await _keys.GetRequiredAsync(plan.Scope, ct).ConfigureAwait(false);
                version = key.Version;
                signature = ErasureReceipts.Sign(key, BuildReceipt(plan, id, now, version, null, available: true));
                available = true;
            }
            catch (KeyUnavailableException)
            {
                available = false;
            }
        }

        plan = plan with
        {
            ReceiptReady = true,
            ReceiptAvailable = available,
            ReceiptId = id,
            ReceiptAt = now,
            KeyVersion = version,
            Signature = signature,
            AuditReceiptId = _audit is null ? null : id,
            UpdatedAt = now,
        };
        await _plans.SaveAsync(plan, ct).ConfigureAwait(false);
        return plan;
    }

    private async ValueTask WriteAuditAsync(ErasurePlan plan, CancellationToken ct)
    {
        if (_audit is null || plan.AuditReceiptId is null)
        {
            return;
        }

        if (plan.Kind == ErasureTargetKind.Subject)
        {
            if (!plan.ReceiptAvailable)
            {
                return;
            }

            var receipt = ToReceipt(plan);
            if (receipt is null)
            {
                return;
            }

            var auditEvent = new AuditEvent(
                new ChunkId("erasure"),
                new DocumentId(string.Empty),
                0,
                string.Empty,
                receipt.Timestamp,
                string.Empty,
                AuditKind.SubjectErased,
                "subject erased")
            {
                Id = receipt.Id ?? plan.ReceiptId ?? string.Empty,
                Scope = plan.Scope,
                Stage = AuditStages.Erasure,
                Actor = plan.RequestedBy,
                Counts = new Dictionary<string, int>
                {
                    ["chunks"] = receipt.ChunksRemoved,
                    ["references"] = receipt.ReferencesRemoved,
                    ["revisions"] = receipt.RevisionsAffected,
                    ["subject_links"] = receipt.SubjectLinksRemoved,
                },
            };
            await _audit.WriteAsync(new[] { auditEvent }, ct).ConfigureAwait(false);
            return;
        }

        var counts = new Dictionary<string, int>
        {
            ["documents"] = plan.Documents,
            ["chunks"] = plan.VectorsDeleted,
            ["vectors"] = plan.VectorsDeleted,
            ["state_rows"] = plan.StateRowsDeleted,
        };
        var receiptEvent = new AuditEvent(
            new ChunkId(string.Empty),
            plan.DocumentId is null ? new DocumentId(string.Empty) : new DocumentId(plan.DocumentId),
            0,
            plan.Source ?? string.Empty,
            plan.ReceiptAt ?? _time.GetUtcNow(),
            string.Empty,
            AuditKind.ErasureReceipt,
            plan.Reason)
        {
            Id = plan.AuditReceiptId,
            Scope = plan.Scope,
            Stage = AuditStages.Erasure,
            Actor = plan.RequestedBy,
            Counts = counts,
        };
        await _audit.WriteAsync(new[] { receiptEvent }, ct).ConfigureAwait(false);
    }

    private async ValueTask WriteErasedAsync(
        ErasurePlan plan, DocumentId document, DocumentManifest manifest, HashSet<string> keepIds, int revision, CancellationToken ct)
    {
        if (_audit is null)
        {
            return;
        }

        var dropped = manifest.Entries
            .Select(e => e.Id.Value)
            .Concat(manifest.Entries.Select(e => e.Target.Value))
            .Where(id => !keepIds.Contains(id))
            .Distinct(StringComparer.Ordinal)
            .ToList();
        var events = new List<AuditEvent>();
        foreach (var id in dropped)
        {
            var chunk = plan.Chunks.FirstOrDefault(c => c.Id == id && c.Role == ErasureChunkRole.Target);
            if (chunk is null)
            {
                continue;
            }

            events.Add(new AuditEvent(
                new ChunkId(id),
                document,
                revision,
                manifest.Source ?? chunk.Source ?? string.Empty,
                _time.GetUtcNow(),
                "none",
                AuditKind.Erased,
                plan.Reason)
            {
                Id = plan.Id + ":erased:" + document.Value + ":" + id,
                Scope = plan.Scope,
                Language = LanguageTags.FromId(new ChunkId(id)),
                Stage = AuditStages.Erasure,
                Actor = plan.RequestedBy,
            });
        }

        if (events.Count > 0)
        {
            await _audit.WriteAsync(events, ct).ConfigureAwait(false);
        }
    }

    private async ValueTask<int> ForgetChunkAsync(string scope, ChunkId id, IReadOnlyList<ChunkId>? aliases, CancellationToken ct)
    {
        if (_fingerprints is null)
        {
            return 0;
        }

        var language = LanguageTags.FromId(id);
        var effective = LanguageTags.ScopeFor(scope, language);
        var hashes = new List<ReadOnlyMemory<byte>>();
        foreach (var item in (aliases ?? Array.Empty<ChunkId>()).Prepend(id))
        {
            if (LanguageTags.TryParseId(item, out var parsed, out _))
            {
                hashes.Add(parsed);
            }
        }

        if (hashes.Count == 0)
        {
            var owned = await _fingerprints.ListOwnedHashesAsync(effective, id, ct).ConfigureAwait(false);
            if (owned.Count == 0 && !string.Equals(effective, scope, StringComparison.Ordinal))
            {
                owned = await _fingerprints.ListOwnedHashesAsync(scope, id, ct).ConfigureAwait(false);
                effective = scope;
            }

            foreach (var hash in owned)
            {
                hashes.Add(hash);
            }
        }

        if (hashes.Count == 0)
        {
            await _fingerprints.SimHash.RemoveAsync(id, effective, ct).ConfigureAwait(false);
            await _fingerprints.MinHash.RemoveAsync(id, effective, ct).ConfigureAwait(false);
            return 0;
        }

        return await _fingerprints.ForgetAsync(effective, id, hashes, ct).ConfigureAwait(false);
    }

    private async ValueTask<int> ForgetDroppedAliasesAsync(
        string scope, DocumentId document, IReadOnlyList<ManifestEntry> old, HashSet<string> newIds, CancellationToken ct)
    {
        if (_fingerprints is null)
        {
            return 0;
        }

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
                others = await _revisions.ListDocumentsUsingAsync(scope, new[] { entry.Id }, null, 2, ct).ConfigureAwait(false);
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

            rows += await _fingerprints.ForgetExactAsync(effective, entry.Target, new ReadOnlyMemory<byte>[] { hash }, ct).ConfigureAwait(false);
        }

        return rows;
    }

    private async ValueTask<Snapshot> SnapshotAsync(string scope, IReadOnlyList<ChunkId> wanted, CancellationToken ct)
    {
        if (wanted.Count == 0)
        {
            return Snapshot.Empty;
        }

        var documents = new List<DocumentRef>();
        string? after = null;
        while (true)
        {
            var page = await _revisions.ListDocumentsUsingAsync(scope, wanted, after, PageSize, ct).ConfigureAwait(false);
            documents.AddRange(page);
            if (page.Count < PageSize)
            {
                break;
            }

            after = page[^1].Document.Value;
        }

        var ids = documents.Select(d => d.Document).Distinct().ToList();
        return await SnapshotDocumentsAsync(scope, ids, wanted.Select(c => c.Value).ToHashSet(StringComparer.Ordinal), ct).ConfigureAwait(false);
    }

    private async ValueTask<Snapshot> SnapshotDocumentsAsync(
        string scope, IReadOnlyList<DocumentId> documents, HashSet<string>? wanted, CancellationToken ct)
    {
        var eraseDocs = new HashSet<string>(StringComparer.Ordinal);
        var loaded = new List<(DocumentManifest Manifest, string? Source)>();
        foreach (var document in documents)
        {
            var manifest = await _revisions.GetAsync(scope, document, ct).ConfigureAwait(false);
            if (manifest is null || manifest.IsDeleted)
            {
                continue;
            }

            if (wanted is not null
                && !manifest.Entries.Any(e => wanted.Contains(e.Id.Value) || wanted.Contains(e.Target.Value)))
            {
                continue;
            }

            eraseDocs.Add(document.Value);
            loaded.Add((manifest, manifest.Source));
        }

        var chunks = new Dictionary<string, ErasurePlanChunk>(StringComparer.Ordinal);
        var references = 0;
        foreach (var (manifest, source) in loaded)
        {
            foreach (var entry in manifest.Entries)
            {
                var drops = wanted is null || wanted.Contains(entry.Id.Value) || wanted.Contains(entry.Target.Value);
                if (!drops)
                {
                    continue;
                }

                references++;
                if (entry.Id != entry.Target && !chunks.ContainsKey(entry.Id.Value))
                {
                    chunks[entry.Id.Value] = new ErasurePlanChunk(entry.Id.Value, ErasureChunkRole.Alias, false, manifest.Document.Value, source);
                }
            }
        }

        if (wanted is null)
        {
            var targets = new Dictionary<string, (string Document, string? Source)>(StringComparer.Ordinal);
            foreach (var (manifest, source) in loaded)
            {
                foreach (var entry in manifest.Entries)
                {
                    targets.TryAdd(entry.Target.Value, (manifest.Document.Value, source));
                }
            }

            foreach (var (target, owner) in targets)
            {
                if (await UsedOutsideAsync(scope, target, eraseDocs, ct).ConfigureAwait(false))
                {
                    continue;
                }

                chunks[target] = new ErasurePlanChunk(target, ErasureChunkRole.Target, false, owner.Document, owner.Source);
            }
        }
        else
        {
            foreach (var id in wanted)
            {
                var owner = loaded.FirstOrDefault(m => m.Manifest.Entries.Any(e => e.Id.Value == id || e.Target.Value == id));
                var documentId = owner.Manifest is null ? null : owner.Manifest.Document.Value;
                chunks[id] = new ErasurePlanChunk(id, ErasureChunkRole.Target, false, documentId, owner.Source);
            }
        }

        var docs = loaded
            .Select(m => new ErasurePlanDocument(m.Manifest.Document.Value, false))
            .OrderBy(d => d.Id, StringComparer.Ordinal)
            .ToList();
        var ordered = chunks.Values.OrderBy(c => c.Id, StringComparer.Ordinal).ToList();
        var targetsCount = ordered.Count(c => c.Role == ErasureChunkRole.Target);
        return new Snapshot(docs, ordered, references, docs.Count, targetsCount);
    }

    private async ValueTask<bool> UsedOutsideAsync(string scope, string chunk, HashSet<string> eraseDocs, CancellationToken ct)
    {
        string? after = null;
        while (true)
        {
            var page = await _revisions.ListDocumentsUsingAsync(scope, new[] { new ChunkId(chunk) }, after, PageSize, ct).ConfigureAwait(false);
            if (page.Any(d => !eraseDocs.Contains(d.Document.Value)))
            {
                return true;
            }

            if (page.Count < PageSize)
            {
                return false;
            }

            after = page[^1].Document.Value;
        }
    }

    private async ValueTask<int> CountLinksAsync(string scope, IReadOnlyList<ErasurePlanChunk> chunks, CancellationToken ct)
    {
        if (_subjects is null)
        {
            return 0;
        }

        var links = 0;
        foreach (var chunk in chunks.Where(c => c.Role == ErasureChunkRole.Target))
        {
            links += await _subjects.CountLinksAsync(scope, new ChunkId(chunk.Id), ct).ConfigureAwait(false);
        }

        return links;
    }

    private async ValueTask<ErasurePlan> RequireAsync(string scope, string planId, CancellationToken ct)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(scope);
        ArgumentException.ThrowIfNullOrWhiteSpace(planId);
        return await _plans.GetAsync(scope, planId, ct).ConfigureAwait(false)
            ?? throw new InvalidOperationException("No erasure plan with that id is stored in this scope.");
    }

    private static ErasureOutcome Outcome(ErasurePlan plan)
    {
        var result = new EraseResult(
            plan.VectorsDeleted,
            plan.StateRowsDeleted,
            plan.Documents,
            plan.Kind == ErasureTargetKind.Subject ? plan.LinkedChunks : plan.VectorsDeleted,
            plan.AuditReceiptId);
        return new ErasureOutcome(plan, result, plan.IsComplete ? ToReceipt(plan) : null);
    }

    private static ErasureReceipt? ToReceipt(ErasurePlan plan)
    {
        if (!plan.ReceiptAvailable || plan.ReceiptId is null || plan.ReceiptAt is null)
        {
            return null;
        }

        return BuildReceipt(plan, plan.ReceiptId, plan.ReceiptAt.Value, plan.KeyVersion, plan.Signature, available: true);
    }

    private static ErasureReceipt BuildReceipt(
        ErasurePlan plan, string id, DateTimeOffset at, int? version, string? signature, bool available)
    {
        var chunksRemoved = plan.Kind == ErasureTargetKind.Subject ? plan.LinkedChunks : plan.VectorsDeleted;
        var ids = plan.Chunks.Select(c => c.Id).Distinct(StringComparer.Ordinal).OrderBy(value => value, StringComparer.Ordinal).ToList();
        return new ErasureReceipt
        {
            Available = available,
            Id = id,
            Scope = plan.Scope,
            SubjectId = plan.SubjectId,
            Timestamp = at,
            ChunksRemoved = chunksRemoved,
            ReferencesRemoved = plan.ReferencesRemoved,
            RevisionsAffected = plan.RevisionsAffected,
            SubjectLinksRemoved = plan.SubjectLinksRemoved,
            ChunkIds = ids,
            KeyVersion = version,
            Signature = signature,
        };
    }

    private static string Sanitize(string reason)
    {
        var text = reason.ReplaceLineEndings(" ");
        return text.Length > ReasonLimit ? text[..ReasonLimit] : text;
    }

    private static string Hash(string text)
    {
        var bytes = SHA256.HashData(Encoding.UTF8.GetBytes(text));
        return Convert.ToHexString(bytes).ToLowerInvariant();
    }

    private readonly record struct Snapshot(
        IReadOnlyList<ErasurePlanDocument> Documents,
        IReadOnlyList<ErasurePlanChunk> Chunks,
        int References,
        int DocumentsChanged,
        int TargetCount)
    {
        public static Snapshot Empty { get; } = new(Array.Empty<ErasurePlanDocument>(), Array.Empty<ErasurePlanChunk>(), 0, 0, 0);
    }
}
