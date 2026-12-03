namespace Rechunk;

/// <summary>What an erasure plan is aimed at. The numbers are stored, so do not reorder them.</summary>
public enum ErasureTargetKind
{
    Subject = 1,

    Document = 2,

    Source = 3,

    Chunks = 4,
}

/// <summary>Where a stored erasure plan is. Planned and InProgress are unfinished. Completed is finished.</summary>
public enum ErasurePlanStatus
{
    Planned = 0,

    InProgress = 1,

    Completed = 2,
}

/// <summary>
/// A chunk frozen by a plan. Target chunks are deleted from the vector sink when a sink is passed.
/// Alias chunks are ids that pointed at a target. They are listed on the receipt and are not deleted as their own vector.
/// </summary>
public enum ErasureChunkRole
{
    Target = 0,

    Alias = 1,
}

/// <summary>One frozen chunk id on an erasure plan.</summary>
public sealed record ErasurePlanChunk(string Id, ErasureChunkRole Role, bool Done, string? DocumentId, string? Source);

/// <summary>One document a plan will rewrite. Cleared is true once that rewrite has been committed.</summary>
public sealed record ErasurePlanDocument(string Id, bool Cleared);

/// <summary>
/// A durable erasure plan. It names the scope and the target, the chunk ids and documents frozen when it was planned,
/// and how far the deletes have got. It does not contain chunk text or a subject value.
/// </summary>
public sealed record ErasurePlan
{
    public required string Id { get; init; }

    public required string Scope { get; init; }

    public required ErasureTargetKind Kind { get; init; }

    /// <summary>Stable key for this target, so a second call while the plan is unfinished resumes the same plan.</summary>
    public required string Selector { get; init; }

    public string? DocumentId { get; init; }

    public string? Source { get; init; }

    /// <summary>Kind of the subject, when this plan erases a subject. The value is not stored.</summary>
    public string? SubjectKind { get; init; }

    /// <summary>Keyed subject id, or null when the value was empty or this plan is not a subject erasure.</summary>
    public string? SubjectId { get; init; }

    public string Reason { get; init; } = string.Empty;

    public string RequestedBy { get; init; } = string.Empty;

    public ErasurePlanStatus Status { get; init; }

    public DateTimeOffset CreatedAt { get; init; }

    public DateTimeOffset UpdatedAt { get; init; }

    public int BatchSize { get; init; }

    public IReadOnlyList<ErasurePlanChunk> Chunks { get; init; } = Array.Empty<ErasurePlanChunk>();

    public IReadOnlyList<ErasurePlanDocument> DocumentsToClear { get; init; } = Array.Empty<ErasurePlanDocument>();

    public bool ManifestsDone { get; init; }

    public bool LettersDone { get; init; }

    public int VectorsDeleted { get; init; }

    public int StateRowsDeleted { get; init; }

    public int Documents { get; init; }

    public int ReferencesRemoved { get; init; }

    public int RevisionsAffected { get; init; }

    public int SubjectLinksRemoved { get; init; }

    /// <summary>Chunks linked to the subject, or the target chunks of another kind. Aliases are not included.</summary>
    public int LinkedChunks { get; init; }

    public int ExtraStateRows { get; init; }

    public bool ReceiptReady { get; init; }

    public bool ReceiptAvailable { get; init; }

    public string? ReceiptId { get; init; }

    public DateTimeOffset? ReceiptAt { get; init; }

    public int? KeyVersion { get; init; }

    public string? Signature { get; init; }

    public string? AuditReceiptId { get; init; }

    public bool IsComplete => Status == ErasurePlanStatus.Completed;

    public IEnumerable<ErasurePlanChunk> RemainingTargets =>
        Chunks.Where(c => c.Role == ErasureChunkRole.Target && !c.Done);
}

/// <summary>
/// What to freeze and erase. Document, source, subject and chunk ids are the target. Leave the ones you do not use empty.
/// BatchSize is how many chunk ids are deleted and then checkpointed together. Null uses <see cref="RevisionOptions.ErasureBatchSize"/>.
/// </summary>
public sealed record ErasureRequest(
    string Scope,
    ErasureTargetKind Kind,
    string Reason,
    string RequestedBy,
    DocumentId? Document = null,
    string? Source = null,
    SubjectRef? Subject = null,
    IReadOnlyList<ChunkId>? Chunks = null,
    int? BatchSize = null);

/// <summary>
/// The plan after a resume or a confirm, the counts in the same shape as <see cref="EraseResult"/>, and the signed receipt
/// when the plan is finished and the scope has a key.
/// </summary>
public sealed record ErasureOutcome(ErasurePlan Plan, EraseResult Result, ErasureReceipt? Receipt);

/// <summary>
/// Stores erasure plans. An unfinished plan freezes its chunk ids, documents and subject id so a later ingest cannot
/// put that data back while the plan is still running. Completing the plan lifts the freeze.
/// </summary>
public interface IErasurePlanStore
{
    /// <summary>
    /// Inserts the plan. When an unfinished plan already uses the same selector in this scope, that plan is returned
    /// and the new one is not stored.
    /// </summary>
    ValueTask<ErasurePlan> CreateAsync(ErasurePlan plan, CancellationToken ct = default);

    ValueTask SaveAsync(ErasurePlan plan, CancellationToken ct = default);

    ValueTask<ErasurePlan?> GetAsync(string scope, string planId, CancellationToken ct = default);

    ValueTask<ErasurePlan?> FindIncompleteAsync(string scope, string selector, CancellationToken ct = default);

    /// <summary>Unfinished plans, oldest first. A null scope lists every scope this store holds.</summary>
    ValueTask<IReadOnlyList<ErasurePlan>> ListIncompleteAsync(string? scope, CancellationToken ct = default);

    ValueTask<bool> IsChunkFrozenAsync(string scope, string chunkId, CancellationToken ct = default);

    ValueTask<bool> IsDocumentFrozenAsync(string scope, string documentId, CancellationToken ct = default);

    ValueTask<bool> IsSubjectFrozenAsync(string scope, string subjectId, CancellationToken ct = default);
}
