namespace Rechunk;

public enum BandKind
{
    SimHash = 1,
    MinHash = 2,
}

/// <summary>One slice of a fingerprint: the band number and the value of that band.</summary>
public readonly record struct BandKey(int Band, ulong Key);

/// <summary>A stored fingerprint of the near duplicate indexes. The payload means nothing to the backend.</summary>
public sealed record BandEntry(string Id, byte[] Payload);

/// <summary>One chunk to file under band keys. The payload is opaque to the backend.</summary>
public readonly record struct BandWrite(string Id, byte[] Payload, IReadOnlyList<BandKey> Keys);

/// <summary>
/// What a database has to offer for the near duplicate indexes: rows filed under band keys, found again by key.
/// All the SimHash and MinHash logic stays in Rechunk, so a new backend only moves bytes around.
/// Every method is scoped, and one scope never sees the rows of another.
/// </summary>
public interface IBandStorage
{
    /// <summary>
    /// Stores the payload under the id and files the id under every key. If the id is already there the payload is
    /// replaced. An id always carries the same fingerprint (it comes from the text), so the keys stay the same.
    /// </summary>
    ValueTask PutAsync(
        string scope, BandKind kind, string id, byte[] payload, IReadOnlyList<BandKey> keys, CancellationToken ct = default);

    /// <summary>Removes the id and its keys. Says whether it was there.</summary>
    ValueTask<bool> DeleteAsync(
        string scope, BandKind kind, string id, IReadOnlyList<BandKey> keys, CancellationToken ct = default);

    ValueTask<byte[]?> GetAsync(string scope, BandKind kind, string id, CancellationToken ct = default);

    /// <summary>Every stored entry filed under at least one of the keys, each one once.</summary>
    ValueTask<IReadOnlyList<BandEntry>> QueryAsync(
        string scope, BandKind kind, IReadOnlyList<BandKey> keys, CancellationToken ct = default);

    /// <summary>
    /// Looks up every key list, in order. The result list lines up with <paramref name="keySets"/>.
    /// The default calls <see cref="QueryAsync"/> once per list.
    /// </summary>
    async ValueTask<IReadOnlyList<IReadOnlyList<BandEntry>>> QueryBatchAsync(
        string scope, BandKind kind, IReadOnlyList<IReadOnlyList<BandKey>> keySets, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(scope);
        ArgumentNullException.ThrowIfNull(keySets);
        var pages = new IReadOnlyList<BandEntry>[keySets.Count];
        for (var i = 0; i < keySets.Count; i++)
        {
            ct.ThrowIfCancellationRequested();
            pages[i] = await QueryAsync(scope, kind, keySets[i], ct).ConfigureAwait(false);
        }

        return pages;
    }
}

/// <summary>
/// The part of a shared store that a database implements: the exact hash rows with their pending and
/// committed state, plus the band storage. The rules for each call are the ones on IFingerprintStore.
/// Times come from the caller so that every backend and every test uses the same clock.
/// </summary>
public interface IFingerprintBackend : IBandStorage
{
    /// <summary>Has to be atomic: with many callers for the same hash, exactly one of them wins.</summary>
    ValueTask<ClaimResult> ClaimAsync(ClaimRequest request, DateTimeOffset now, CancellationToken ct = default);

    /// <summary>
    /// Extends a pending claim. Succeeds only when the row is still pending and the lease token is the one
    /// handed out for this claim. <paramref name="now"/> is the caller's clock, as with ClaimAsync.
    /// </summary>
    ValueTask<bool> TryRenewLeaseAsync(RenewLeaseRequest request, DateTimeOffset now, CancellationToken ct = default);

    /// <summary>Only the exact hash row. The near indexes are not touched here.</summary>
    ValueTask<CommitStatus> CommitAsync(CommitRequest request, CancellationToken ct = default);

    /// <summary>
    /// Commits the exact row and the near index rows in one step, or releases the claim when
    /// <paramref name="decide"/> names a committed near duplicate. The lease is checked before
    /// <paramref name="decide"/> runs, and again before anything is written. A bad lease returns
    /// NotHeld and does not release the row. The delegate reads the near indexes while this call
    /// keeps other commits in the same scope from landing a near duplicate.
    /// </summary>
    ValueTask<CommitResult> CommitExclusiveAsync(
        CommitRequest request,
        Func<CancellationToken, ValueTask<NearDuplicateMatch?>> decide,
        BandWrite? simHash,
        BandWrite? minHash,
        CancellationToken ct = default);

    ValueTask<bool> ReleaseAsync(ReleaseRequest request, CancellationToken ct = default);

    /// <summary>The owner of a committed hash, or null when it is unknown or still pending.</summary>
    ValueTask<ChunkId?> FindCommittedAsync(string scope, ReadOnlyMemory<byte> exactHash, CancellationToken ct = default);

    /// <summary>Removes the row whatever its state. Says whether it was there.</summary>
    ValueTask<bool> RemoveAsync(string scope, ReadOnlyMemory<byte> exactHash, CancellationToken ct = default);

    /// <summary>
    /// Removes the row only when it is committed and belongs to the owner (a chunk's own hash and the hashes of the
    /// duplicates that point at it). A row that is pending, or owned by another chunk, stays. Says whether a row went.
    /// </summary>
    ValueTask<bool> RemoveOwnedAsync(string scope, ReadOnlyMemory<byte> exactHash, ChunkId owner, CancellationToken ct = default);

    /// <summary>Committed hashes whose stored chunk is this owner. Used when the chunk id is not the digest.</summary>
    ValueTask<IReadOnlyList<byte[]>> ListOwnedHashesAsync(string scope, ChunkId owner, CancellationToken ct = default);

    /// <summary>The digest stored for this text id, or null. The text id is the id of that text, even when the row points at another chunk.</summary>
    ValueTask<byte[]?> FindHashByTextIdAsync(string scope, ChunkId textId, CancellationToken ct = default);

    /// <summary>Pending, uncommitted claims whose lease ended at or before <paramref name="now"/>. See <see cref="IFingerprintStore.ListExpiredClaimsAsync"/>.</summary>
    ValueTask<IReadOnlyList<ExpiredClaim>> ListExpiredClaimsAsync(
        string? scope, DateTimeOffset now, int take, CancellationToken ct = default);

    /// <summary>Drops one expired pending claim when it is still that same row. See <see cref="IFingerprintStore.RemoveExpiredClaimAsync"/>.</summary>
    ValueTask<bool> RemoveExpiredClaimAsync(ExpiredClaim claim, DateTimeOffset now, CancellationToken ct = default);

    /// <summary>
    /// Claims every request at the same <paramref name="now"/>, in order. A duplicate of an earlier request in the
    /// list is handled the same way as a later call at that time. The default calls <see cref="ClaimAsync"/> once per
    /// request. If one call throws, the earlier claims have finished and the later ones are not started.
    /// </summary>
    ValueTask<IReadOnlyList<ClaimResult>> ClaimBatchAsync(
        IReadOnlyList<ClaimRequest> requests, DateTimeOffset now, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(requests);
        return StoreBatches.EachAsync(requests, (request, token) => ClaimAsync(request, now, token), ct);
    }

    /// <summary>
    /// Commits every exact row, in order. The near indexes are not touched here, same as <see cref="CommitAsync"/>.
    /// The default calls that method once per request. If one call throws, the earlier commits have finished and the
    /// later ones are not started.
    /// </summary>
    ValueTask<IReadOnlyList<CommitStatus>> CommitBatchAsync(
        IReadOnlyList<CommitRequest> requests, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(requests);
        return StoreBatches.EachAsync(requests, (request, token) => CommitAsync(request, token), ct);
    }
}
