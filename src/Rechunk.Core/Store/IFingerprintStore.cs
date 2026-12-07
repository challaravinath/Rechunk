namespace Rechunk;

/// <summary>
/// One place for the fingerprints of every chunk, shared by all workers. It holds the three things the
/// dedup stages look at: the exact hashes, the SimHash band index and the MinHash LSH index.
///
/// A chunk goes through a short lifecycle so that a failure never leaves it marked as seen:
///
///   Claim    pending, with a lease. Only one holder can have it. Other workers that bring the same text
///            are told it is in flight and should come back later.
///   Commit   called after the vector write worked. The hash is now final and the near duplicate indexes
///            know about the chunk.
///   Release  called when the work failed. The pending claim is dropped so the next try can take it.
///
/// If a worker dies and never calls Commit or Release, the lease runs out and another holder can take over.
/// That takeover is a new claim with a new lease token. The previous token can no longer renew, commit or release.
/// Everything is scoped per tenant, nothing matches across scopes.
/// </summary>
public interface IFingerprintStore
{
    /// <summary>Stage 1 as the pipeline sees it. Find only returns hashes that are committed.</summary>
    IExactHashIndex Exact { get; }

    /// <summary>Stage 2. Only committed chunks are in here.</summary>
    INearDuplicateIndex SimHash { get; }

    /// <summary>Stage 3. Only committed chunks are in here.</summary>
    IMinHashIndex MinHash { get; }

    /// <summary>
    /// Atomic add if new. Exactly one caller wins when many claim the same text at once. Asking again with the
    /// same holder and chunk (a retry) is fine and just extends the lease.
    /// </summary>
    ValueTask<ClaimResult> ClaimAsync(ClaimRequest request, CancellationToken ct = default);

    /// <summary>
    /// Moves the lease end forward. Succeeds only when the row is still pending and the lease token is the one
    /// this claim was given. Returns false when the claim was committed, released, or taken by someone else.
    /// </summary>
    ValueTask<bool> TryRenewLeaseAsync(RenewLeaseRequest request, CancellationToken ct = default);

    /// <summary>
    /// Makes a claim final. Safe to call twice. If the lease ran out but nobody took the hash over, the
    /// original holder can still commit. Says NotHeld when somebody else owns it now or the claim is gone.
    /// When the request carries a lease token, the pending row has to carry that same token.
    /// A token that does not match is NotHeld even if a near duplicate is already committed.
    /// When the request asks for the near duplicate check, a committed match in the same scope wins instead:
    /// the claim is released and the result names that chunk.
    /// </summary>
    ValueTask<CommitResult> CommitAsync(CommitRequest request, CancellationToken ct = default);

    /// <summary>
    /// Drops a pending claim, and anything it added to the near indexes. Does nothing for a committed hash or for
    /// a claim that belongs to somebody else. Says whether a claim was dropped. When the request carries a lease
    /// token, the pending row has to carry that same token.
    /// </summary>
    ValueTask<bool> ReleaseAsync(ReleaseRequest request, CancellationToken ct = default);

    /// <summary>
    /// Takes a committed chunk out of the store for good, for when its vector has been deleted. Removes the exact
    /// hash rows that belong to the owner (list its own hash and the hashes of the duplicates that point at it) and its
    /// entries in the SimHash and MinHash indexes. A row that is pending or belongs to another chunk is left alone, so
    /// text that was claimed again in the meantime is safe. Calling it again does nothing. Returns how many exact rows went.
    /// </summary>
    ValueTask<int> ForgetAsync(
        string scope, ChunkId owner, IReadOnlyList<ReadOnlyMemory<byte>> exactHashes, CancellationToken ct = default);

    /// <summary>
    /// Removes only the exact hash rows, and only the ones that are committed and belong to the owner. The owner's entries
    /// in the SimHash and MinHash indexes stay, so this is the way to forget the text of a duplicate that was stored as
    /// an alias while the chunk it points at stays. Returns how many rows went. The default does a find and a remove,
    /// which is not atomic: the built in stores override it with an atomic one.
    /// </summary>
    async ValueTask<int> ForgetExactAsync(
        string scope, ChunkId owner, IReadOnlyList<ReadOnlyMemory<byte>> exactHashes, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(scope);
        ArgumentNullException.ThrowIfNull(exactHashes);
        var removed = 0;
        foreach (var hash in exactHashes)
        {
            if (await Exact.FindAsync(scope, hash, ct).ConfigureAwait(false) is { } found
                && found == owner
                && await Exact.RemoveAsync(scope, hash, ct).ConfigureAwait(false))
            {
                removed++;
            }
        }

        return removed;
    }

    /// <summary>Committed hashes whose stored chunk is this owner. Empty when the id is unknown. Used when the chunk id is not the digest.</summary>
    ValueTask<IReadOnlyList<byte[]>> ListOwnedHashesAsync(string scope, ChunkId owner, CancellationToken ct = default);

    /// <summary>The digest stored for this text id, or null when there is none.</summary>
    ValueTask<byte[]?> FindHashByTextIdAsync(string scope, ChunkId textId, CancellationToken ct = default);

    /// <summary>
    /// Pending claims whose lease ended at or before <paramref name="now"/> and that were never committed.
    /// A claim still inside its lease is left out, and so is a committed row.
    /// Pass a null scope to read every scope. At most <paramref name="take"/> rows come back, ordered by scope and then by chunk id.
    /// </summary>
    ValueTask<IReadOnlyList<ExpiredClaim>> ListExpiredClaimsAsync(
        string? scope, DateTimeOffset now, int take, CancellationToken ct = default);

    /// <summary>
    /// Drops one pending claim when it is still uncommitted, its lease is still at or before <paramref name="now"/>,
    /// and the scope, chunk, holder and lease token still match. Returns false when the row was committed, renewed,
    /// taken over, or already gone. A committed row is never deleted.
    /// </summary>
    ValueTask<bool> RemoveExpiredClaimAsync(ExpiredClaim claim, DateTimeOffset now, CancellationToken ct = default);

    /// <summary>
    /// Claims every request, in order. The result list lines up with the requests. A duplicate of an earlier request
    /// in the same list is handled the same way as a later call would be. The default calls <see cref="ClaimAsync"/>
    /// once per request, so a store that does not override this behaves as it does today.
    /// If one call throws, the earlier claims have finished, the later ones are not started, and the error is a
    /// <see cref="BatchFailedException{T}"/> whose inner error is the one that call threw.
    /// </summary>
    ValueTask<IReadOnlyList<ClaimResult>> ClaimBatchAsync(IReadOnlyList<ClaimRequest> requests, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(requests);
        return StoreBatches.EachAsync(requests, (request, token) => ClaimAsync(request, token), ct);
    }

    /// <summary>
    /// Commits every request, in order. The result list lines up with the requests. The default calls
    /// <see cref="CommitAsync"/> once per request, including the near duplicate check that commit already does.
    /// If one call throws, the earlier commits have finished, the later ones are not started, and the error is a
    /// <see cref="BatchFailedException{T}"/> whose inner error is the one that call threw.
    /// </summary>
    ValueTask<IReadOnlyList<CommitResult>> CommitBatchAsync(IReadOnlyList<CommitRequest> requests, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(requests);
        return StoreBatches.EachAsync(requests, (request, token) => CommitAsync(request, token), ct);
    }

    /// <summary>
    /// Looks up near duplicate bands for each fingerprint, in order. The default asks the SimHash index and the
    /// MinHash index one fingerprint at a time. A fingerprint with no signature for a stage gets an empty list for it.
    /// </summary>
    async ValueTask<IReadOnlyList<BandLookup>> LookupBandsBatchAsync(
        string scope, IReadOnlyList<ChunkFingerprint> fingerprints, CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(scope);
        ArgumentNullException.ThrowIfNull(fingerprints);
        var results = new BandLookup[fingerprints.Count];
        for (var i = 0; i < fingerprints.Count; i++)
        {
            ct.ThrowIfCancellationRequested();
            var fingerprint = fingerprints[i];
            IReadOnlyList<NearDuplicateMatch> sim = Array.Empty<NearDuplicateMatch>();
            IReadOnlyList<NearDuplicateMatch> min = Array.Empty<NearDuplicateMatch>();
            if (fingerprint.HasSimHash)
            {
                sim = await SimHash.FindAsync(fingerprint, scope, ct).ConfigureAwait(false);
            }

            if (fingerprint.HasMinHash)
            {
                min = await MinHash.FindAsync(fingerprint, scope, ct).ConfigureAwait(false);
            }

            results[i] = new BandLookup(sim, min);
        }

        return results;
    }
}

/// <summary>Ask for a hash. Holder is whatever names one piece of work, for example the queue message id.</summary>
public sealed record ClaimRequest(
    string Scope,
    ChunkId Id,
    ReadOnlyMemory<byte> ExactHash,
    string Holder,
    TimeSpan Lease)
{
    /// <summary>1 is the unkeyed digest id. 2 is the HMAC id. Existing callers leave this at 1.</summary>
    public int HashVersion { get; init; } = ChunkIds.LegacyHashVersion;

    /// <summary>0 when no scope key is in use. Otherwise the version of the scope key that made the id.</summary>
    public int KeyVersion { get; init; }

    /// <summary>Throws when the id and the versions do not describe the same kind of row.</summary>
    public void CheckVersions()
    {
        var keyed = ChunkIds.IsKeyed(Id);
        if (HashVersion == ChunkIds.HmacHashVersion)
        {
            if (!keyed || KeyVersion < 1)
            {
                throw new ArgumentException("A keyed fingerprint needs a keyed id and a key version of 1 or more.");
            }

            return;
        }

        if (HashVersion == ChunkIds.LegacyHashVersion)
        {
            if (keyed || KeyVersion != 0)
            {
                throw new ArgumentException("A legacy fingerprint needs an unkeyed id and key version 0.");
            }

            return;
        }

        throw new ArgumentException("This hash version is not supported.");
    }
}

public enum ClaimStatus
{
    /// <summary>New hash, it is yours until the lease ends.</summary>
    Claimed,

    /// <summary>You already held it (a retry). The lease was extended.</summary>
    Renewed,

    /// <summary>The earlier holder's lease had ended and you took it over.</summary>
    TakenOver,

    /// <summary>Somebody finished this text already. Owner is the chunk that stands for it.</summary>
    AlreadyCommitted,

    /// <summary>Somebody else holds it right now. Owner is their chunk, LeaseUntil says when it frees up.</summary>
    InFlight,
}

/// <summary>
/// Status, owner and lease end for one claim. LeaseToken is set when the caller won, and empty otherwise.
/// Pass it to renew, commit and release.
/// </summary>
public readonly record struct ClaimResult(ClaimStatus Status, ChunkId Owner, DateTimeOffset? LeaseUntil = null, string? LeaseToken = null)
{
    /// <summary>True when the caller holds the claim and should do the work.</summary>
    public bool Won => Status is ClaimStatus.Claimed or ClaimStatus.Renewed or ClaimStatus.TakenOver;
}

/// <summary>
/// AliasOf is set when the chunk is not embedded and stands for another chunk (a near duplicate that is
/// skipped). Fingerprint is added to the near indexes, leave it null when there is nothing to add.
/// </summary>
public sealed record CommitRequest(
    string Scope,
    ChunkId Id,
    ReadOnlyMemory<byte> ExactHash,
    string Holder,
    ChunkId? AliasOf = null,
    ChunkFingerprint? Fingerprint = null)
{
    /// <summary>
    /// The lease token from the claim. When set, the row is committed only if it is still pending under this token.
    /// Leave it empty to match on the holder and the chunk, which is what older callers do.
    /// </summary>
    public string? LeaseToken { get; init; }

    /// <summary>
    /// When true, and this commit would add the chunk to the near indexes, the store looks for a committed
    /// near duplicate in the same scope. If one is there, the claim is released and the result names that chunk.
    /// A lease token that does not match is reported as not held and is not turned into a near duplicate.
    /// Leave this false for an alias, for the Flag policy, and for a caller that wants the older commit.
    /// </summary>
    public bool CheckNearDuplicates { get; init; }

    /// <summary>
    /// Chunks the near duplicate check must ignore. A revision passes the old chunks of the same document
    /// that are about to be replaced, so the new text is not dropped because it is close to the text it replaces.
    /// </summary>
    public IReadOnlySet<ChunkId>? NearExclude { get; init; }
}

public enum CommitStatus
{
    Committed,

    /// <summary>It was committed before, by the same chunk. Nothing changed.</summary>
    AlreadyCommitted,

    /// <summary>The claim is not yours (any more) so nothing was committed.</summary>
    NotHeld,

    /// <summary>
    /// A committed near duplicate was already in this scope. The claim was released and the chunk was not
    /// added to the near indexes. CommitResult.NearDuplicateOf is the chunk that won.
    /// </summary>
    NearDuplicate,
}

/// <summary>
/// What a commit did. NearDuplicateOf and Stage are set only when Status is NearDuplicate.
/// </summary>
public readonly record struct CommitResult(CommitStatus Status, ChunkId? NearDuplicateOf = null, MatchStage? Stage = null)
{
    public static implicit operator CommitStatus(CommitResult result) => result.Status;
}

public sealed record ReleaseRequest(string Scope, ChunkId Id, ReadOnlyMemory<byte> ExactHash, string Holder)
{
    /// <summary>
    /// The lease token from the claim. When set, the claim is released only if it is still pending under this token.
    /// Leave it empty to match on the holder and the chunk.
    /// </summary>
    public string? LeaseToken { get; init; }
}

/// <summary>
/// A pending claim whose lease has ended and that was never committed.
/// LeaseToken is the token stored on that row, so a later removal can tell this claim from one that was taken over.
/// </summary>
public sealed record ExpiredClaim(
    string Scope,
    ChunkId Id,
    byte[] ExactHash,
    string Holder,
    string LeaseToken,
    DateTimeOffset LeaseUntil);

/// <summary>
/// Ask to keep a pending claim. LeaseToken has to be the one the claim returned. Lease is how far to move the end, measured from now.
/// </summary>
public sealed record RenewLeaseRequest(
    string Scope,
    ChunkId Id,
    ReadOnlyMemory<byte> ExactHash,
    string Holder,
    string LeaseToken,
    TimeSpan Lease);

/// <summary>
/// What a dedup run hands back for a chunk it claimed. Pass it to the store to commit or release once you
/// know if the vector write worked.
///
/// AliasOf is set for a chunk that is a near duplicate of another chunk in the same batch. It is not embedded, and
/// it can only be committed once that other chunk is. If the other chunk failed, release it.
/// </summary>
public sealed record ChunkClaim(
    string Scope,
    ChunkId Id,
    ReadOnlyMemory<byte> ExactHash,
    string Holder,
    ChunkFingerprint Fingerprint,
    ChunkId? AliasOf = null,
    string? LeaseToken = null,
    bool CheckNearDuplicates = false)
{
    public CommitRequest ToCommit() => new(Scope, Id, ExactHash, Holder, AliasOf, AliasOf is null ? Fingerprint : null)
    {
        LeaseToken = LeaseToken,
        CheckNearDuplicates = AliasOf is null && CheckNearDuplicates,
    };

    public ReleaseRequest ToRelease() => new(Scope, Id, ExactHash, Holder)
    {
        LeaseToken = LeaseToken,
    };

    public RenewLeaseRequest ToRenew(TimeSpan lease) =>
        new(Scope, Id, ExactHash, Holder, LeaseToken ?? string.Empty, lease);
}

internal static class LeaseTokens
{
    public static string New() => Guid.NewGuid().ToString("N");

    /// <summary>An empty token keeps the older holder and chunk check. A token that was passed has to match the stored one.</summary>
    public static bool Matches(string? stored, string? supplied)
    {
        if (string.IsNullOrEmpty(supplied))
        {
            return true;
        }

        return string.Equals(stored ?? string.Empty, supplied, StringComparison.Ordinal);
    }
}
