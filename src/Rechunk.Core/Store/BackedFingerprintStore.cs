namespace Rechunk;

/// <summary>
/// A shared store built on a backend (SQLite, Redis or your own). The exact hash rows and the band storage live
/// in the backend. The SimHash and MinHash logic runs here, so every backend behaves the same way.
/// </summary>
public class BackedFingerprintStore : IFingerprintStore, IMigratableFingerprints
{
    private readonly IFingerprintBackend _backend;
    private readonly TimeProvider _time;
    private readonly RechunkOptions _options;
    private readonly BandedSimHashIndex _simHash;
    private readonly BandedMinHashIndex _minHash;

    public BackedFingerprintStore(IFingerprintBackend backend, RechunkOptions? options = null, TimeProvider? time = null)
    {
        _backend = backend ?? throw new ArgumentNullException(nameof(backend));
        _options = options ?? new RechunkOptions();
        _time = time ?? TimeProvider.System;
        var bands = _options.KeyProvider is null ? null : BandKeys.For(_options.KeyProvider);

        _simHash = new BandedSimHashIndex(backend, _options.SimHash.MaxHammingDistance, bands);
        _minHash = new BandedMinHashIndex(backend, _options.MinHash, bands);
        Exact = new StoreExactIndex(this, backend.FindCommittedAsync, backend.RemoveAsync);
    }

    public IExactHashIndex Exact { get; }

    public INearDuplicateIndex SimHash => _simHash;

    public IMinHashIndex MinHash => _minHash;

    public ValueTask<ClaimResult> ClaimAsync(ClaimRequest request, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(request);
        return _backend.ClaimAsync(request, _time.GetUtcNow(), ct);
    }

    /// <summary>
    /// One clock reading for the whole list, then each request in order. A clock that stays still gives the same
    /// lease ends as calling <see cref="ClaimAsync"/> once per request.
    /// </summary>
    public ValueTask<IReadOnlyList<ClaimResult>> ClaimBatchAsync(IReadOnlyList<ClaimRequest> requests, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(requests);
        return _backend.ClaimBatchAsync(requests, _time.GetUtcNow(), ct);
    }

    public ValueTask<bool> TryRenewLeaseAsync(RenewLeaseRequest request, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(request);
        return _backend.TryRenewLeaseAsync(request, _time.GetUtcNow(), ct);
    }

    public async ValueTask<CommitResult> CommitAsync(CommitRequest request, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(request);
        if (WantsNearCheck(request))
        {
            var fingerprint = request.Fingerprint!.Value;
            var sim = fingerprint.HasSimHash ? _simHash.Describe(request.Scope, request.Id, fingerprint) : (BandWrite?)null;
            var min = fingerprint.HasMinHash ? _minHash.Describe(request.Scope, request.Id, fingerprint) : (BandWrite?)null;
            return await _backend.CommitExclusiveAsync(
                request,
                token => NearDuplicateSelector.SelectAsync(
                    _options, _simHash, _minHash, request.Scope, fingerprint, request.NearExclude, request.Id, token),
                sim,
                min,
                ct).ConfigureAwait(false);
        }

        var status = await _backend.CommitAsync(request, ct).ConfigureAwait(false);

        // The hash is final first, the near indexes follow. Running this again repairs a half finished commit.
        if (status != CommitStatus.NotHeld && request.AliasOf is null && request.Fingerprint is { } plain)
        {
            if (plain.HasSimHash)
            {
                await _simHash.AddAsync(request.Id, request.Scope, plain, ct).ConfigureAwait(false);
            }

            if (plain.HasMinHash)
            {
                await _minHash.AddAsync(request.Id, request.Scope, plain, ct).ConfigureAwait(false);
            }
        }

        return new CommitResult(status);
    }

    private static bool WantsNearCheck(CommitRequest request) =>
        request.CheckNearDuplicates
        && request.AliasOf is null
        && request.Fingerprint is { } fingerprint
        && (fingerprint.HasSimHash || fingerprint.HasMinHash);

    public ValueTask<bool> ReleaseAsync(ReleaseRequest request, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(request);
        return _backend.ReleaseAsync(request, ct);
    }

    public async ValueTask<int> ForgetAsync(
        string scope, ChunkId owner, IReadOnlyList<ReadOnlyMemory<byte>> exactHashes, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(scope);
        ArgumentNullException.ThrowIfNull(exactHashes);

        // The near entries go first, so a chunk is never findable by its fingerprint after its hash is gone.
        await _simHash.RemoveAsync(owner, scope, ct).ConfigureAwait(false);
        await _minHash.RemoveAsync(owner, scope, ct).ConfigureAwait(false);

        var removed = 0;
        foreach (var hash in exactHashes)
        {
            if (await _backend.RemoveOwnedAsync(scope, hash, owner, ct).ConfigureAwait(false))
            {
                removed++;
            }
        }

        return removed;
    }

    public async ValueTask<int> ForgetExactAsync(
        string scope, ChunkId owner, IReadOnlyList<ReadOnlyMemory<byte>> exactHashes, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(scope);
        ArgumentNullException.ThrowIfNull(exactHashes);
        var removed = 0;
        foreach (var hash in exactHashes)
        {
            if (await _backend.RemoveOwnedAsync(scope, hash, owner, ct).ConfigureAwait(false))
            {
                removed++;
            }
        }

        return removed;
    }

    public ValueTask<IReadOnlyList<byte[]>> ListOwnedHashesAsync(string scope, ChunkId owner, CancellationToken ct = default) =>
        _backend.ListOwnedHashesAsync(scope, owner, ct);

    public ValueTask<byte[]?> FindHashByTextIdAsync(string scope, ChunkId textId, CancellationToken ct = default) =>
        _backend.FindHashByTextIdAsync(scope, textId, ct);

    public ValueTask<IReadOnlyList<ExpiredClaim>> ListExpiredClaimsAsync(
        string? scope, DateTimeOffset now, int take, CancellationToken ct = default)
    {
        if (take < 1)
        {
            throw new ArgumentOutOfRangeException(nameof(take), "Take has to be at least 1.");
        }

        if (scope is not null && string.IsNullOrWhiteSpace(scope))
        {
            throw new ArgumentException("Scope cannot be empty.", nameof(scope));
        }

        return _backend.ListExpiredClaimsAsync(scope, now, take, ct);
    }

    public ValueTask<bool> RemoveExpiredClaimAsync(ExpiredClaim claim, DateTimeOffset now, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(claim);
        return _backend.RemoveExpiredClaimAsync(claim, now, ct);
    }

    public async ValueTask<IReadOnlyList<BandLookup>> LookupBandsBatchAsync(
        string scope, IReadOnlyList<ChunkFingerprint> fingerprints, CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(scope);
        ArgumentNullException.ThrowIfNull(fingerprints);
        var sim = await _simHash.FindManyAsync(scope, fingerprints, ct).ConfigureAwait(false);
        var min = await _minHash.FindManyAsync(scope, fingerprints, ct).ConfigureAwait(false);
        var results = new BandLookup[fingerprints.Count];
        for (var i = 0; i < fingerprints.Count; i++)
        {
            results[i] = new BandLookup(sim[i], min[i]);
        }

        return results;
    }

    private IMigratableFingerprints Migration =>
        _backend as IMigratableFingerprints
        ?? throw new NotSupportedException("This fingerprint backend cannot migrate keyed ids.");

    public ValueTask<MigrationPreview> PreviewAsync(string userScope, ScopeKey key, RechunkOptions options, CancellationToken ct = default) =>
        Migration.PreviewAsync(userScope, key, options, ct);

    public ValueTask BeginAsync(string userScope, CancellationToken ct = default) => Migration.BeginAsync(userScope, ct);

    public ValueTask<FingerprintMove> MoveNextAsync(string userScope, ScopeKey key, RechunkOptions options, CancellationToken ct = default) =>
        Migration.MoveNextAsync(userScope, key, options, ct);

    public ValueTask<IReadOnlyDictionary<string, string>> ReadMapAsync(string userScope, CancellationToken ct = default) =>
        Migration.ReadMapAsync(userScope, ct);

    public ValueTask CompleteAsync(string userScope, int keyVersion, CancellationToken ct = default) =>
        Migration.CompleteAsync(userScope, keyVersion, ct);
}
