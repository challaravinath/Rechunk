namespace Rechunk.Core.Tests.Store;

/// <summary>A clock that only moves when the test says so. Leases are tested with it.</summary>
public sealed class ManualTimeProvider : TimeProvider
{
    private DateTimeOffset _now = new(2026, 1, 1, 0, 0, 0, TimeSpan.Zero);

    public override DateTimeOffset GetUtcNow() => _now;

    public void Advance(TimeSpan by) => _now += by;
}

/// <summary>Gives every text its own small vector, and fails when the test tells it to.</summary>
public sealed class ScriptedEmbedder : IChunkEmbedder
{
    public string ModelId => "test-model";

    public int Calls;

    /// <summary>Called with the texts of each call, return normally to succeed or throw to fail.</summary>
    public Action<IReadOnlyList<string>, int>? Hook { get; set; }

    public ValueTask<IReadOnlyList<ReadOnlyMemory<float>>> EmbedAsync(IReadOnlyList<string> texts, CancellationToken ct = default)
    {
        var call = Interlocked.Increment(ref Calls);
        Hook?.Invoke(texts, call);
        IReadOnlyList<ReadOnlyMemory<float>> vectors = texts.Select(t => (ReadOnlyMemory<float>)new float[] { t.Length, 1 }).ToList();
        return ValueTask.FromResult(vectors);
    }
}

public sealed class RecordingSink : IVectorSink
{
    private readonly object _gate = new();
    private readonly Dictionary<string, EmbeddedChunk> _stored = new();

    public int Calls;

    public Action<IReadOnlyList<EmbeddedChunk>, int>? Hook { get; set; }

    /// <summary>The chunk ids currently stored, from every scope.</summary>
    public IReadOnlyCollection<string> StoredIds
    {
        get
        {
            lock (_gate)
            {
                return _stored.Values.Select(c => c.Id.Value).ToList();
            }
        }
    }

    public ValueTask UpsertAsync(IReadOnlyList<EmbeddedChunk> chunks, CancellationToken ct = default)
    {
        var call = Interlocked.Increment(ref Calls);
        Hook?.Invoke(chunks, call);
        lock (_gate)
        {
            foreach (var chunk in chunks)
            {
                _stored[Key(chunk.Scope, chunk.Id)] = chunk;
            }
        }

        return ValueTask.CompletedTask;
    }

    public int DeleteCalls;

    /// <summary>Set by a test to make deletes fail.</summary>
    public Func<IReadOnlyList<ChunkId>, Exception?>? OnDelete { get; set; }

    public ValueTask DeleteAsync(string scope, IReadOnlyList<ChunkId> ids, CancellationToken ct = default)
    {
        Interlocked.Increment(ref DeleteCalls);
        if (OnDelete?.Invoke(ids) is { } error)
        {
            throw error;
        }

        lock (_gate)
        {
            foreach (var id in ids)
            {
                _stored.Remove(Key(scope, id));
            }
        }

        return ValueTask.CompletedTask;
    }

    public EmbeddedChunk? Get(string id)
    {
        lock (_gate)
        {
            foreach (var chunk in _stored.Values)
            {
                if (chunk.Id.Value == id)
                {
                    return chunk;
                }
            }

            return null;
        }
    }

    public async IAsyncEnumerable<ChunkId> ListIdsAsync(string scope, [System.Runtime.CompilerServices.EnumeratorCancellation] CancellationToken ct = default)
    {
        List<ChunkId> ids;
        lock (_gate)
        {
            ids = _stored.Values.Where(c => c.Scope == scope).Select(c => c.Id).ToList();
        }

        await Task.CompletedTask;
        foreach (var id in ids)
        {
            yield return id;
        }
    }

    private static string Key(string? scope, ChunkId id) => (scope ?? "") + ":" + id.Value;
}

/// <summary>Wraps a store so a test can make single calls fail.</summary>
public sealed class FlakyStore(IFingerprintStore inner) : IFingerprintStore
{
    public Func<ClaimRequest, Exception?>? OnClaim { get; set; }

    public Func<CommitRequest, Exception?>? OnCommit { get; set; }

    public IExactHashIndex Exact => inner.Exact;

    public INearDuplicateIndex SimHash => inner.SimHash;

    public IMinHashIndex MinHash => inner.MinHash;

    public ValueTask<ClaimResult> ClaimAsync(ClaimRequest request, CancellationToken ct = default) =>
        OnClaim?.Invoke(request) is { } error ? throw error : inner.ClaimAsync(request, ct);

    public ValueTask<bool> TryRenewLeaseAsync(RenewLeaseRequest request, CancellationToken ct = default) =>
        inner.TryRenewLeaseAsync(request, ct);

    public ValueTask<CommitResult> CommitAsync(CommitRequest request, CancellationToken ct = default) =>
        OnCommit?.Invoke(request) is { } error ? throw error : inner.CommitAsync(request, ct);

    public ValueTask<bool> ReleaseAsync(ReleaseRequest request, CancellationToken ct = default) => inner.ReleaseAsync(request, ct);

    public ValueTask<int> ForgetAsync(
        string scope, ChunkId owner, IReadOnlyList<ReadOnlyMemory<byte>> exactHashes, CancellationToken ct = default) =>
        inner.ForgetAsync(scope, owner, exactHashes, ct);

    public ValueTask<int> ForgetExactAsync(
        string scope, ChunkId owner, IReadOnlyList<ReadOnlyMemory<byte>> exactHashes, CancellationToken ct = default) =>
        inner.ForgetExactAsync(scope, owner, exactHashes, ct);

    public ValueTask<IReadOnlyList<byte[]>> ListOwnedHashesAsync(string scope, ChunkId owner, CancellationToken ct = default) =>
        inner.ListOwnedHashesAsync(scope, owner, ct);

    public ValueTask<byte[]?> FindHashByTextIdAsync(string scope, ChunkId textId, CancellationToken ct = default) =>
        inner.FindHashByTextIdAsync(scope, textId, ct);

    public ValueTask<IReadOnlyList<ExpiredClaim>> ListExpiredClaimsAsync(
        string? scope, DateTimeOffset now, int take, CancellationToken ct = default) =>
        inner.ListExpiredClaimsAsync(scope, now, take, ct);

    public ValueTask<bool> RemoveExpiredClaimAsync(ExpiredClaim claim, DateTimeOffset now, CancellationToken ct = default) =>
        inner.RemoveExpiredClaimAsync(claim, now, ct);
}
