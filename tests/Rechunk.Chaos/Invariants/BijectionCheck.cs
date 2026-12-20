namespace Rechunk.Chaos;

/// <summary>
/// After a run goes quiet, every live committed chunk must have one vector, and every vector
/// must belong to one live committed chunk. Leftover fingerprint claims are violations too.
/// </summary>
public sealed class BijectionCheck : IInvariantCheck
{
    /// <summary>How many leftover claims one store call is asked to return.</summary>
    internal const int ClaimTake = 10_000;

    public string Name => "bijection";

    public async Task<IReadOnlyList<InvariantViolation>> CheckAsync(InvariantContext context, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(context);
        ArgumentException.ThrowIfNullOrWhiteSpace(context.Scope);
        ArgumentNullException.ThrowIfNull(context.Store);
        ArgumentNullException.ThrowIfNull(context.Vectors);
        ct.ThrowIfCancellationRequested();

        var live = new HashSet<string>(StringComparer.Ordinal);
        foreach (var chunk in await context.Store.ListRefsAsync(context.Scope, ct).ConfigureAwait(false))
        {
            ct.ThrowIfCancellationRequested();
            if (chunk.Count > 0 && chunk.State == ChunkRefState.Active)
            {
                live.Add(chunk.Chunk.Value);
            }
        }

        var vectors = new HashSet<string>(StringComparer.Ordinal);
        await foreach (var id in context.Vectors.ListIdsAsync(context.Scope, ct).ConfigureAwait(false))
        {
            ct.ThrowIfCancellationRequested();
            vectors.Add(id.Value);
        }

        var violations = new List<InvariantViolation>();
        foreach (var id in live.OrderBy(value => value, StringComparer.Ordinal))
        {
            if (!vectors.Contains(id))
            {
                violations.Add(Fail(
                    "missing-vector",
                    "Committed chunk " + id + " has no vector in the sink.",
                    id));
            }
        }

        foreach (var id in vectors.OrderBy(value => value, StringComparer.Ordinal))
        {
            if (!live.Contains(id))
            {
                violations.Add(Fail(
                    "orphan-vector",
                    "Vector " + id + " has no live committed chunk in the store.",
                    id));
            }
        }

        if (context.Fingerprints is { } fingerprints)
        {
            await AddClaimViolationsAsync(fingerprints, context, violations, ct).ConfigureAwait(false);
        }

        return violations;
    }

    // ListExpiredClaimsAsync only returns pending rows whose lease has ended. Asking with
    // DateTimeOffset.MaxValue lists every leftover claim after the run has gone quiet.
    private async Task AddClaimViolationsAsync(
        IFingerprintStore fingerprints,
        InvariantContext context,
        List<InvariantViolation> violations,
        CancellationToken ct)
    {
        var page = await fingerprints
            .ListExpiredClaimsAsync(context.Scope, DateTimeOffset.MaxValue, ClaimTake, ct)
            .ConfigureAwait(false);
        foreach (var claim in page)
        {
            ct.ThrowIfCancellationRequested();
            violations.Add(Fail(
                "lingering-claim",
                "Uncommitted claim for chunk " + claim.Id.Value + " is still in the fingerprint store.",
                claim.Id.Value));
        }

        if (page.Count == ClaimTake)
        {
            violations.Add(Fail(
                "lingering-claim",
                "The fingerprint store returned " + ClaimTake + " leftover claims, so the list may be truncated.",
                context.Scope));
        }
    }

    private InvariantViolation Fail(string code, string message, string subject) =>
        new(Name, code, InvariantSeverity.Error, message, subject);
}
