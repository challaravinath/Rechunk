namespace Rechunk;

/// <summary>
/// Picks the committed chunk a new one would be folded into. The rules are the same ones the pipeline uses
/// before embedding: SimHash within the index distance, confirmed by MinHash when that is turned on,
/// then MinHash on its own, and the number, negation and identifier guards in both cases.
/// </summary>
internal static class NearDuplicateSelector
{
    public static bool IsBlocked(RechunkOptions options, ChunkFingerprint fingerprint, NearDuplicateMatch candidate)
    {
        if (options.GuardNumbersAndNegations && candidate.GuardSignature != fingerprint.GuardSignature)
        {
            return true;
        }

        if (options.GuardIdentifierOnlyChanges
            && candidate.ContentSignature == fingerprint.ContentSignature
            && candidate.IdentifierSignature != fingerprint.IdentifierSignature)
        {
            return true;
        }

        return false;
    }

    public static async ValueTask<NearDuplicateMatch?> SelectAsync(
        RechunkOptions options,
        INearDuplicateIndex? simHash,
        IMinHashIndex? minHash,
        string scope,
        ChunkFingerprint fingerprint,
        IReadOnlySet<ChunkId>? excluded,
        ChunkId? ignore,
        CancellationToken ct)
    {
        var minHashOn = minHash is not null && fingerprint.HasMinHash;

        if (simHash is not null && fingerprint.HasSimHash)
        {
            var found = await simHash.FindAsync(fingerprint, scope, ct).ConfigureAwait(false);
            foreach (var candidate in found
                .Where(c => Keep(c, excluded, ignore))
                .OrderBy(c => c.HammingDistance)
                .ThenBy(c => c.Existing.Value, StringComparer.Ordinal))
            {
                if (IsBlocked(options, fingerprint, candidate))
                {
                    continue;
                }

                double? jaccard = null;
                if (minHashOn)
                {
                    jaccard = await minHash!.EstimateJaccardAsync(scope, candidate.Existing, fingerprint.MinHash, ct).ConfigureAwait(false);
                }

                if (minHashOn && options.SimHash.ConfirmWithMinHash && (jaccard is null || jaccard < options.MinHash.Threshold))
                {
                    continue;
                }

                return candidate with { EstimatedJaccard = jaccard };
            }
        }

        if (!minHashOn)
        {
            return null;
        }

        var loose = await minHash!.FindAsync(fingerprint, scope, ct).ConfigureAwait(false);
        foreach (var candidate in loose
            .Where(c => Keep(c, excluded, ignore))
            .OrderByDescending(c => c.EstimatedJaccard)
            .ThenBy(c => c.Existing.Value, StringComparer.Ordinal))
        {
            if (!IsBlocked(options, fingerprint, candidate))
            {
                return candidate;
            }
        }

        return null;
    }

    private static bool Keep(NearDuplicateMatch candidate, IReadOnlySet<ChunkId>? excluded, ChunkId? ignore) =>
        (excluded is null || !excluded.Contains(candidate.Existing))
        && (ignore is null || candidate.Existing != ignore);
}
