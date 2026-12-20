namespace Rechunk.Chaos;

/// <summary>
/// After a finished erasure, every expected subject has a signed receipt, and every
/// recorded receipt verifies under the scope key named on that receipt.
/// </summary>
public sealed class ReceiptVerificationCheck : IInvariantCheck
{
    public string Name => "receipt-verification";

    public async Task<IReadOnlyList<InvariantViolation>> CheckAsync(InvariantContext context, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(context);
        ArgumentException.ThrowIfNullOrWhiteSpace(context.Scope);
        ArgumentNullException.ThrowIfNull(context.Store);
        ArgumentNullException.ThrowIfNull(context.Vectors);
        ct.ThrowIfCancellationRequested();

        var receipts = CollectReceipts(context.Receipts);
        var subjects = CollectSubjects(context.ErasedSubjects);
        if (receipts.Count == 0 && subjects.Count == 0)
        {
            return Array.Empty<InvariantViolation>();
        }

        var violations = new List<InvariantViolation>();
        var bySubject = new Dictionary<string, List<ErasureReceipt>>(StringComparer.Ordinal);
        foreach (var receipt in receipts)
        {
            ct.ThrowIfCancellationRequested();
            await AddReceiptViolationsAsync(context, receipt, subjects, violations, ct).ConfigureAwait(false);
            if (receipt.SubjectId is { Length: > 0 } subject)
            {
                if (!bySubject.TryGetValue(subject, out var list))
                {
                    list = new List<ErasureReceipt>();
                    bySubject[subject] = list;
                }

                list.Add(receipt);
            }
        }

        foreach (var subject in subjects)
        {
            ct.ThrowIfCancellationRequested();
            if (!bySubject.TryGetValue(subject, out var owned))
            {
                violations.Add(Fail(
                    "missing-receipt",
                    "Erased subject " + subject + " has no recorded erasure receipt.",
                    subject));
                continue;
            }

            AddChunkViolations(context, subject, owned, violations);
        }

        return violations;
    }

    private static List<ErasureReceipt> CollectReceipts(IReadOnlyList<ErasureReceipt>? receipts)
    {
        var collected = new List<ErasureReceipt>();
        if (receipts is null)
        {
            return collected;
        }

        foreach (var receipt in receipts)
        {
            ArgumentNullException.ThrowIfNull(receipt);
            collected.Add(receipt);
        }

        return collected;
    }

    private static List<string> CollectSubjects(IReadOnlyList<string>? erased)
    {
        var subjects = new List<string>();
        if (erased is null)
        {
            return subjects;
        }

        var seen = new HashSet<string>(StringComparer.Ordinal);
        foreach (var subject in erased)
        {
            ArgumentException.ThrowIfNullOrWhiteSpace(subject);
            if (seen.Add(subject))
            {
                subjects.Add(subject);
            }
        }

        subjects.Sort(StringComparer.Ordinal);
        return subjects;
    }

    private async Task AddReceiptViolationsAsync(
        InvariantContext context,
        ErasureReceipt receipt,
        List<string> subjects,
        List<InvariantViolation> violations,
        CancellationToken ct)
    {
        var named = NameOf(receipt);
        if (TryMalformedReason(receipt, out var malformed))
        {
            violations.Add(Fail("malformed-receipt", "Receipt " + named + " " + malformed + ".", named));
            return;
        }

        if (!string.Equals(receipt.Scope, context.Scope, StringComparison.Ordinal))
        {
            violations.Add(Fail(
                "scope-mismatch",
                "Receipt " + named + " is for scope " + receipt.Scope + ", not " + context.Scope + ".",
                named));
        }

        if (subjects.Count > 0
            && (receipt.SubjectId is not { Length: > 0 } subjectId
                || !subjects.Contains(subjectId, StringComparer.Ordinal)))
        {
            violations.Add(Fail(
                "subject-mismatch",
                "Receipt " + named + " names subject " + (receipt.SubjectId ?? "(none)")
                    + ", which is not in the erased subject list.",
                named));
        }

        if (HasBadCounts(receipt))
        {
            violations.Add(Fail("chunk-mismatch", "Receipt " + named + " has inconsistent chunk counts.", named));
        }

        if (context.Keys is not { } keys)
        {
            violations.Add(Fail(
                "missing-verifier",
                "Receipt " + named + " cannot be verified because no key provider is configured.",
                named));
            return;
        }

        if (await ErasureReceipts.VerifyAsync(keys, receipt, ct).ConfigureAwait(false))
        {
            return;
        }

        var version = receipt.KeyVersion!.Value;
        if (await keys.GetVersionAsync(receipt.Scope, version, ct).ConfigureAwait(false) is null)
        {
            violations.Add(Fail(
                "unknown-key",
                "Receipt " + named + " names key version " + version + " for scope " + receipt.Scope
                    + ", and that key is not available.",
                named));
            return;
        }

        violations.Add(Fail(
            "invalid-signature",
            "Receipt " + named + " failed signature verification under the configured key.",
            named));
    }

    private void AddChunkViolations(
        InvariantContext context,
        string subject,
        List<ErasureReceipt> receipts,
        List<InvariantViolation> violations)
    {
        if (context.ErasedSubjectChunks is not { } map
            || !map.TryGetValue(subject, out var expected)
            || expected is null
            || expected.Count == 0)
        {
            return;
        }

        var listed = new HashSet<string>(StringComparer.Ordinal);
        foreach (var receipt in receipts)
        {
            foreach (var id in receipt.ChunkIds ?? Array.Empty<string>())
            {
                if (!string.IsNullOrWhiteSpace(id))
                {
                    listed.Add(id);
                }
            }
        }

        foreach (var chunk in expected)
        {
            ArgumentException.ThrowIfNullOrWhiteSpace(chunk.Value, nameof(context.ErasedSubjectChunks));
            if (!listed.Contains(chunk.Value))
            {
                violations.Add(Fail(
                    "chunk-mismatch",
                    "Receipt for erased subject " + subject + " does not list chunk " + chunk.Value + ".",
                    subject));
            }
        }
    }

    private static bool HasBadCounts(ErasureReceipt receipt) =>
        receipt.ChunksRemoved < 0
        || receipt.ReferencesRemoved < 0
        || receipt.RevisionsAffected < 0
        || receipt.SubjectLinksRemoved < 0
        || (receipt.ChunksRemoved > 0 && (receipt.ChunkIds is null || receipt.ChunkIds.Count == 0));

    private static bool TryMalformedReason(ErasureReceipt receipt, out string reason)
    {
        if (!receipt.Available)
        {
            reason = "is not available";
            return true;
        }

        if (string.IsNullOrWhiteSpace(receipt.Id))
        {
            reason = "has no receipt id";
            return true;
        }

        if (string.IsNullOrWhiteSpace(receipt.Scope))
        {
            reason = "has no scope";
            return true;
        }

        if (receipt.KeyVersion is not int version || version < 1)
        {
            reason = "has no usable key version";
            return true;
        }

        if (string.IsNullOrWhiteSpace(receipt.Signature) || !IsHexSignature(receipt.Signature))
        {
            reason = "has a missing or malformed signature";
            return true;
        }

        if (receipt.ChunkIds is not null)
        {
            foreach (var id in receipt.ChunkIds)
            {
                if (string.IsNullOrWhiteSpace(id))
                {
                    reason = "lists a blank chunk id";
                    return true;
                }
            }
        }

        reason = string.Empty;
        return false;
    }

    private static bool IsHexSignature(string signature)
    {
        if (signature.Length != 64)
        {
            return false;
        }

        try
        {
            return Convert.FromHexString(signature).Length == 32;
        }
        catch (FormatException)
        {
            return false;
        }
    }

    private static string NameOf(ErasureReceipt receipt) =>
        !string.IsNullOrWhiteSpace(receipt.Id) ? receipt.Id
        : !string.IsNullOrWhiteSpace(receipt.SubjectId) ? receipt.SubjectId
        : string.IsNullOrWhiteSpace(receipt.Scope) ? "unknown" : receipt.Scope;

    private InvariantViolation Fail(string code, string message, string subject) =>
        new(Name, code, InvariantSeverity.Error, message, subject);
}
