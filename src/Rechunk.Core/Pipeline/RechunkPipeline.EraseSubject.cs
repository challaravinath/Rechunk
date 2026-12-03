namespace Rechunk;

public sealed partial class RechunkPipeline
{
    /// <summary>
    /// Erases what this scope holds about one person, including near copies that point at those chunks.
    /// The value is normalized and keyed the same way the subject index keys it. The receipt is signed under the scope key.
    /// It names the keyed subject id, the keyed chunk ids, and the counts. It does not contain the value, the chunk text, or a fingerprint.
    /// A scope with no key provider has no subject index and no key to sign with: the result is not available, and dedup is unchanged.
    /// A subject with no links is not an error. The receipt is signed and the counts are zero.
    /// Calling it again for the same subject returns another signed receipt with zero counts.
    /// The removal is stored as an erasure plan and this method runs that plan to the end.
    /// Vectors live in your store. Delete the chunk ids from the receipt there yourself.
    /// </summary>
    public async ValueTask<ErasureReceipt> EraseSubjectAsync(string scope, SubjectRef subject, CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(scope);
        if (_keys is null || _subjects is null)
        {
            return ErasureReceipt.NotAvailable(scope);
        }

        var plan = await _erasure.PlanAsync(
            new ErasureRequest(scope, ErasureTargetKind.Subject, "subject erased", "erase", Subject: subject), ct).ConfigureAwait(false);
        await _erasure.ResumeAsync(scope, plan.Id, null, ct).ConfigureAwait(false);
        var outcome = await _erasure.ConfirmAsync(scope, plan.Id, ct: ct).ConfigureAwait(false);
        return outcome.Receipt ?? ErasureReceipt.NotAvailable(scope);
    }

    /// <summary>
    /// True when the signature matches the receipt fields under the scope key named by the receipt.
    /// A receipt that records a key version is checked with that version, so it still verifies after the scope key is rotated.
    /// False when the scope has no key, the receipt was not signed, or any signed field was changed.
    /// </summary>
    public async ValueTask<bool> VerifyErasureReceiptAsync(string scope, ErasureReceipt receipt, CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(scope);
        ArgumentNullException.ThrowIfNull(receipt);
        if (!receipt.Available || receipt.Signature is null || !string.Equals(receipt.Scope, scope, StringComparison.Ordinal))
        {
            return false;
        }

        if (_keys is null)
        {
            return false;
        }

        if (receipt.KeyVersion is int version)
        {
            return await ErasureReceipts.VerifyAsync(_keys, receipt, ct).ConfigureAwait(false);
        }

        ScopeKey key;
        try
        {
            key = await _keys.GetRequiredAsync(scope, ct).ConfigureAwait(false);
        }
        catch (KeyUnavailableException)
        {
            return false;
        }

        return ErasureReceipts.Matches(key, receipt);
    }
}
