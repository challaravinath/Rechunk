namespace Rechunk.Chaos;

/// <summary>
/// Inputs for one post-run invariant pass. Later checks can read the optional stores
/// without changing the checks that already run.
/// </summary>
public sealed record InvariantContext
{
    /// <summary>Scope whose live chunks and vectors are compared.</summary>
    public required string Scope { get; init; }

    /// <summary>Revision store that holds committed chunk refs for the scope.</summary>
    public required IRevisionStore Store { get; init; }

    /// <summary>Chaos vector sink whose ids must match the live chunks.</summary>
    public required SqliteChaosVectorSink Vectors { get; init; }

    /// <summary>Fingerprint store, when the run wants leftover-claim inspection.</summary>
    public IFingerprintStore? Fingerprints { get; init; }

    /// <summary>Audit log for later receipt and PII checks. Unused by the bijection check.</summary>
    public IAuditLog? Audit { get; init; }

    /// <summary>Clock used when a check asks the store about leases.</summary>
    public DateTimeOffset Now { get; init; } = DateTimeOffset.UtcNow;

    /// <summary>
    /// Subject ids that a finished erasure was supposed to remove. Null or empty skips the remnant check.
    /// </summary>
    public IReadOnlyList<string>? ErasedSubjects { get; init; }

    /// <summary>
    /// Chunk ids that belonged to each erased subject. Keys are the same subject ids as <see cref="ErasedSubjects"/>.
    /// </summary>
    public IReadOnlyDictionary<string, IReadOnlyList<ChunkId>>? ErasedSubjectChunks { get; init; }

    /// <summary>
    /// Signed erasure receipts recorded for this run. Null or empty skips receipt verification
    /// unless <see cref="ErasedSubjects"/> is populated.
    /// </summary>
    public IReadOnlyList<ErasureReceipt>? Receipts { get; init; }

    /// <summary>
    /// Key provider used to verify receipt signatures with the version written on each receipt.
    /// Required when <see cref="Receipts"/> is populated.
    /// </summary>
    public IKeyProvider? Keys { get; init; }

    /// <summary>
    /// Recorded audit events to scan for raw PII. Null means this list is not used.
    /// When this, <see cref="AuditLines"/> and <see cref="Audit"/> are all unset, the PII scan returns no violations.
    /// </summary>
    public IReadOnlyList<AuditEvent>? AuditEvents { get; init; }

    /// <summary>Serialized audit lines to scan. Null means this list is not used.</summary>
    public IReadOnlyList<string>? AuditLines { get; init; }

    /// <summary>Detector that looks for raw PII in audit text. Null skips the detector scan.</summary>
    public IPiiDetector? PiiDetector { get; init; }

    /// <summary>Synthetic canary tokens that must not appear in any audit entry.</summary>
    public IReadOnlyList<string>? CanaryTokens { get; init; }

    /// <summary>Extra forbidden substrings that must not appear in any audit entry.</summary>
    public IReadOnlyList<string>? ForbiddenSubstrings { get; init; }
}

/// <summary>One post-run invariant. Checks run in the order the checker was given.</summary>
public interface IInvariantCheck
{
    /// <summary>Stable name written into the report and into each violation.</summary>
    string Name { get; }

    /// <summary>Looks at the stores and returns every violation this check found.</summary>
    Task<IReadOnlyList<InvariantViolation>> CheckAsync(InvariantContext context, CancellationToken ct);
}

/// <summary>Runs a list of invariant checks and collects their violations into one report.</summary>
public sealed class InvariantChecker
{
    private readonly IReadOnlyList<IInvariantCheck> _checks;

    public InvariantChecker(IReadOnlyList<IInvariantCheck> checks)
    {
        ArgumentNullException.ThrowIfNull(checks);
        foreach (var check in checks)
        {
            ArgumentNullException.ThrowIfNull(check);
            ArgumentException.ThrowIfNullOrWhiteSpace(check.Name);
        }

        _checks = checks;
    }

    /// <summary>Runs every check in order and returns the combined report.</summary>
    public async Task<InvariantReport> RunAsync(InvariantContext context, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(context);
        ArgumentException.ThrowIfNullOrWhiteSpace(context.Scope);
        ArgumentNullException.ThrowIfNull(context.Store);
        ArgumentNullException.ThrowIfNull(context.Vectors);
        ct.ThrowIfCancellationRequested();

        var names = new List<string>(_checks.Count);
        var violations = new List<InvariantViolation>();
        foreach (var check in _checks)
        {
            ct.ThrowIfCancellationRequested();
            names.Add(check.Name);
            var found = await check.CheckAsync(context, ct).ConfigureAwait(false);
            ArgumentNullException.ThrowIfNull(found);
            violations.AddRange(found);
        }

        return new InvariantReport(names, violations);
    }
}
