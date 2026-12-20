using System.Runtime.CompilerServices;

namespace Rechunk.Chaos;

/// <summary>
/// After a finished erasure, no live chunk ref, active revision, vector row, or fingerprint
/// may remain for an erased subject.
/// </summary>
public sealed class ErasureRemnantCheck : IInvariantCheck
{
    /// <summary>How many documents one store call is asked to return.</summary>
    internal const int DocumentPage = 256;

    /// <summary>How many leftover claims one store call is asked to return.</summary>
    internal const int ClaimTake = 10_000;

    public string Name => "erasure-remnant";

    public async Task<IReadOnlyList<InvariantViolation>> CheckAsync(InvariantContext context, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(context);
        ArgumentException.ThrowIfNullOrWhiteSpace(context.Scope);
        ArgumentNullException.ThrowIfNull(context.Store);
        ArgumentNullException.ThrowIfNull(context.Vectors);
        ct.ThrowIfCancellationRequested();

        var subjects = CollectSubjects(context.ErasedSubjects);
        if (subjects.Count == 0)
        {
            return Array.Empty<InvariantViolation>();
        }

        var owners = await CollectOwnersAsync(context, subjects, ct).ConfigureAwait(false);
        var violations = new List<InvariantViolation>();
        await AddRevisionViolationsAsync(context, subjects, owners, violations, ct).ConfigureAwait(false);
        await AddVectorViolationsAsync(context, subjects, owners, violations, ct).ConfigureAwait(false);
        if (context.Fingerprints is { } fingerprints)
        {
            await AddFingerprintViolationsAsync(fingerprints, context, owners, violations, ct).ConfigureAwait(false);
        }

        return violations;
    }

    private static List<string> CollectSubjects(IReadOnlyList<string>? erased)
    {
        var subjects = new List<string>();
        if (erased is null || erased.Count == 0)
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

    private async Task<Dictionary<string, string>> CollectOwnersAsync(
        InvariantContext context,
        List<string> subjects,
        CancellationToken ct)
    {
        var owners = new Dictionary<string, string>(StringComparer.Ordinal);
        foreach (var subject in subjects)
        {
            ct.ThrowIfCancellationRequested();
            if (context.ErasedSubjectChunks is { } map && map.TryGetValue(subject, out var chunks) && chunks is not null)
            {
                foreach (var chunk in chunks)
                {
                    ArgumentException.ThrowIfNullOrWhiteSpace(chunk.Value, nameof(context.ErasedSubjectChunks));
                    owners.TryAdd(chunk.Value, subject);
                }
            }

            // A document named after the subject still belongs to that subject if it was not cleared.
            var manifest = await context.Store.GetAsync(context.Scope, new DocumentId(subject), ct).ConfigureAwait(false);
            if (manifest is null)
            {
                continue;
            }

            foreach (var entry in manifest.Entries)
            {
                owners.TryAdd(entry.Id.Value, subject);
                owners.TryAdd(entry.Target.Value, subject);
            }
        }

        return owners;
    }

    private async Task AddRevisionViolationsAsync(
        InvariantContext context,
        List<string> subjects,
        Dictionary<string, string> owners,
        List<InvariantViolation> violations,
        CancellationToken ct)
    {
        foreach (var chunk in await context.Store.ListRefsAsync(context.Scope, ct).ConfigureAwait(false))
        {
            ct.ThrowIfCancellationRequested();
            if (owners.TryGetValue(chunk.Chunk.Value, out var subject))
            {
                violations.Add(Fail(
                    "revision-ref",
                    "Revision store still has chunk ref " + chunk.Chunk.Value + " for erased subject " + subject + ".",
                    subject));
            }
        }

        var reported = new HashSet<string>(StringComparer.Ordinal);
        foreach (var subject in subjects)
        {
            ct.ThrowIfCancellationRequested();
            var manifest = await context.Store.GetAsync(context.Scope, new DocumentId(subject), ct).ConfigureAwait(false);
            if (manifest is { IsDeleted: false })
            {
                reported.Add(subject);
                violations.Add(Fail(
                    "revision-document",
                    "Revision store still has an active revision of document " + subject + " for erased subject " + subject + ".",
                    subject));
            }
        }

        if (owners.Count == 0)
        {
            return;
        }

        var wanted = owners.Keys.Select(id => new ChunkId(id)).ToArray();
        await foreach (var document in ListDocumentsUsingAsync(context, wanted, ct).ConfigureAwait(false))
        {
            ct.ThrowIfCancellationRequested();
            if (!reported.Add(document.Value))
            {
                continue;
            }

            var manifest = await context.Store.GetAsync(context.Scope, document, ct).ConfigureAwait(false);
            if (manifest is null)
            {
                continue;
            }

            foreach (var entry in manifest.Entries)
            {
                if (owners.TryGetValue(entry.Target.Value, out var subject)
                    || owners.TryGetValue(entry.Id.Value, out subject))
                {
                    violations.Add(Fail(
                        "revision-document",
                        "Revision store still has document " + document.Value + " using chunk " + entry.Target.Value
                            + " for erased subject " + subject + ".",
                        subject));
                    break;
                }
            }
        }
    }

    private async Task AddVectorViolationsAsync(
        InvariantContext context,
        List<string> subjects,
        Dictionary<string, string> owners,
        List<InvariantViolation> violations,
        CancellationToken ct)
    {
        var subjectSet = new HashSet<string>(subjects, StringComparer.Ordinal);
        await foreach (var id in context.Vectors.ListIdsAsync(context.Scope, ct).ConfigureAwait(false))
        {
            ct.ThrowIfCancellationRequested();
            var row = await context.Vectors.FindAsync(context.Scope, id, ct).ConfigureAwait(false);
            if (row is null)
            {
                continue;
            }

            string? subject = null;
            if (owners.TryGetValue(id.Value, out var owner))
            {
                subject = owner;
            }
            else if (subjectSet.Contains(row.Document.Value))
            {
                subject = row.Document.Value;
            }

            if (subject is null)
            {
                continue;
            }

            violations.Add(Fail(
                "vector-row",
                "Vector sink still has vector " + id.Value + " for erased subject " + subject + ".",
                subject));
        }
    }

    private async Task AddFingerprintViolationsAsync(
        IFingerprintStore fingerprints,
        InvariantContext context,
        Dictionary<string, string> owners,
        List<InvariantViolation> violations,
        CancellationToken ct)
    {
        foreach (var pair in owners.OrderBy(item => item.Key, StringComparer.Ordinal))
        {
            ct.ThrowIfCancellationRequested();
            var chunk = new ChunkId(pair.Key);
            var hashes = await fingerprints.ListOwnedHashesAsync(context.Scope, chunk, ct).ConfigureAwait(false);
            var byText = await fingerprints.FindHashByTextIdAsync(context.Scope, chunk, ct).ConfigureAwait(false);
            if (hashes.Count > 0 || byText is not null)
            {
                violations.Add(Fail(
                    "fingerprint-row",
                    "Fingerprint store still has a live entry for chunk " + pair.Key + " of erased subject " + pair.Value + ".",
                    pair.Value));
            }
        }

        // DateTimeOffset.MaxValue lists every leftover claim after the run has gone quiet.
        var page = await fingerprints
            .ListExpiredClaimsAsync(context.Scope, DateTimeOffset.MaxValue, ClaimTake, ct)
            .ConfigureAwait(false);
        foreach (var claim in page)
        {
            ct.ThrowIfCancellationRequested();
            if (owners.TryGetValue(claim.Id.Value, out var subject))
            {
                violations.Add(Fail(
                    "fingerprint-claim",
                    "Fingerprint store still has a pending claim for chunk " + claim.Id.Value
                        + " of erased subject " + subject + ".",
                    subject));
            }
        }
    }

    private async IAsyncEnumerable<DocumentId> ListDocumentsUsingAsync(
        InvariantContext context,
        IReadOnlyCollection<ChunkId> chunks,
        [EnumeratorCancellation] CancellationToken ct)
    {
        string? after = null;
        while (true)
        {
            IReadOnlyList<DocumentRef> page;
            try
            {
                page = await context.Store
                    .ListDocumentsUsingAsync(context.Scope, chunks, after, DocumentPage, ct)
                    .ConfigureAwait(false);
            }
            catch (NotSupportedException)
            {
                yield break;
            }

            if (page.Count == 0)
            {
                yield break;
            }

            foreach (var document in page)
            {
                yield return document.Document;
            }

            after = page[^1].Document.Value;
            if (page.Count < DocumentPage)
            {
                yield break;
            }
        }
    }

    private InvariantViolation Fail(string code, string message, string subject) =>
        new(Name, code, InvariantSeverity.Error, message, subject);
}
