namespace Rechunk.Chaos;

/// <summary>
/// After a run, every recorded audit event and serialized audit line must be free of raw PII
/// and of the synthetic canary tokens planted for the run.
/// </summary>
public sealed class AuditPiiScanCheck : IInvariantCheck
{
    public string Name => "audit-pii-scan";

    public async Task<IReadOnlyList<InvariantViolation>> CheckAsync(InvariantContext context, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(context);
        ArgumentException.ThrowIfNullOrWhiteSpace(context.Scope);
        ArgumentNullException.ThrowIfNull(context.Store);
        ArgumentNullException.ThrowIfNull(context.Vectors);
        ct.ThrowIfCancellationRequested();

        var entries = await CollectEntriesAsync(context, ct).ConfigureAwait(false);
        if (entries.Count == 0)
        {
            return Array.Empty<InvariantViolation>();
        }

        var canaries = CollectNeedles(context.CanaryTokens, context.ForbiddenSubstrings);
        var violations = new List<InvariantViolation>();
        var seen = new HashSet<string>(StringComparer.Ordinal);
        foreach (var entry in entries)
        {
            ct.ThrowIfCancellationRequested();
            if (context.PiiDetector is { } detector)
            {
                await AddPiiViolationsAsync(detector, entry, violations, seen, ct).ConfigureAwait(false);
            }

            AddCanaryViolations(canaries, entry, violations, seen);
        }

        return violations;
    }

    private static async Task<List<ScanEntry>> CollectEntriesAsync(InvariantContext context, CancellationToken ct)
    {
        var entries = new List<ScanEntry>();
        if (context.AuditEvents is { } recorded)
        {
            foreach (var auditEvent in recorded)
            {
                ArgumentNullException.ThrowIfNull(auditEvent);
                entries.Add(FromEvent(entries.Count, auditEvent));
            }
        }

        if (context.Audit is { } audit)
        {
            await foreach (var auditEvent in audit.QueryAsync(new AuditQuery(), ct).ConfigureAwait(false))
            {
                ct.ThrowIfCancellationRequested();
                ArgumentNullException.ThrowIfNull(auditEvent);
                entries.Add(FromEvent(entries.Count, auditEvent));
            }
        }

        if (context.AuditLines is { } lines)
        {
            foreach (var line in lines)
            {
                ArgumentNullException.ThrowIfNull(line);
                var index = entries.Count;
                entries.Add(new ScanEntry(index, "line-" + index, null, new[] { ("serialized", line) }));
            }
        }

        return entries;
    }

    private static ScanEntry FromEvent(int index, AuditEvent auditEvent)
    {
        var fields = new List<(string Field, string Text)>();
        AddField(fields, "Id", auditEvent.Id);
        AddField(fields, "Chunk", auditEvent.Chunk.Value);
        AddField(fields, "Document", auditEvent.Document.Value);
        AddField(fields, "Source", auditEvent.Source);
        AddField(fields, "EmbeddingModel", auditEvent.EmbeddingModel);
        AddField(fields, "Reason", auditEvent.Reason);
        AddField(fields, "Scope", auditEvent.Scope);
        AddField(fields, "Language", auditEvent.Language);
        AddField(fields, "Stage", auditEvent.Stage);
        AddField(fields, "Actor", auditEvent.Actor);
        AddField(fields, "Related", auditEvent.Related?.Value);
        if (auditEvent.Findings is { } findings)
        {
            for (var i = 0; i < findings.Count; i++)
            {
                AddField(fields, "Findings[" + i + "].Type", findings[i].Type.Name);
            }
        }

        if (auditEvent.Counts is { } counts)
        {
            foreach (var key in counts.Keys)
            {
                AddField(fields, "Counts." + key, key);
            }
        }

        AddField(fields, "serialized", AuditEventJson.Serialize(auditEvent));
        var id = string.IsNullOrWhiteSpace(auditEvent.Id) ? "index-" + index : auditEvent.Id;
        return new ScanEntry(index, id, auditEvent.Language, fields);
    }

    private static void AddField(List<(string Field, string Text)> fields, string name, string? text)
    {
        if (!string.IsNullOrEmpty(text))
        {
            fields.Add((name, text));
        }
    }

    private static List<CanaryNeedle> CollectNeedles(
        IReadOnlyList<string>? canaries,
        IReadOnlyList<string>? forbidden)
    {
        var needles = new List<CanaryNeedle>();
        AddNeedles(needles, canaries, "canary");
        AddNeedles(needles, forbidden, "forbidden");
        return needles;
    }

    private static void AddNeedles(List<CanaryNeedle> needles, IReadOnlyList<string>? values, string kind)
    {
        if (values is null)
        {
            return;
        }

        for (var i = 0; i < values.Count; i++)
        {
            ArgumentException.ThrowIfNullOrWhiteSpace(values[i]);
            needles.Add(new CanaryNeedle(kind, i, values[i]));
        }
    }

    private async Task AddPiiViolationsAsync(
        IPiiDetector detector,
        ScanEntry entry,
        List<InvariantViolation> violations,
        HashSet<string> seen,
        CancellationToken ct)
    {
        foreach (var (field, text) in entry.Fields)
        {
            ct.ThrowIfCancellationRequested();
            var findings = await detector.DetectAsync(text, entry.Language, ct).ConfigureAwait(false);
            ArgumentNullException.ThrowIfNull(findings);
            foreach (var finding in findings)
            {
                ArgumentNullException.ThrowIfNull(finding);
                var category = string.IsNullOrWhiteSpace(finding.Type.Name) ? "pii" : finding.Type.Name;
                // Named fields are scanned before the serialized line, so the first hit keeps the field name.
                if (!seen.Add(entry.Index + "|pii|" + category))
                {
                    continue;
                }

                violations.Add(Fail(
                    "raw-pii",
                    "Audit entry " + entry.Id + " (index " + entry.Index + ") field " + field
                        + " contains " + category + " PII.",
                    entry.Id));
            }
        }
    }

    private void AddCanaryViolations(
        List<CanaryNeedle> canaries,
        ScanEntry entry,
        List<InvariantViolation> violations,
        HashSet<string> seen)
    {
        foreach (var needle in canaries)
        {
            foreach (var (field, text) in entry.Fields)
            {
                if (text.IndexOf(needle.Value, StringComparison.OrdinalIgnoreCase) < 0)
                {
                    continue;
                }

                if (!seen.Add(entry.Index + "|" + needle.Kind + "|" + needle.Index))
                {
                    break;
                }

                violations.Add(Fail(
                    needle.Kind + "-leak",
                    "Audit entry " + entry.Id + " (index " + entry.Index + ") field " + field
                        + " contains " + needle.Kind + " rule " + needle.Kind + "-" + needle.Index + ".",
                    entry.Id));
                break;
            }
        }
    }

    private InvariantViolation Fail(string code, string message, string subject) =>
        new(Name, code, InvariantSeverity.Error, message, subject);

    private sealed record ScanEntry(
        int Index,
        string Id,
        string? Language,
        IReadOnlyList<(string Field, string Text)> Fields);

    private readonly record struct CanaryNeedle(string Kind, int Index, string Value);
}
