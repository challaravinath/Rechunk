namespace Rechunk.Chaos;

/// <summary>How serious one invariant failure is.</summary>
public enum InvariantSeverity
{
    /// <summary>The run left state that the invariant does not allow.</summary>
    Error,
}

/// <summary>One failed invariant, named by the check that found it.</summary>
public sealed record InvariantViolation(
    string Check,
    string Code,
    InvariantSeverity Severity,
    string Message,
    string? Subject = null);

/// <summary>The result of running a list of invariant checks.</summary>
public sealed record InvariantReport(
    IReadOnlyList<string> ChecksRun,
    IReadOnlyList<InvariantViolation> Violations)
{
    /// <summary>True when every check finished with no violations.</summary>
    public bool Passed => Violations.Count == 0;

    /// <summary>A short plain-text summary of the checks and any violations.</summary>
    public string ToSummary()
    {
        if (Passed)
        {
            return ChecksRun.Count == 0
                ? "Passed. No checks ran."
                : "Passed. " + ChecksRun.Count + " check(s): " + string.Join(", ", ChecksRun) + ".";
        }

        var lines = new List<string>
        {
            "Failed. " + Violations.Count + " violation(s) across " + ChecksRun.Count + " check(s).",
        };
        foreach (var violation in Violations)
        {
            var subject = string.IsNullOrEmpty(violation.Subject) ? string.Empty : " [" + violation.Subject + "]";
            lines.Add(violation.Check + " " + violation.Code + subject + ": " + violation.Message);
        }

        return string.Join(Environment.NewLine, lines);
    }
}
