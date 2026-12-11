using System.Globalization;
using System.Text;

namespace Rechunk.RealData;

public static partial class BatchProof
{
    private static string LimitsText() =>
        "These times are from one process on the machine that ran the proof. A CI runner is noisy, and a container started for the run is not tuned. "
        + "The embedder is not in the clock. Fingerprints are computed before the clock starts. Each batch size uses a fresh store. "
        + "The single path calls ClaimAsync and CommitAsync one chunk at a time, and looks up bands one fingerprint at a time. "
        + "The batch path calls LookupBandsBatchAsync, ClaimBatchAsync and CommitBatchAsync for each group. "
        + "CommitBatchAsync on the store still checks near duplicates one chunk at a time, because each check reads the index the previous chunk may have changed, so the commit does not collapse to one round trip. "
        + "The claim batch and the band lookup are the calls that do. "
        + "In memory has no statement counter. Its round trips are the claim calls and the commit calls, and a batch runs those one after another. "
        + "SQLite round trips are statements from SqliteCommandCounter, and the transaction count is listed beside them. "
        + "Redis round trips are the scripts and commands RedisRoundTrips counts. "
        + "SQL Server round trips are the server round trips the connection reports. "
        + "The files have counts and timings only. Chunk text is not written out.";

    private static string RenderMarkdown(ProofReport report)
    {
        var text = new StringBuilder();
        text.AppendLine("# Batch write path");
        text.AppendLine();
        text.AppendLine("## Environment");
        text.AppendLine();
        text.AppendLine("| | |");
        text.AppendLine("| --- | --- |");
        text.AppendLine("| OS | " + Cell(report.Environment.Os) + " |");
        text.AppendLine("| CPU | " + Cell(report.Environment.Cpu) + " |");
        text.AppendLine("| memory | " + Cell(report.Environment.Memory) + " |");
        text.AppendLine("| .NET | " + Cell(report.Environment.Framework) + " |");
        text.AppendLine("| processors | " + report.Environment.ProcessorCount.ToString(CultureInfo.InvariantCulture) + " |");
        text.AppendLine("| runner | " + Cell(report.Environment.Runner) + " |");
        text.AppendLine("| SQLite client | " + Cell(report.Environment.SqliteClient) + " |");
        text.AppendLine("| SQLite engine | " + Cell(report.Environment.SqliteEngine) + " |");
        text.AppendLine("| Redis client | " + Cell(report.Environment.RedisClient) + " |");
        text.AppendLine("| SQL client | " + Cell(report.Environment.SqlClient) + " |");
        text.AppendLine();
        text.AppendLine("## Dataset");
        text.AppendLine();
        text.AppendLine("| | |");
        text.AppendLine("| --- | --- |");
        text.AppendLine("| source | " + Cell(report.Dataset.Source) + " |");
        text.AppendLine("| url | " + Cell(report.Dataset.Url) + " |");
        text.AppendLine("| pin | " + Cell(report.Dataset.Pin) + " |");
        text.AppendLine("| pin date | " + Cell(report.Dataset.PinDate) + " |");
        text.AppendLine("| license | " + Cell(report.Dataset.License) + " |");
        text.AppendLine("| license name | " + Cell(report.Dataset.LicenseName) + " |");
        text.AppendLine("| license url | " + Cell(report.Dataset.LicenseUrl) + " |");
        text.AppendLine("| files | " + report.Dataset.Files.ToString(CultureInfo.InvariantCulture) + " |");
        text.AppendLine("| chunks | " + report.Dataset.Chunks.ToString(CultureInfo.InvariantCulture) + " |");
        text.AppendLine("| sample files | " + report.Dataset.SampleFiles.ToString(CultureInfo.InvariantCulture) + " |");
        text.AppendLine("| chunk limit | " + report.Dataset.ChunkLimit.ToString(CultureInfo.InvariantCulture) + " |");
        text.AppendLine("| seed | " + report.Dataset.Seed.ToString(CultureInfo.InvariantCulture) + " |");
        text.AppendLine();
        text.AppendLine(report.Dataset.Note);
        text.AppendLine();
        if (!string.IsNullOrWhiteSpace(report.Dataset.Attribution))
        {
            text.AppendLine(report.Dataset.Attribution);
            text.AppendLine();
        }

        text.AppendLine("## Limits");
        text.AppendLine();
        text.AppendLine(report.Limits);
        text.AppendLine();

        foreach (var store in report.Stores)
        {
            text.AppendLine("## " + store.Name);
            text.AppendLine();
            if (!store.Ran)
            {
                text.AppendLine("not run: " + store.Reason);
                text.AppendLine();
                continue;
            }

            if (!string.IsNullOrEmpty(store.ServerVersion))
            {
                text.AppendLine("server: " + store.ServerVersion);
                text.AppendLine();
            }

            if (!string.IsNullOrEmpty(store.Error))
            {
                text.AppendLine("error: " + store.Error);
                text.AppendLine();
            }

            foreach (var size in store.Sizes)
            {
                text.AppendLine("### batch size " + size.BatchSize.ToString(CultureInfo.InvariantCulture));
                text.AppendLine();
                text.AppendLine("| | single call | batch |");
                text.AppendLine("| --- | --- | --- |");
                Row(text, "chunks", size.Single.Chunks, size.Batch.Chunks);
                Row(text, "claimed", size.Single.Claimed, size.Batch.Claimed);
                Row(text, "committed", size.Single.Committed, size.Batch.Committed);
                Row(text, "skipped", size.Single.Skipped, size.Batch.Skipped);
                Row(text, "claim already committed", size.Single.ClaimAlready, size.Batch.ClaimAlready);
                Row(text, "claim in flight", size.Single.ClaimInFlight, size.Batch.ClaimInFlight);
                Row(text, "commit already committed", size.Single.CommitAlready, size.Batch.CommitAlready);
                Row(text, "near duplicate", size.Single.NearDuplicate, size.Batch.NearDuplicate);
                Row(text, "not held", size.Single.NotHeld, size.Batch.NotHeld);
                Row(text, "round trips", size.Single.RoundTrips, size.Batch.RoundTrips);
                Row(text, "claim round trips", size.Single.ClaimRoundTrips, size.Batch.ClaimRoundTrips);
                Row(text, "commit round trips", size.Single.CommitRoundTrips, size.Batch.CommitRoundTrips);
                if (size.Single.ClaimTransactions is not null || size.Batch.ClaimTransactions is not null)
                {
                    Row(text, "claim transactions", size.Single.ClaimTransactions ?? 0, size.Batch.ClaimTransactions ?? 0);
                    Row(text, "commit transactions", size.Single.CommitTransactions ?? 0, size.Batch.CommitTransactions ?? 0);
                }

                text.AppendLine("| median ms per chunk | " + Ms(size.Single.MedianChunkMs) + " | " + Ms(size.Batch.MedianChunkMs) + " |");
                text.AppendLine("| p95 ms per chunk | " + Ms(size.Single.P95ChunkMs) + " | " + Ms(size.Batch.P95ChunkMs) + " |");
                text.AppendLine("| median ms per batch | " + Ms(size.Single.MedianBatchMs) + " | " + Ms(size.Batch.MedianBatchMs) + " |");
                text.AppendLine("| p95 ms per batch | " + Ms(size.Single.P95BatchMs) + " | " + Ms(size.Batch.P95BatchMs) + " |");
                text.AppendLine();
                foreach (var check in size.Checks)
                {
                    text.AppendLine(Mark(check));
                }

                text.AppendLine();
            }

            if (store.Race is not null)
            {
                text.AppendLine("### WritePathInvariant");
                text.AppendLine();
                text.AppendLine("seeds " + string.Join(", ", store.Race.Seeds));
                text.AppendLine();
                foreach (var check in store.Race.Checks)
                {
                    text.AppendLine(Mark(check));
                }

                text.AppendLine();
            }
        }

        text.AppendLine(report.Ok ? "result: pass" : "result: fail");
        text.AppendLine();
        return text.ToString();
    }

    private static void Row(StringBuilder text, string name, int single, int batch)
    {
        text.AppendLine("| " + name + " | " + single.ToString(CultureInfo.InvariantCulture) + " | " + batch.ToString(CultureInfo.InvariantCulture) + " |");
    }

    private static string Mark(CheckReport check) =>
        (check.Pass ? "pass" : "fail") + " " + check.Name + " (" + check.Detail + ")";

    private static string Ms(double value) => value.ToString("F4", CultureInfo.InvariantCulture);

    private static string Cell(string? value) => string.IsNullOrEmpty(value) ? "" : value.Replace('|', '/').Replace('\n', ' ').Replace('\r', ' ');
}
