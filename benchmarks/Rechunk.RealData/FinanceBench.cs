using System.Globalization;
using System.Text.Json;
using Parquet.Serialization;

namespace Rechunk.RealData;

public static class FinanceBench
{
    private static readonly Dictionary<string, string> LabelForType = new(StringComparer.Ordinal)
    {
        ["email"] = "email",
        ["phone"] = "phone_number",
        ["ssn"] = "ssn",
        ["card"] = "credit_card_number",
        ["iban"] = "iban",
        ["api_key"] = "api_key",
    };

    public static async Task RunAsync()
    {
        Console.WriteLine("## finance gretel");
        BenchStore.PrintMachine();
        var parquet = await DataCache.GetAsync("gretel-english.parquet", Pins.GretelUrl, Pins.GretelSha256);
        var rows = await ReadGretelAsync(parquet);
        Console.WriteLine("documents: " + rows.Count.ToString(CultureInfo.InvariantCulture));
        var detector = new BuiltInPiiDetector();
        var byLabel = new Dictionary<string, LabelScore>(StringComparer.Ordinal);
        var findingChunks = 0;
        var findingTotal = 0;
        var byFinding = new Dictionary<string, FindingScore>(StringComparer.Ordinal);
        var offsetMiss = 0;
        var spans = 0;
        var caught = 0;
        var documentsWithSpan = 0;

        foreach (var row in rows)
        {
            if (row.Spans.Count > 0)
            {
                documentsWithSpan++;
            }

            var found = detector.Scan(row.Text);
            if (found.Count > 0)
            {
                findingChunks++;
                findingTotal += found.Count;
            }

            foreach (var hit in found)
            {
                if (!byFinding.TryGetValue(hit.Type.Name, out var score))
                {
                    score = new FindingScore();
                    byFinding[hit.Type.Name] = score;
                }

                score.Findings++;
                var overlapped = false;
                var expected = false;
                LabelForType.TryGetValue(hit.Type.Name, out var expectedLabel);
                foreach (var span in row.Spans)
                {
                    if (hit.Start < span.End && span.Start < hit.End)
                    {
                        overlapped = true;
                        if (expectedLabel is not null && span.Label == expectedLabel)
                        {
                            expected = true;
                        }
                    }
                }

                if (expected)
                {
                    score.OnExpectedLabel++;
                }
                else if (overlapped)
                {
                    score.OnOtherLabel++;
                }
                else
                {
                    score.OnNoLabel++;
                }
            }

            foreach (var span in row.Spans)
            {
                spans++;
                if (span.Start < 0 || span.End > row.Text.Length || span.Start > span.End)
                {
                    offsetMiss++;
                }

                if (!byLabel.TryGetValue(span.Label, out var score))
                {
                    score = new LabelScore();
                    byLabel[span.Label] = score;
                }

                score.Spans++;
                var hit = false;
                foreach (var finding in found)
                {
                    if (finding.Start < span.End && span.Start < finding.End)
                    {
                        hit = true;
                        break;
                    }
                }

                if (hit)
                {
                    score.Overlapped++;
                    caught++;
                }
            }
        }

        Console.WriteLine("documents with at least one labeled span: " + documentsWithSpan.ToString(CultureInfo.InvariantCulture));
        Console.WriteLine("labeled spans: " + spans.ToString(CultureInfo.InvariantCulture));
        Console.WriteLine("spans whose offsets fall outside the text: " + offsetMiss.ToString(CultureInfo.InvariantCulture));
        Console.WriteLine("spans overlapped by a built-in finding: " + caught.ToString(CultureInfo.InvariantCulture));
        Console.WriteLine("documents with a built-in finding: " + findingChunks.ToString(CultureInfo.InvariantCulture));
        Console.WriteLine("built-in findings: " + findingTotal.ToString(CultureInfo.InvariantCulture));
        Console.WriteLine();
        Console.WriteLine("label | spans | overlapped | missed");
        foreach (var pair in byLabel.OrderByDescending(p => p.Value.Spans).ThenBy(p => p.Key, StringComparer.Ordinal))
        {
            var missed = pair.Value.Spans - pair.Value.Overlapped;
            Console.WriteLine(pair.Key + " | " + pair.Value.Spans.ToString(CultureInfo.InvariantCulture) + " | " + pair.Value.Overlapped.ToString(CultureInfo.InvariantCulture) + " | " + missed.ToString(CultureInfo.InvariantCulture));
        }

        Console.WriteLine();
        Console.WriteLine("Built-in type | findings | on the matching label | on some other label | on no label");
        Console.WriteLine("Matching labels: email, phone to phone_number, ssn, card to credit_card_number, iban, api_key. Other built-in types have no label in this file.");
        foreach (var pair in byFinding.OrderBy(p => p.Key, StringComparer.Ordinal))
        {
            Console.WriteLine(
                pair.Key + " | " + pair.Value.Findings.ToString(CultureInfo.InvariantCulture)
                + " | " + pair.Value.OnExpectedLabel.ToString(CultureInfo.InvariantCulture)
                + " | " + pair.Value.OnOtherLabel.ToString(CultureInfo.InvariantCulture)
                + " | " + pair.Value.OnNoLabel.ToString(CultureInfo.InvariantCulture));
        }

        await MaskPassAsync(rows);
    }

    private static async Task MaskPassAsync(List<GretelRow> rows)
    {
        var pipeline = RechunkPipeline.CreateBuilder().Configure(o =>
        {
            BuiltInTypes.Apply(o, PiiPolicy.Mask);
        }).Build();
        var block = RechunkPipeline.CreateBuilder().Configure(o =>
        {
            BuiltInTypes.Apply(o, PiiPolicy.Block);
        }).Build();

        var stillThere = 0;
        var stillThereMissed = 0;
        var stillThereCaught = 0;
        var maskedDocs = 0;
        var blockedDocs = 0;
        var storedWithLabel = 0;
        for (var start = 0; start < rows.Count; start += 200)
        {
            var count = Math.Min(200, rows.Count - start);
            var batch = new List<ChunkInput>(count);
            for (var i = 0; i < count; i++)
            {
                batch.Add(new ChunkInput(start + i, rows[start + i].Text));
            }

            var masked = await pipeline.ScanAsync(batch);
            var blocked = await block.ScanAsync(batch);
            for (var i = 0; i < count; i++)
            {
                var row = rows[start + i];
                var maskedText = masked[i].Text;
                if (!string.Equals(maskedText, row.Text, StringComparison.Ordinal))
                {
                    maskedDocs++;
                }

                if (blocked[i].PiiFindings is { Count: > 0 })
                {
                    blockedDocs++;
                }
                else if (row.Spans.Count > 0)
                {
                    storedWithLabel++;
                }

                foreach (var span in row.Spans)
                {
                    if (span.Start < 0 || span.End > row.Text.Length || span.Start > span.End)
                    {
                        continue;
                    }

                    var value = row.Text[span.Start..span.End];
                    if (value.Length == 0 || !maskedText.Contains(value, StringComparison.Ordinal))
                    {
                        continue;
                    }

                    stillThere++;
                    var overlapped = masked[i].PiiFindings?.Count > 0 && row.Overlapped[span];
                    if (overlapped)
                    {
                        stillThereCaught++;
                    }
                    else
                    {
                        stillThereMissed++;
                    }
                }
            }
        }

        Console.WriteLine();
        Console.WriteLine("before mask: labeled span values sit in the original text");
        Console.WriteLine("after mask: documents whose text changed: " + maskedDocs.ToString(CultureInfo.InvariantCulture));
        Console.WriteLine("after mask: labeled span values still in the text: " + stillThere.ToString(CultureInfo.InvariantCulture));
        Console.WriteLine("  of those, the span overlapped a finding: " + stillThereCaught.ToString(CultureInfo.InvariantCulture));
        Console.WriteLine("  of those, the span did not: " + stillThereMissed.ToString(CultureInfo.InvariantCulture));
        Console.WriteLine("after block: documents blocked: " + blockedDocs.ToString(CultureInfo.InvariantCulture));
        Console.WriteLine("after block: documents that would still be stored and that carry a labeled span: " + storedWithLabel.ToString(CultureInfo.InvariantCulture));
    }

    private static async Task<List<GretelRow>> ReadGretelAsync(string path)
    {
        await using var stream = File.OpenRead(path);
        var loaded = await ParquetSerializer.DeserializeAsync<GretelFileRow>(stream);
        var detector = new BuiltInPiiDetector();
        var rows = new List<GretelRow>(loaded.Data.Count);
        foreach (var fileRow in loaded.Data)
        {
            var text = fileRow.generated_text ?? string.Empty;
            var parsed = ParseSpans(fileRow.pii_spans);
            var found = detector.Scan(text);
            var overlapped = new Dictionary<LabeledSpan, bool>();
            foreach (var span in parsed)
            {
                var hit = false;
                foreach (var finding in found)
                {
                    if (finding.Start < span.End && span.Start < finding.End)
                    {
                        hit = true;
                        break;
                    }
                }

                overlapped[span] = hit;
            }

            rows.Add(new GretelRow(text, parsed, overlapped));
        }

        return rows;
    }

    private static List<LabeledSpan> ParseSpans(string? json)
    {
        if (string.IsNullOrWhiteSpace(json))
        {
            return new List<LabeledSpan>();
        }

        var raw = JsonSerializer.Deserialize<List<SpanDto>>(json) ?? new List<SpanDto>();
        var spans = new List<LabeledSpan>(raw.Count);
        foreach (var item in raw)
        {
            spans.Add(new LabeledSpan(item.start, item.end, item.label ?? string.Empty));
        }

        return spans;
    }

    private sealed class LabelScore
    {
        public int Spans;
        public int Overlapped;
    }

    private sealed class FindingScore
    {
        public int Findings;
        public int OnExpectedLabel;
        public int OnOtherLabel;
        public int OnNoLabel;
    }

    private sealed class GretelFileRow
    {
        public string? generated_text { get; set; }

        public string? pii_spans { get; set; }
    }

    private sealed record SpanDto(int start, int end, string? label);

    private sealed record LabeledSpan(int Start, int End, string Label);

    private sealed record GretelRow(string Text, List<LabeledSpan> Spans, Dictionary<LabeledSpan, bool> Overlapped);
}
