using System.Text.Json;
using Rechunk.RealData;

namespace Rechunk.Core.Tests.Store;

public class BatchProofReportTests
{
    [Fact]
    public async Task The_pinned_docs_report_names_the_source_pin_license_attribution_runner_and_limits()
    {
        const string pin = "82937f4b2a89a5a160719ada30fe4cdab947907a";
        const string licenseUrl = "https://github.com/dotnet/docs/blob/" + pin + "/LICENSE";
        const string corpus = "raw corpus sentence about cedar notebooks and paid leave";
        const string limits = "These times are from one process on the machine that ran the proof. Chunk text is not written out.";

        Assert.Equal(pin, Pins.DocsOldCommit);
        Assert.Equal("CC-BY-4.0", Pins.DocsLicense);
        Assert.Equal(licenseUrl, Pins.DocsLicenseUrl);

        var dataset = BatchProof.PinnedDocsDataset(files: 4, sampleFiles: 4, chunkLimit: 12, seed: Pins.DocsSampleSeed);
        dataset.Chunks = 12;
        Assert.Equal("dotnet/docs", dataset.Source);
        Assert.Equal(pin, dataset.Pin);
        Assert.Equal("CC-BY-4.0", dataset.License);
        Assert.Equal("Creative Commons Attribution 4.0 International", dataset.LicenseName);
        Assert.Contains("CC-BY-4.0", dataset.Attribution);
        Assert.Contains(licenseUrl, dataset.Attribution);
        Assert.Contains(pin, dataset.Attribution);
        Assert.DoesNotContain(corpus, dataset.Attribution);
        Assert.DoesNotContain(corpus, dataset.Note);

        var report = new ProofReport
        {
            Ok = true,
            Environment = new EnvironmentReport
            {
                Os = "Ubuntu 24.04",
                Cpu = "Test CPU",
                Memory = "16.0 GiB",
                Framework = ".NET 10.0.0",
                ProcessorCount = 4,
                Runner = "GitHub Actions, Linux, X64, run 42",
                SqliteClient = "Microsoft.Data.Sqlite 8.0.0",
                SqliteEngine = "3.45.0",
                RedisClient = "StackExchange.Redis 2.8.0",
                SqlClient = "Microsoft.Data.SqlClient 5.2.0",
            },
            Dataset = dataset,
            Limits = limits,
            BatchSizes = [1],
            RaceSeeds = [1],
            Stores =
            [
                new StoreReport
                {
                    Name = "SQLite",
                    Ran = true,
                    ServerVersion = "3.45.0",
                    Sizes =
                    [
                        new SizeReport
                        {
                            BatchSize = 1,
                            Single = new ModeReport
                            {
                                Chunks = 12,
                                RoundTrips = 40,
                                MedianChunkMs = 1.25,
                                P95ChunkMs = 2.5,
                                MedianBatchMs = 1.25,
                                P95BatchMs = 2.5,
                            },
                            Batch = new ModeReport
                            {
                                Chunks = 12,
                                RoundTrips = 8,
                                MedianChunkMs = 0.5,
                                P95ChunkMs = 1.0,
                                MedianBatchMs = 4.0,
                                P95BatchMs = 6.0,
                            },
                            Checks = [new CheckReport { Name = "same rows", Pass = true, Detail = "12 fingerprints" }],
                        },
                    ],
                    Race = new RaceReport
                    {
                        Seeds = [1],
                        Checks = [new CheckReport { Name = "WritePathInvariant", Pass = true, Detail = "one row per hash" }],
                    },
                },
            ],
        };

        var output = Path.Combine(Path.GetTempPath(), "rechunk-proof-report-" + Guid.NewGuid().ToString("N"));
        await BatchProof.WriteReportAsync(report, output);
        var markdown = await File.ReadAllTextAsync(Path.Combine(output, "batch-proof.md"));
        var json = await File.ReadAllTextAsync(Path.Combine(output, "batch-proof.json"));

        Assert.Contains(dataset.Attribution + Environment.NewLine, markdown);
        Assert.Contains("| source | dotnet/docs |", markdown);
        Assert.Contains("| pin | " + pin + " |", markdown);
        Assert.Contains("| license | CC-BY-4.0 |", markdown);
        Assert.Contains("| license url | " + licenseUrl + " |", markdown);
        Assert.Contains("| CPU | Test CPU |", markdown);
        Assert.Contains("| memory | 16.0 GiB |", markdown);
        Assert.Contains("| runner | GitHub Actions, Linux, X64, run 42 |", markdown);
        Assert.Contains("| processors | 4 |", markdown);
        Assert.Contains("## Limits", markdown);
        Assert.Contains(limits, markdown);
        Assert.Contains("| round trips | 40 | 8 |", markdown);
        Assert.Contains("| median ms per chunk | 1.2500 | 0.5000 |", markdown);
        Assert.Contains("| p95 ms per chunk | 2.5000 | 1.0000 |", markdown);
        Assert.Contains("| median ms per batch | 1.2500 | 4.0000 |", markdown);
        Assert.Contains("| p95 ms per batch | 2.5000 | 6.0000 |", markdown);
        Assert.Contains("pass same rows (12 fingerprints)", markdown);
        Assert.Contains("pass WritePathInvariant (one row per hash)", markdown);
        Assert.Contains("result: pass", markdown);
        Assert.DoesNotContain(corpus, markdown);
        Assert.DoesNotContain(corpus, json);

        using var doc = JsonDocument.Parse(json);
        var root = doc.RootElement;
        var data = root.GetProperty("dataset");
        Assert.Equal("dotnet/docs", data.GetProperty("source").GetString());
        Assert.Equal(pin, data.GetProperty("pin").GetString());
        Assert.Equal("CC-BY-4.0", data.GetProperty("license").GetString());
        Assert.Equal(licenseUrl, data.GetProperty("licenseUrl").GetString());
        Assert.Equal(dataset.Attribution, data.GetProperty("attribution").GetString());
        Assert.Equal(limits, root.GetProperty("limits").GetString());
        var env = root.GetProperty("environment");
        Assert.Equal("Ubuntu 24.04", env.GetProperty("os").GetString());
        Assert.Equal("Test CPU", env.GetProperty("cpu").GetString());
        Assert.Equal("16.0 GiB", env.GetProperty("memory").GetString());
        Assert.Equal(4, env.GetProperty("processorCount").GetInt32());
        Assert.Equal("GitHub Actions, Linux, X64, run 42", env.GetProperty("runner").GetString());
        Assert.Equal(40, root.GetProperty("stores")[0].GetProperty("sizes")[0].GetProperty("single").GetProperty("roundTrips").GetInt32());
        Assert.Equal(8, root.GetProperty("stores")[0].GetProperty("sizes")[0].GetProperty("batch").GetProperty("roundTrips").GetInt32());
    }
}
