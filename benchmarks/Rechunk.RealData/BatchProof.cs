using System.Globalization;
using System.Text.Json;

namespace Rechunk.RealData;

/// <summary>
/// Times the batch write path against the same calls made one at a time, on a pinned public corpus,
/// then checks the rows the two runs left behind. Chunk text stays in memory and is not written out.
/// </summary>
public static partial class BatchProof
{
    public const string Scope = "docs";

    public const int DefaultSampleFiles = 40;

    public const int DefaultChunkLimit = 800;

    private static readonly TimeSpan Lease = TimeSpan.FromMinutes(10);

    private static readonly int[] DefaultSizes = [1, 32, 256];

    private static readonly int[] DefaultSeeds = [1, 2, 3];

    private static readonly JsonSerializerOptions JsonOptions = new()
    {
        WriteIndented = true,
        PropertyNamingPolicy = JsonNamingPolicy.CamelCase,
    };

    public static async Task<int> RunAsync(string[] args)
    {
        ProofRequest request;
        try
        {
            if (!TryParse(args, out request, out var error))
            {
                Console.Error.WriteLine(error);
                Usage();
                return 1;
            }
        }
        catch (Exception ex)
        {
            Console.Error.WriteLine(FirstLine(ex.Message));
            Usage();
            return 1;
        }

        if (request.Help)
        {
            Usage();
            return 0;
        }

        try
        {
            var report = await ExecuteAsync(request);
            await WriteReportAsync(report, request.OutputDirectory);
            Console.WriteLine("wrote " + Path.Combine(request.OutputDirectory, "batch-proof.json"));
            Console.WriteLine("wrote " + Path.Combine(request.OutputDirectory, "batch-proof.md"));
            return report.Ok ? 0 : 1;
        }
        catch (Exception ex)
        {
            Console.Error.WriteLine(ex.GetType().Name + ": " + FirstLine(ex.Message));
            return 1;
        }
    }

    public static async Task<ProofReport> ExecuteAsync(ProofRequest request)
    {
        var loaded = await LoadAsync(request);
        var options = MakeOptions();
        var pieces = Fingerprint(options, loaded.Chunks);
        if (pieces.Count == 0)
        {
            throw new InvalidOperationException("The corpus has no chunks.");
        }

        var report = new ProofReport
        {
            Environment = DescribeMachine(),
            Dataset = loaded.Dataset,
            Limits = LimitsText(),
            BatchSizes = request.Sizes,
            RaceSeeds = request.Seeds,
            Stores = new List<StoreReport>(),
        };
        report.Dataset.Chunks = pieces.Count;

        Console.WriteLine(
            "batch proof: chunks " + pieces.Count.ToString(CultureInfo.InvariantCulture)
            + " sizes " + string.Join(",", request.Sizes)
            + " seeds " + string.Join(",", request.Seeds));

        var ok = true;
        foreach (var kind in Stores(request))
        {
            var store = new StoreReport { Name = kind.Name, Ran = kind.Configured, Reason = kind.Reason };
            report.Stores.Add(store);
            if (!kind.Configured)
            {
                Console.WriteLine(kind.Name + ": not run (" + kind.Reason + ")");
                continue;
            }

            try
            {
                store.ClientVersion = kind.ClientVersion;
                store.ServerVersion = await kind.ServerVersion();
                store.Sizes = new List<SizeReport>();
                foreach (var size in request.Sizes)
                {
                    await using var single = await kind.Open();
                    await using var batch = await kind.Open();
                    var measured = await MeasurePairAsync(single, batch, pieces, size, options);
                    store.Sizes.Add(measured);
                    if (measured.Checks.Exists(check => !check.Pass))
                    {
                        ok = false;
                    }

                    Console.WriteLine(kind.Name + " size " + size.ToString(CultureInfo.InvariantCulture)
                        + " single trips " + measured.Single.RoundTrips.ToString(CultureInfo.InvariantCulture)
                        + " batch trips " + measured.Batch.RoundTrips.ToString(CultureInfo.InvariantCulture)
                        + " committed " + measured.Single.Committed.ToString(CultureInfo.InvariantCulture)
                        + "/" + measured.Batch.Committed.ToString(CultureInfo.InvariantCulture));
                }

                await using var race = await kind.Open();
                store.Race = await RaceAsync(race, pieces, request.Seeds, options);
                if (store.Race.Checks.Exists(check => !check.Pass))
                {
                    ok = false;
                }
            }
            catch (Exception ex)
            {
                ok = false;
                store.Error = ex.GetType().Name + ": " + FirstLine(ex.Message);
                Console.Error.WriteLine(kind.Name + ": " + store.Error);
            }
        }

        report.Ok = ok;
        return report;
    }

    public static async Task WriteReportAsync(ProofReport report, string outputDirectory)
    {
        Directory.CreateDirectory(outputDirectory);
        var jsonPath = Path.Combine(outputDirectory, "batch-proof.json");
        var markdownPath = Path.Combine(outputDirectory, "batch-proof.md");
        await File.WriteAllTextAsync(jsonPath, JsonSerializer.Serialize(report, JsonOptions) + Environment.NewLine);
        await File.WriteAllTextAsync(markdownPath, RenderMarkdown(report));
    }

    private static async Task<SizeReport> MeasurePairAsync(
        Session singleSession, Session batchSession, List<Piece> pieces, int size, RechunkOptions options)
    {
        await WarmAsync(singleSession.Store);
        await WarmAsync(batchSession.Store);
        var single = await IngestAsync(singleSession, pieces, size, asBatch: false);
        var batch = await IngestAsync(batchSession, pieces, size, asBatch: true);
        var checks = new List<CheckReport>
        {
            await IdenticalAsync(singleSession.Store, batchSession.Store, pieces),
            await NoCommitWithoutClaimAsync(singleSession.Store, pieces, single.Tally, "single call"),
            await NoCommitWithoutClaimAsync(batchSession.Store, pieces, batch.Tally, "batch"),
            await SweepAsync(singleSession, options, "single call"),
            await SweepAsync(batchSession, options, "batch"),
        };

        return new SizeReport
        {
            BatchSize = size,
            Single = single.Mode,
            Batch = batch.Mode,
            Checks = checks,
        };
    }

    private static string FirstLine(string? message)
    {
        if (string.IsNullOrEmpty(message))
        {
            return "";
        }

        var line = message.Split('\n')[0].Trim();
        if (line.Length > 240)
        {
            line = line[..240];
        }

        if (line.Contains("Password=", StringComparison.OrdinalIgnoreCase))
        {
            return "connection failed";
        }

        return line;
    }
}
