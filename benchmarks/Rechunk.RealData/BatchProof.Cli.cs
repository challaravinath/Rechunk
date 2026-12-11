using System.Globalization;

namespace Rechunk.RealData;

public static partial class BatchProof
{
    private static bool TryParse(string[] args, out ProofRequest request, out string error)
    {
        request = new ProofRequest();
        error = "";
        int? sample = null;
        int? limit = null;
        uint? seed = null;
        List<int>? sizes = null;
        List<int>? seeds = null;
        string? folder = null;
        string? output = null;
        var smoke = false;
        var help = false;
        var start = args.Length > 0 && args[0] == "--batch-proof" ? 1 : 0;
        for (var i = start; i < args.Length; i++)
        {
            switch (args[i])
            {
                case "--help":
                case "-h":
                    help = true;
                    break;
                case "--smoke":
                    smoke = true;
                    break;
                case "--out":
                    output = Need(args, ref i, "--out");
                    break;
                case "--folder":
                    folder = Need(args, ref i, "--folder");
                    break;
                case "--sample":
                    sample = int.Parse(Need(args, ref i, "--sample"), CultureInfo.InvariantCulture);
                    break;
                case "--limit":
                    limit = int.Parse(Need(args, ref i, "--limit"), CultureInfo.InvariantCulture);
                    break;
                case "--seed":
                    seed = uint.Parse(Need(args, ref i, "--seed"), CultureInfo.InvariantCulture);
                    break;
                case "--sizes":
                    sizes = ParseInts(Need(args, ref i, "--sizes"), "--sizes");
                    break;
                case "--seeds":
                    seeds = ParseInts(Need(args, ref i, "--seeds"), "--seeds");
                    break;
                default:
                    error = "Unknown argument: " + args[i];
                    return false;
            }
        }

        if (help)
        {
            request = new ProofRequest { Help = true };
            return true;
        }

        if (smoke)
        {
            sample ??= 8;
            limit ??= 24;
            sizes ??= [1, 8];
            seeds ??= [1];
        }

        sample ??= DefaultSampleFiles;
        limit ??= DefaultChunkLimit;
        sizes ??= DefaultSizes.ToList();
        seeds ??= DefaultSeeds.ToList();
        if (sample < 0 || limit < 0 || sizes.Count == 0 || sizes.Exists(size => size < 1) || seeds.Count == 0 || seeds.Exists(value => value < 1))
        {
            error = "Sample, limit, sizes and seeds have to be at least 1. Limit 0 keeps every chunk of the sample.";
            return false;
        }

        request = new ProofRequest
        {
            OutputDirectory = string.IsNullOrWhiteSpace(output) ? DefaultOutputDirectory() : output,
            Folder = folder,
            Sample = sample.Value,
            Limit = limit.Value,
            Seed = seed ?? Pins.DocsSampleSeed,
            Sizes = sizes.ToArray(),
            Seeds = seeds.ToArray(),
            Smoke = smoke,
        };
        return true;
    }

    private static string Need(string[] args, ref int index, string name)
    {
        if (index + 1 >= args.Length)
        {
            throw new InvalidOperationException(name + " needs a value.");
        }

        index++;
        return args[index];
    }

    private static List<int> ParseInts(string text, string name)
    {
        var values = new List<int>();
        foreach (var part in text.Split(',', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries))
        {
            if (!int.TryParse(part, NumberStyles.None, CultureInfo.InvariantCulture, out var value))
            {
                throw new InvalidOperationException(name + " has a value that is not an integer.");
            }

            values.Add(value);
        }

        if (values.Count == 0)
        {
            throw new InvalidOperationException(name + " needs a value.");
        }

        return values;
    }

    public static string DefaultOutputDirectory() => Path.Combine(Pins.CacheRoot, "batch-proof");

    private static void Usage()
    {
        Console.WriteLine("Usage: Rechunk.RealData --batch-proof [--out DIR] [--smoke]");
        Console.WriteLine("       [--sample N] [--limit N] [--seed N] [--sizes 1,32,256] [--seeds 1,2,3] [--folder DIR]");
        Console.WriteLine("Writes batch-proof.json and batch-proof.md under --out.");
        Console.WriteLine("The default folder is the temp rechunk-realdata/batch-proof directory.");
        Console.WriteLine("--smoke runs a short slice on InMemory and SQLite only.");
        Console.WriteLine("Redis runs when RECHUNK_REDIS is set. SQL Server runs when RECHUNK_SQLSERVER is set.");
        Console.WriteLine("Limit 0 keeps every chunk of the file sample. The default sample is 40 files and 800 chunks.");
    }
}
