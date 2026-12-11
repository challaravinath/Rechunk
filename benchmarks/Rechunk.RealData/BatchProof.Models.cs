namespace Rechunk.RealData;

public sealed class ProofRequest
{
    public bool Help { get; init; }

    public string OutputDirectory { get; init; } = "";

    public string? Folder { get; init; }

    public int Sample { get; init; }

    public int Limit { get; init; }

    public uint Seed { get; init; }

    public int[] Sizes { get; init; } = [];

    public int[] Seeds { get; init; } = [];

    public bool Smoke { get; init; }
}

public sealed class ProofReport
{
    public bool Ok { get; set; }

    public EnvironmentReport Environment { get; set; } = new();

    public DatasetReport Dataset { get; set; } = new();

    public string Limits { get; set; } = "";

    public int[] BatchSizes { get; set; } = [];

    public int[] RaceSeeds { get; set; } = [];

    public List<StoreReport> Stores { get; set; } = new();
}

public sealed class EnvironmentReport
{
    public string Os { get; set; } = "";

    public string Framework { get; set; } = "";

    public int ProcessorCount { get; set; }

    public string SqliteClient { get; set; } = "";

    public string SqliteEngine { get; set; } = "";

    public string RedisClient { get; set; } = "";

    public string SqlClient { get; set; } = "";

    public string Cpu { get; set; } = "";

    public string Memory { get; set; } = "";

    public string Runner { get; set; } = "";
}

public sealed class DatasetReport
{
    public string Source { get; set; } = "";

    public string? Url { get; set; }

    public string? Pin { get; set; }

    public string? PinDate { get; set; }

    public string? License { get; set; }

    public string? LicenseName { get; set; }

    public string? LicenseUrl { get; set; }

    public string Attribution { get; set; } = "";

    public string Note { get; set; } = "";

    public int Files { get; set; }

    public int Chunks { get; set; }

    public int SampleFiles { get; set; }

    public int ChunkLimit { get; set; }

    public uint Seed { get; set; }
}

public sealed class StoreReport
{
    public string Name { get; set; } = "";

    public bool Ran { get; set; }

    public string? Reason { get; set; }

    public string? ClientVersion { get; set; }

    public string? ServerVersion { get; set; }

    public string? Error { get; set; }

    public List<SizeReport> Sizes { get; set; } = new();

    public RaceReport? Race { get; set; }
}

public sealed class SizeReport
{
    public int BatchSize { get; set; }

    public ModeReport Single { get; set; } = new();

    public ModeReport Batch { get; set; } = new();

    public List<CheckReport> Checks { get; set; } = new();
}

public sealed class ModeReport
{
    public int Chunks { get; set; }

    public int Batches { get; set; }

    public int Claimed { get; set; }

    public int Committed { get; set; }

    public int Skipped { get; set; }

    public int ClaimAlready { get; set; }

    public int ClaimInFlight { get; set; }

    public int CommitAlready { get; set; }

    public int NearDuplicate { get; set; }

    public int NotHeld { get; set; }

    public int RoundTrips { get; set; }

    public int ClaimRoundTrips { get; set; }

    public int CommitRoundTrips { get; set; }

    public int? ClaimTransactions { get; set; }

    public int? CommitTransactions { get; set; }

    public double MedianChunkMs { get; set; }

    public double P95ChunkMs { get; set; }

    public double MedianBatchMs { get; set; }

    public double P95BatchMs { get; set; }
}

public sealed class CheckReport
{
    public string Name { get; set; } = "";

    public bool Pass { get; set; }

    public string Detail { get; set; } = "";
}

public sealed class RaceReport
{
    public int[] Seeds { get; set; } = [];

    public List<CheckReport> Checks { get; set; } = new();
}
