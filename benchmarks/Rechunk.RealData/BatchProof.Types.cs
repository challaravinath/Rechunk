namespace Rechunk.RealData;

public static partial class BatchProof
{
    private readonly record struct Loaded(List<CorpusChunk> Chunks, DatasetReport Dataset);

    private readonly record struct IngestOutcome(ModeReport Mode, Tally Tally);

    private readonly record struct PendingCommit(ChunkId Id, CommitRequest Commit);

    private readonly record struct RaceRow(ChunkId Id, ChunkFingerprint Fingerprint, bool NearCluster);

    private sealed class Piece(string text, ChunkFingerprint fingerprint, ChunkId id, byte[] hash, string hashHex)
    {
        public string Text { get; } = text;

        public ChunkFingerprint Fingerprint { get; } = fingerprint;

        public ChunkId Id { get; } = id;

        public byte[] Hash { get; } = hash;

        public string HashHex { get; } = hashHex;

        public ClaimRequest Request(string holder) => new(Scope, Id, Hash, holder, Lease);
    }
}

internal sealed class Tally
{
    public int Won;

    public int Fresh;

    public int ClaimAlready;

    public int ClaimInFlight;

    public int CommitAlready;

    public int Near;

    public int NotHeld;

    public HashSet<string> WonIds { get; } = new(StringComparer.Ordinal);

    public HashSet<string> FreshIds { get; } = new(StringComparer.Ordinal);
}
