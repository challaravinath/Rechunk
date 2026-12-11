using System.Diagnostics;
using System.Globalization;

namespace Rechunk.RealData;

public static partial class BatchProof
{
    private static async Task WarmAsync(IFingerprintStore store)
    {
        await store.ListExpiredClaimsAsync(Scope, new DateTimeOffset(2026, 6, 1, 0, 0, 0, TimeSpan.Zero), 1);
    }

    private static async Task<IngestOutcome> IngestAsync(Session session, List<Piece> pieces, int size, bool asBatch)
    {
        var mode = new ModeReport { Chunks = pieces.Count };
        var tally = new Tally();
        var chunkTimes = new List<double>(pieces.Count);
        var batchTimes = new List<double>();
        var holder = asBatch ? "batch" : "single";

        for (var start = 0; start < pieces.Count; start += size)
        {
            var count = Math.Min(size, pieces.Count - start);
            var slice = pieces.GetRange(start, count);
            var stamp = Stopwatch.GetTimestamp();
            var claimTrips = 0;
            var commitTrips = 0;
            int? claimTx = null;
            int? commitTx = null;
            if (asBatch)
            {
                List<PendingCommit> pending;
                using (var meter = session.Meter())
                {
                    pending = await LookupAndClaimBatchAsync(session, meter, slice, holder, tally);
                    claimTrips = meter.Trips;
                    if (session.Kind == MeterKind.Sqlite)
                    {
                        claimTx = meter.Transactions;
                    }
                }

                using (var meter = session.Meter())
                {
                    await CommitGroupAsync(session, meter, pending, tally);
                    commitTrips = meter.Trips;
                    if (session.Kind == MeterKind.Sqlite)
                    {
                        commitTx = meter.Transactions;
                    }
                }
            }
            else
            {
                foreach (var piece in slice)
                {
                    PendingCommit? pending;
                    using (var meter = session.Meter())
                    {
                        pending = await LookupAndClaimOneAsync(session, meter, piece, holder, tally);
                        claimTrips += meter.Trips;
                        if (session.Kind == MeterKind.Sqlite)
                        {
                            claimTx = (claimTx ?? 0) + meter.Transactions;
                        }
                    }

                    using (var meter = session.Meter())
                    {
                        if (pending is { } item)
                        {
                            await CommitOneAsync(session, meter, item, tally);
                        }

                        commitTrips += meter.Trips;
                        if (session.Kind == MeterKind.Sqlite)
                        {
                            commitTx = (commitTx ?? 0) + meter.Transactions;
                        }
                    }
                }
            }

            var elapsed = Stopwatch.GetElapsedTime(stamp).TotalMilliseconds;
            batchTimes.Add(elapsed);
            var perChunk = elapsed / count;
            for (var i = 0; i < count; i++)
            {
                chunkTimes.Add(perChunk);
            }

            mode.ClaimRoundTrips += claimTrips;
            mode.CommitRoundTrips += commitTrips;
            if (claimTx is not null)
            {
                mode.ClaimTransactions = (mode.ClaimTransactions ?? 0) + claimTx.Value;
                mode.CommitTransactions = (mode.CommitTransactions ?? 0) + commitTx!.Value;
            }
        }

        mode.RoundTrips = mode.ClaimRoundTrips + mode.CommitRoundTrips;
        mode.Batches = batchTimes.Count;
        mode.Claimed = tally.Won;
        mode.Committed = tally.Fresh;
        mode.Skipped = pieces.Count - tally.Fresh;
        mode.ClaimAlready = tally.ClaimAlready;
        mode.ClaimInFlight = tally.ClaimInFlight;
        mode.CommitAlready = tally.CommitAlready;
        mode.NearDuplicate = tally.Near;
        mode.NotHeld = tally.NotHeld;
        mode.MedianChunkMs = Round(Median(chunkTimes));
        mode.P95ChunkMs = Round(Percentile(chunkTimes, 0.95));
        mode.MedianBatchMs = Round(Median(batchTimes));
        mode.P95BatchMs = Round(Percentile(batchTimes, 0.95));
        return new IngestOutcome(mode, tally);
    }

    private static async Task<PendingCommit?> LookupAndClaimOneAsync(Session session, TripMeter meter, Piece piece, string holder, Tally tally)
    {
        if (piece.Fingerprint.HasSimHash)
        {
            await session.Store.SimHash.FindAsync(piece.Fingerprint, Scope);
        }

        if (piece.Fingerprint.HasMinHash)
        {
            await session.Store.MinHash.FindAsync(piece.Fingerprint, Scope);
        }

        if (session.Kind == MeterKind.Memory)
        {
            meter.Calls++;
        }

        var claim = await session.Store.ClaimAsync(piece.Request(holder));
        return NoteClaim(tally, piece, claim, holder);
    }

    private static async Task<List<PendingCommit>> LookupAndClaimBatchAsync(Session session, TripMeter meter, List<Piece> slice, string holder, Tally tally)
    {
        var prints = new ChunkFingerprint[slice.Count];
        var requests = new ClaimRequest[slice.Count];
        for (var i = 0; i < slice.Count; i++)
        {
            prints[i] = slice[i].Fingerprint;
            requests[i] = slice[i].Request(holder);
        }

        await session.Store.LookupBandsBatchAsync(Scope, prints);
        if (session.Kind == MeterKind.Memory)
        {
            meter.Calls += requests.Length;
        }

        var claims = await session.Store.ClaimBatchAsync(requests);
        var pending = new List<PendingCommit>();
        for (var i = 0; i < slice.Count; i++)
        {
            if (NoteClaim(tally, slice[i], claims[i], holder) is { } item)
            {
                pending.Add(item);
            }
        }

        return pending;
    }

    private static async Task CommitOneAsync(Session session, TripMeter meter, PendingCommit pending, Tally tally)
    {
        if (session.Kind == MeterKind.Memory)
        {
            meter.Calls++;
        }

        var result = await session.Store.CommitAsync(pending.Commit);
        NoteCommit(tally, pending.Id, result);
    }

    private static async Task CommitGroupAsync(Session session, TripMeter meter, List<PendingCommit> pending, Tally tally)
    {
        if (pending.Count == 0)
        {
            return;
        }

        if (session.Kind == MeterKind.Memory)
        {
            meter.Calls += pending.Count;
        }

        var commits = pending.Select(item => item.Commit).ToList();
        try
        {
            var results = await session.Store.CommitBatchAsync(commits);
            for (var i = 0; i < pending.Count; i++)
            {
                NoteCommit(tally, pending[i].Id, results[i]);
            }
        }
        catch (BatchFailedException<CommitResult> ex)
        {
            throw new InvalidOperationException(
                "commit batch stopped after " + ex.Completed.Count.ToString(CultureInfo.InvariantCulture)
                + " (" + (ex.InnerException?.GetType().Name ?? ex.GetType().Name) + ")");
        }
    }

    private static PendingCommit? NoteClaim(Tally tally, Piece piece, ClaimResult claim, string holder)
    {
        if (claim.Status == ClaimStatus.InFlight)
        {
            tally.ClaimInFlight++;
            return null;
        }

        if (!claim.Won)
        {
            tally.ClaimAlready++;
            return null;
        }

        tally.Won++;
        tally.WonIds.Add(piece.Id.Value);
        return new PendingCommit(piece.Id, new CommitRequest(Scope, piece.Id, piece.Hash, holder, null, piece.Fingerprint)
        {
            LeaseToken = claim.LeaseToken,
            CheckNearDuplicates = true,
        });
    }

    private static void NoteCommit(Tally tally, ChunkId id, CommitResult result)
    {
        switch (result.Status)
        {
            case CommitStatus.Committed:
                tally.Fresh++;
                tally.FreshIds.Add(id.Value);
                break;
            case CommitStatus.AlreadyCommitted:
                tally.CommitAlready++;
                break;
            case CommitStatus.NearDuplicate:
                tally.Near++;
                break;
            default:
                tally.NotHeld++;
                break;
        }
    }

    private static double Round(double value) => Math.Round(value, 4, MidpointRounding.AwayFromZero);

    private static double Median(List<double> values)
    {
        if (values.Count == 0)
        {
            return 0;
        }

        var ordered = values.ToArray();
        Array.Sort(ordered);
        var mid = ordered.Length / 2;
        return ordered.Length % 2 == 1 ? ordered[mid] : (ordered[mid - 1] + ordered[mid]) / 2.0;
    }

    private static double Percentile(List<double> values, double p)
    {
        if (values.Count == 0)
        {
            return 0;
        }

        var ordered = values.ToArray();
        Array.Sort(ordered);
        var rank = (int)Math.Ceiling(p * ordered.Length);
        var index = Math.Clamp(rank - 1, 0, ordered.Length - 1);
        return ordered[index];
    }
}
