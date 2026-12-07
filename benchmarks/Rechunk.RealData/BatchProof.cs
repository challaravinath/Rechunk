using System.Diagnostics;
using System.Globalization;
using System.Reflection;
using System.Text;
using System.Text.Json;
using Microsoft.Data.SqlClient;
using Microsoft.Data.Sqlite;
using Rechunk.Storage.Redis;
using Rechunk.Storage.SqlServer;
using Rechunk.Storage.Sqlite;
using StackExchange.Redis;

namespace Rechunk.RealData;

/// <summary>
/// Times the batch write path against the same calls made one at a time, on a pinned public corpus,
/// then checks the rows the two runs left behind. Chunk text stays in memory and is not written out.
/// </summary>
public static class BatchProof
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
            Directory.CreateDirectory(request.OutputDirectory);
            var jsonPath = Path.Combine(request.OutputDirectory, "batch-proof.json");
            var markdownPath = Path.Combine(request.OutputDirectory, "batch-proof.md");
            await File.WriteAllTextAsync(jsonPath, JsonSerializer.Serialize(report, JsonOptions) + Environment.NewLine);
            await File.WriteAllTextAsync(markdownPath, RenderMarkdown(report));
            Console.WriteLine("wrote " + jsonPath);
            Console.WriteLine("wrote " + markdownPath);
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

    private static async Task<CheckReport> IdenticalAsync(IFingerprintStore single, IFingerprintStore batch, List<Piece> pieces)
    {
        var seen = new HashSet<string>(StringComparer.Ordinal);
        var compared = 0;
        var same = 0;
        var absent = 0;
        var mismatch = 0;
        foreach (var piece in pieces)
        {
            if (!seen.Add(piece.HashHex))
            {
                continue;
            }

            compared++;
            var left = await single.Exact.FindAsync(Scope, piece.Hash);
            var right = await batch.Exact.FindAsync(Scope, piece.Hash);
            if (left is null && right is null)
            {
                absent++;
            }
            else if (left == right)
            {
                same++;
            }
            else
            {
                mismatch++;
            }
        }

        return new CheckReport
        {
            Name = "identical committed rows",
            Pass = mismatch == 0,
            Detail = "compared " + compared.ToString(CultureInfo.InvariantCulture)
                + ", same " + same.ToString(CultureInfo.InvariantCulture)
                + ", both absent " + absent.ToString(CultureInfo.InvariantCulture)
                + ", mismatch " + mismatch.ToString(CultureInfo.InvariantCulture),
        };
    }

    private static async Task<CheckReport> NoCommitWithoutClaimAsync(
        IFingerprintStore store, List<Piece> pieces, Tally tally, string mode)
    {
        var missingCall = 0;
        foreach (var id in tally.FreshIds)
        {
            if (!tally.WonIds.Contains(id))
            {
                missingCall++;
            }
        }

        var seen = new HashSet<string>(StringComparer.Ordinal);
        var stored = 0;
        var missingRow = 0;
        foreach (var piece in pieces)
        {
            if (!seen.Add(piece.HashHex))
            {
                continue;
            }

            var owner = await store.Exact.FindAsync(Scope, piece.Hash);
            if (owner is null)
            {
                continue;
            }

            stored++;
            if (!tally.WonIds.Contains(owner.Value.Value))
            {
                missingRow++;
            }
        }

        return new CheckReport
        {
            Name = mode + ": no committed chunk without a claim",
            Pass = missingCall == 0 && missingRow == 0,
            Detail = "fresh commits " + tally.FreshIds.Count.ToString(CultureInfo.InvariantCulture)
                + ", missing a claim " + missingCall.ToString(CultureInfo.InvariantCulture)
                + ", stored rows " + stored.ToString(CultureInfo.InvariantCulture)
                + ", stored without a claim " + missingRow.ToString(CultureInfo.InvariantCulture),
        };
    }

    private static async Task<CheckReport> SweepAsync(Session session, RechunkOptions options, string mode)
    {
        session.Clock.Advance(TimeSpan.FromHours(2));
        var pipeline = new RechunkPipeline(
            options,
            new ChunkFingerprinter(options),
            session.Store.Exact,
            simHashIndex: session.Store.SimHash,
            minHashIndex: session.Store.MinHash,
            store: session.Store);
        var ingestor = new ChunkIngestor(
            pipeline,
            new CountingEmbedder(),
            new RecordingSink(),
            new InMemoryDeadLetterStore(),
            time: session.Clock);
        var sweep = await ingestor.SweepExpiredClaimsAsync(Scope);
        var left = (await session.Store.ListExpiredClaimsAsync(Scope, session.Clock.GetUtcNow(), 200)).Count;

        return new CheckReport
        {
            Name = mode + ": leftover claims the sweep can clear",
            Pass = sweep.Failed == 0 && left == 0,
            Detail = "removed " + sweep.ClaimsRemoved.ToString(CultureInfo.InvariantCulture)
                + ", sweep failed " + sweep.Failed.ToString(CultureInfo.InvariantCulture)
                + ", left " + left.ToString(CultureInfo.InvariantCulture),
        };
    }

    private static async Task<RaceReport> RaceAsync(Session session, List<Piece> pieces, int[] seeds, RechunkOptions options)
    {
        var report = new RaceReport { Seeds = seeds, Checks = new List<CheckReport>() };
        var (near, edited, unrelated) = await RaceTextsAsync(pieces, options);
        if (near is null || edited is null)
        {
            report.Checks.Add(new CheckReport
            {
                Name = "WritePathInvariant",
                Pass = false,
                Detail = "no near pair could be built from the corpus",
            });
            return report;
        }

        await WarmAsync(session.Store);
        Console.WriteLine(session.Name + " race seeds " + string.Join(", ", seeds));
        foreach (var seed in seeds)
        {
            Console.WriteLine("seed " + seed.ToString(CultureInfo.InvariantCulture));
            var label = "seed " + seed.ToString(CultureInfo.InvariantCulture);
            try
            {
                await RunRaceAsync(session.Store, options, near, edited, unrelated, seed, label);
                report.Checks.Add(await InvariantAsync(session, options, near, edited, unrelated, label));
                await RunBatchAsync(session.Store, options, "batch-retry", new[] { near, edited }.Concat(unrelated).ToList(), label);
                await RunSingleAsync(session.Store, options, "single-retry", new[] { near, edited }.Concat(unrelated).ToList(), label);
                report.Checks.Add(await InvariantAsync(session, options, near, edited, unrelated, label + " retry"));
            }
            catch (Exception ex)
            {
                report.Checks.Add(new CheckReport
                {
                    Name = "WritePathInvariant " + label,
                    Pass = false,
                    Detail = ex.GetType().Name + ": " + FirstLine(ex.Message),
                });
            }
        }

        return report;
    }

    private static async Task<(string? Near, string? Edited, string[] Unrelated)> RaceTextsAsync(
        List<Piece> pieces, RechunkOptions options)
    {
        var words = new List<string>();
        foreach (var piece in pieces)
        {
            foreach (var word in piece.Text.Split([' ', '\n', '\r', '\t'], StringSplitOptions.RemoveEmptyEntries))
            {
                if (word.Length is < 3 or > 20 || !word.All(char.IsLetter))
                {
                    continue;
                }

                words.Add(word.ToLowerInvariant());
                if (words.Count == 160)
                {
                    break;
                }
            }

            if (words.Count == 160)
            {
                break;
            }
        }

        if (words.Count == 0)
        {
            return (null, null, Array.Empty<string>());
        }

        var collected = words.Count;
        while (words.Count < 80)
        {
            words.Add(words[words.Count % collected]);
        }

        var nearWords = words.Take(80).ToArray();
        var near = string.Join(' ', nearWords);
        string? edited = null;
        foreach (var candidate in Edits(nearWords))
        {
            if (await IsNearAsync(options, near, candidate))
            {
                edited = candidate;
                break;
            }
        }

        var unrelated = new[]
        {
            "red blue green",
            "north south east",
            "one two three",
            "left right center",
        };
        return (near, edited, unrelated);
    }

    private static IEnumerable<string> Edits(string[] nearWords)
    {
        var first = (string[])nearWords.Clone();
        first[40] = first[40] == "after" ? "before" : "after";
        yield return string.Join(' ', first);

        var second = (string[])nearWords.Clone();
        second[40] = second[40].EndsWith('s') ? second[40] + "es" : second[40] + "s";
        yield return string.Join(' ', second);
    }

    private static async Task<bool> IsNearAsync(RechunkOptions options, string near, string edited)
    {
        var store = new InMemoryFingerprintStore(options, new ProofClock());
        var printer = new ChunkFingerprinter(options);
        var left = Describe(printer, near, "probe");
        var right = Describe(printer, edited, "probe");
        var claimed = await store.ClaimAsync(left.Request);
        if (!claimed.Won)
        {
            return false;
        }

        var committed = await store.CommitAsync(ToCommit(left.Request, claimed, left.Fingerprint));
        if (committed.Status != CommitStatus.Committed)
        {
            return false;
        }

        var claimedRight = await store.ClaimAsync(right.Request);
        if (!claimedRight.Won)
        {
            return false;
        }

        var committedRight = await store.CommitAsync(ToCommit(right.Request, claimedRight, right.Fingerprint));
        return committedRight.Status == CommitStatus.NearDuplicate;
    }

    private static async Task RunRaceAsync(
        IFingerprintStore store,
        RechunkOptions options,
        string near,
        string edited,
        string[] unrelated,
        int seed,
        string label)
    {
        var random = new Random(seed);
        var gate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var tasks = new List<Task>();
        for (var i = 0; i < 6; i++)
        {
            var mine = new List<string>
            {
                near,
                edited,
                unrelated[random.Next(unrelated.Length)],
                unrelated[(i + seed) % unrelated.Length],
            };
            var useBatch = i % 2 == 0;
            var holder = (useBatch ? "batch-" : "single-") + i.ToString(CultureInfo.InvariantCulture);
            tasks.Add(Task.Run(async () =>
            {
                await gate.Task.WaitAsync(TimeSpan.FromSeconds(30));
                if (useBatch)
                {
                    await RunBatchAsync(store, options, holder, mine, label);
                }
                else
                {
                    await RunSingleAsync(store, options, holder, mine, label);
                }
            }));
        }

        gate.SetResult();
        await Task.WhenAll(tasks).WaitAsync(TimeSpan.FromMinutes(2));
    }

    // Same rules as the contract's WritePathInvariant: one owner per committed hash, one committed
    // chunk in the near pair, and no pending claim left once the lease is over.
    private static async Task<CheckReport> InvariantAsync(
        Session session,
        RechunkOptions options,
        string near,
        string edited,
        string[] unrelated,
        string label)
    {
        var printer = new ChunkFingerprinter(options);
        var rows = new List<RaceRow>
        {
            Row(printer, near, true),
            Row(printer, edited, true),
        };
        rows.AddRange(unrelated.Select(text => Row(printer, text, false)));
        var nearCommitted = 0;
        var ownerMismatch = 0;
        var missing = 0;
        foreach (var row in rows)
        {
            var owner = await session.Store.Exact.FindAsync(Scope, row.Fingerprint.ExactHash);
            if (owner is null)
            {
                if (!row.NearCluster)
                {
                    missing++;
                }

                continue;
            }

            if (owner.Value != row.Id)
            {
                ownerMismatch++;
            }

            if (row.NearCluster)
            {
                nearCommitted++;
            }
        }

        var afterLease = session.Clock.GetUtcNow().AddHours(1);
        var expired = await session.Store.ListExpiredClaimsAsync(Scope, afterLease, 50);
        var pass = nearCommitted == 1 && ownerMismatch == 0 && missing == 0 && expired.Count == 0;
        return new CheckReport
        {
            Name = "WritePathInvariant " + label,
            Pass = pass,
            Detail = "near committed " + nearCommitted.ToString(CultureInfo.InvariantCulture)
                + ", owner mismatch " + ownerMismatch.ToString(CultureInfo.InvariantCulture)
                + ", missing " + missing.ToString(CultureInfo.InvariantCulture)
                + ", expired claims " + expired.Count.ToString(CultureInfo.InvariantCulture),
        };
    }

    private static async Task RunBatchAsync(
        IFingerprintStore store, RechunkOptions options, string holder, IReadOnlyList<string> texts, string label)
    {
        var printer = new ChunkFingerprinter(options);
        var items = texts.Select(text => Describe(printer, text, holder)).ToList();
        var claimed = await store.ClaimBatchAsync(items.Select(item => item.Request).ToList());
        var commits = new List<CommitRequest>();
        for (var i = 0; i < items.Count; i++)
        {
            if (claimed[i].Won)
            {
                commits.Add(ToCommit(items[i].Request, claimed[i], items[i].Fingerprint));
            }
        }

        if (commits.Count == 0)
        {
            return;
        }

        try
        {
            await store.CommitBatchAsync(commits);
        }
        catch (BatchFailedException<CommitResult> ex)
        {
            throw new InvalidOperationException(
                label + " commit batch stopped after " + ex.Completed.Count.ToString(CultureInfo.InvariantCulture), ex);
        }
    }

    private static async Task RunSingleAsync(
        IFingerprintStore store, RechunkOptions options, string holder, IReadOnlyList<string> texts, string label)
    {
        var printer = new ChunkFingerprinter(options);
        foreach (var text in texts)
        {
            var item = Describe(printer, text, holder);
            var claimed = await store.ClaimAsync(item.Request);
            if (!claimed.Won)
            {
                continue;
            }

            var committed = await store.CommitAsync(ToCommit(item.Request, claimed, item.Fingerprint));
            if (committed.Status is not (CommitStatus.Committed or CommitStatus.AlreadyCommitted or CommitStatus.NearDuplicate))
            {
                throw new InvalidOperationException(label + " commit status " + committed.Status);
            }
        }
    }

    private static (ClaimRequest Request, ChunkFingerprint Fingerprint) Describe(ChunkFingerprinter printer, string text, string holder)
    {
        var fingerprint = printer.Compute(text);
        var id = LanguageTags.IdFor(fingerprint.ExactHash.Span, null);
        var request = new ClaimRequest(Scope, id, fingerprint.ExactHash.ToArray(), holder, Lease);
        return (request, fingerprint);
    }

    private static CommitRequest ToCommit(ClaimRequest request, ClaimResult claim, ChunkFingerprint fingerprint) =>
        new(request.Scope, request.Id, request.ExactHash, request.Holder, null, fingerprint)
        {
            LeaseToken = claim.LeaseToken,
            CheckNearDuplicates = true,
        };

    private static RaceRow Row(ChunkFingerprinter printer, string text, bool nearCluster)
    {
        var item = Describe(printer, text, "row");
        return new RaceRow(item.Request.Id, item.Fingerprint, nearCluster);
    }

    private static List<Piece> Fingerprint(RechunkOptions options, IReadOnlyList<CorpusChunk> chunks)
    {
        var printer = new ChunkFingerprinter(options);
        var pieces = new List<Piece>(chunks.Count);
        foreach (var chunk in chunks)
        {
            var fingerprint = printer.Compute(chunk.Text);
            var hash = fingerprint.ExactHash.ToArray();
            var id = LanguageTags.IdFor(hash, null);
            pieces.Add(new Piece(chunk.Text, fingerprint, id, hash, Convert.ToHexString(hash)));
        }

        return pieces;
    }

    private static async Task<Loaded> LoadAsync(ProofRequest request)
    {
        if (!string.IsNullOrWhiteSpace(request.Folder))
        {
            var local = MarkdownCorpus.Load(request.Folder, request.Sample, request.Seed);
            return new Loaded(
                Take(local.Chunks, request.Limit),
                new DatasetReport
                {
                    Source = "local-folder",
                    Note = "Files were passed with --folder. This run is not the pinned docs sample.",
                    Files = local.FilesUsed,
                    SampleFiles = request.Sample,
                    ChunkLimit = request.Limit,
                    Seed = request.Seed,
                });
        }

        await DataCache.EnsureDocsAsync();
        var root = Path.Combine(Pins.CacheRoot, "docs-old", "docs");
        var docs = MarkdownCorpus.Load(root, request.Sample, request.Seed);
        return new Loaded(
            Take(docs.Chunks, request.Limit),
            new DatasetReport
            {
                Source = "dotnet/docs",
                Url = Pins.DocsRepo,
                Pin = Pins.DocsOldCommit,
                PinDate = Pins.DocsOldDate,
                License = Pins.DocsLicense,
                LicenseName = Pins.DocsLicenseName,
                LicenseUrl = Pins.DocsLicenseUrl,
                Note = "Markdown under docs/ at the pinned commit. The harness samples files with the fixed shuffle, sorts those paths, then keeps the first chunks.",
                Files = docs.FilesUsed,
                SampleFiles = request.Sample,
                ChunkLimit = request.Limit,
                Seed = request.Seed,
            });
    }

    private static List<CorpusChunk> Take(List<CorpusChunk> chunks, int limit)
    {
        if (limit > 0 && chunks.Count > limit)
        {
            chunks.RemoveRange(limit, chunks.Count - limit);
        }

        return chunks;
    }

    private static RechunkOptions MakeOptions()
    {
        var options = new RechunkOptions();
        options.SimHash.Enabled = true;
        options.MinHash.Enabled = true;
        options.Store.AutoRenewLeases = false;
        return options;
    }

    private static EnvironmentReport DescribeMachine()
    {
        return new EnvironmentReport
        {
            Os = System.Runtime.InteropServices.RuntimeInformation.OSDescription,
            Framework = System.Runtime.InteropServices.RuntimeInformation.FrameworkDescription,
            ProcessorCount = Environment.ProcessorCount,
            SqliteClient = AssemblyVersion(typeof(SqliteConnection)),
            SqliteEngine = SqliteEngineVersion(),
            RedisClient = AssemblyVersion(typeof(ConnectionMultiplexer)),
            SqlClient = AssemblyVersion(typeof(SqlConnection)),
        };
    }

    private static string AssemblyVersion(Type type)
    {
        var assembly = type.Assembly;
        var info = assembly.GetCustomAttribute<AssemblyInformationalVersionAttribute>()?.InformationalVersion;
        if (!string.IsNullOrEmpty(info))
        {
            var plus = info.IndexOf('+', StringComparison.Ordinal);
            if (plus > 0)
            {
                info = info[..plus];
            }

            return assembly.GetName().Name + " " + info;
        }

        return assembly.GetName().Name + " " + assembly.GetName().Version;
    }

    private static string SqliteEngineVersion()
    {
        using var connection = new SqliteConnection("Data Source=:memory:");
        connection.Open();
        using var command = connection.CreateCommand();
        command.CommandText = "select sqlite_version();";
        return (string)command.ExecuteScalar()!;
    }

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

    private static IEnumerable<StoreKind> Stores(ProofRequest request)
    {
        yield return new StoreKind
        {
            Name = "InMemory",
            Configured = true,
            ClientVersion = "in process",
            ServerVersion = () => Task.FromResult("none"),
            Open = () => Task.FromResult(OpenMemory()),
        };
        yield return new StoreKind
        {
            Name = "SQLite",
            Configured = true,
            ClientVersion = AssemblyVersion(typeof(SqliteConnection)),
            ServerVersion = () => Task.FromResult(SqliteEngineVersion()),
            Open = () => Task.FromResult(OpenSqlite()),
        };

        if (request.Smoke)
        {
            yield break;
        }

        var redis = Environment.GetEnvironmentVariable("RECHUNK_REDIS");
        if (string.IsNullOrWhiteSpace(redis))
        {
            yield return StoreKind.Skip("Redis", "RECHUNK_REDIS is not set");
        }
        else
        {
            var configuration = redis;
            yield return new StoreKind
            {
                Name = "Redis",
                Configured = true,
                ClientVersion = AssemblyVersion(typeof(ConnectionMultiplexer)),
                ServerVersion = () => RedisVersionAsync(configuration),
                Open = () => OpenRedisAsync(configuration),
            };
        }

        var sql = Environment.GetEnvironmentVariable("RECHUNK_SQLSERVER");
        if (string.IsNullOrWhiteSpace(sql))
        {
            yield return StoreKind.Skip("SQL Server", "RECHUNK_SQLSERVER is not set");
        }
        else
        {
            var configuration = sql;
            yield return new StoreKind
            {
                Name = "SQL Server",
                Configured = true,
                ClientVersion = AssemblyVersion(typeof(SqlConnection)),
                ServerVersion = () => SqlVersionAsync(configuration),
                Open = () => OpenSqlAsync(configuration),
            };
        }
    }

    private static Session OpenMemory()
    {
        var clock = new ProofClock();
        var store = new InMemoryFingerprintStore(MakeOptions(), clock);
        return new Session("InMemory", MeterKind.Memory, store, clock);
    }

    private static Session OpenSqlite()
    {
        var clock = new ProofClock();
        var path = Path.Combine(Path.GetTempPath(), "rechunk-proof-" + Guid.NewGuid().ToString("N") + ".db");
        var store = new BackedFingerprintStore(
            new SqliteFingerprintBackend("Data Source=" + path + ";Default Timeout=60"),
            MakeOptions(),
            clock);
        return new Session("SQLite", MeterKind.Sqlite, store, clock, sqlitePath: path);
    }

    private static async Task<Session> OpenRedisAsync(string configuration)
    {
        var parsed = ConfigurationOptions.Parse(configuration);
        parsed.ConnectTimeout = 5000;
        parsed.AbortOnConnectFail = true;
        parsed.AllowAdmin = true;
        var redis = await ConnectionMultiplexer.ConnectAsync(parsed);
        if (!redis.IsConnected)
        {
            redis.Dispose();
            throw new InvalidOperationException("Redis did not connect.");
        }

        var clock = new ProofClock();
        var prefix = "rechunk-proof-" + Guid.NewGuid().ToString("N");
        var storage = new RedisStorageOptions { Configuration = configuration, KeyPrefix = prefix };
        var store = new BackedFingerprintStore(new RedisFingerprintBackend(redis, storage), MakeOptions(), clock);
        return new Session("Redis", MeterKind.Redis, store, clock, redis: redis, redisPrefix: prefix);
    }

    private static async Task<string> RedisVersionAsync(string configuration)
    {
        var parsed = ConfigurationOptions.Parse(configuration);
        parsed.ConnectTimeout = 5000;
        parsed.AbortOnConnectFail = true;
        parsed.AllowAdmin = true;
        using var redis = await ConnectionMultiplexer.ConnectAsync(parsed);
        foreach (var endpoint in redis.GetEndPoints())
        {
            var server = redis.GetServer(endpoint);
            if (server.IsReplica)
            {
                continue;
            }

            foreach (var group in server.Info("server"))
            {
                foreach (var pair in group)
                {
                    if (pair.Key == "redis_version")
                    {
                        return pair.Value;
                    }
                }
            }
        }

        return "unknown";
    }

    private static Task<Session> OpenSqlAsync(string configuration)
    {
        var clock = new ProofClock();
        var schema = "b" + Guid.NewGuid().ToString("N");
        var options = new SqlServerStorageOptions
        {
            ConnectionString = configuration,
            Schema = schema,
            ConnectionFactory = ct => SqlServerRoundTrips.OpenAsync(configuration, ct),
        };
        var store = new BackedFingerprintStore(new SqlServerFingerprintBackend(options), MakeOptions(), clock);
        return Task.FromResult(new Session("SQL Server", MeterKind.SqlServer, store, clock, sqlConnection: configuration, sqlSchema: schema));
    }

    private static async Task<string> SqlVersionAsync(string configuration)
    {
        await using var connection = new SqlConnection(configuration);
        await connection.OpenAsync();
        await using var command = connection.CreateCommand();
        command.CommandText = "SELECT CONVERT(nvarchar(128), SERVERPROPERTY('ProductVersion'))";
        var value = await command.ExecuteScalarAsync();
        return value as string ?? "unknown";
    }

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
        text.AppendLine("| .NET | " + Cell(report.Environment.Framework) + " |");
        text.AppendLine("| processors | " + report.Environment.ProcessorCount.ToString(CultureInfo.InvariantCulture) + " |");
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

internal enum MeterKind
{
    Memory,
    Sqlite,
    Redis,
    SqlServer,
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

internal sealed class StoreKind
{
    public string Name { get; init; } = "";

    public bool Configured { get; init; }

    public string? Reason { get; init; }

    public string? ClientVersion { get; init; }

    public Func<Task<string>> ServerVersion { get; init; } = () => Task.FromResult("");

    public Func<Task<Session>> Open { get; init; } = () => throw new InvalidOperationException("This store was not opened.");

    public static StoreKind Skip(string name, string reason) => new() { Name = name, Reason = reason };
}

internal sealed class Session : IAsyncDisposable
{
    private readonly string? _sqlitePath;
    private readonly IConnectionMultiplexer? _redis;
    private readonly string? _redisPrefix;
    private readonly string? _sqlConnection;
    private readonly string? _sqlSchema;

    public Session(
        string name,
        MeterKind kind,
        IFingerprintStore store,
        ProofClock clock,
        string? sqlitePath = null,
        IConnectionMultiplexer? redis = null,
        string? redisPrefix = null,
        string? sqlConnection = null,
        string? sqlSchema = null)
    {
        Name = name;
        Kind = kind;
        Store = store;
        Clock = clock;
        _sqlitePath = sqlitePath;
        _redis = redis;
        _redisPrefix = redisPrefix;
        _sqlConnection = sqlConnection;
        _sqlSchema = sqlSchema;
    }

    public string Name { get; }

    public MeterKind Kind { get; }

    public IFingerprintStore Store { get; }

    public ProofClock Clock { get; }

    public TripMeter Meter() => new(Kind);

    public async ValueTask DisposeAsync()
    {
        if (_sqlitePath is not null)
        {
            SqliteConnection.ClearAllPools();
            foreach (var suffix in new[] { string.Empty, "-wal", "-shm" })
            {
                try
                {
                    File.Delete(_sqlitePath + suffix);
                }
                catch (IOException)
                {
                }
            }
        }

        if (_redis is not null && _redisPrefix is not null)
        {
            try
            {
                foreach (var endpoint in _redis.GetEndPoints())
                {
                    var server = _redis.GetServer(endpoint);
                    if (server.IsReplica)
                    {
                        continue;
                    }

                    var keys = server.Keys(pattern: _redisPrefix + ":*").ToArray();
                    if (keys.Length > 0)
                    {
                        _redis.GetDatabase().KeyDelete(keys);
                    }
                }
            }
            catch (Exception ex)
            {
                Console.WriteLine("redis cleanup: " + ex.GetType().Name);
            }

            _redis.Dispose();
        }

        if (_sqlConnection is not null && _sqlSchema is not null)
        {
            try
            {
                await using var connection = new SqlConnection(_sqlConnection);
                await connection.OpenAsync();
                await using var command = connection.CreateCommand();
                command.CommandText =
                    "DECLARE @schema sysname = @name;"
                    + "DECLARE @sql nvarchar(max) = ("
                    + "SELECT STRING_AGG(CAST(N'DROP TABLE ' + QUOTENAME(SCHEMA_NAME(schema_id)) + N'.' + QUOTENAME(name) AS nvarchar(max)), N';') "
                    + "FROM sys.tables WHERE schema_id = SCHEMA_ID(@schema));"
                    + "IF @sql IS NOT NULL EXEC(@sql);"
                    + "IF SCHEMA_ID(@schema) IS NOT NULL "
                    + "BEGIN "
                    + "DECLARE @drop nvarchar(max) = N'DROP SCHEMA ' + QUOTENAME(@schema) + N';';"
                    + "EXEC(@drop);"
                    + "END";
                command.Parameters.Add(new SqlParameter("@name", _sqlSchema));
                await command.ExecuteNonQueryAsync();
            }
            catch (Exception ex)
            {
                Console.WriteLine("sql cleanup: " + ex.GetType().Name);
            }
        }
    }
}

internal sealed class TripMeter : IDisposable
{
    private readonly SqliteCommandCounter.Scope? _sqlite;
    private readonly RedisRoundTrips.Scope? _redis;
    private readonly SqlServerRoundTrips.Scope? _sql;

    public TripMeter(MeterKind kind)
    {
        switch (kind)
        {
            case MeterKind.Sqlite:
                _sqlite = SqliteCommandCounter.Start();
                break;
            case MeterKind.Redis:
                _redis = RedisRoundTrips.Start();
                break;
            case MeterKind.SqlServer:
                _sql = SqlServerRoundTrips.Start();
                break;
        }
    }

    public int Calls { get; set; }

    public int Trips => _sqlite?.Commands ?? _redis?.RoundTrips ?? _sql?.RoundTrips ?? Calls;

    public int Transactions => _sqlite?.Transactions ?? 0;

    public void Dispose()
    {
        _sqlite?.Dispose();
        _redis?.Dispose();
        _sql?.Dispose();
    }
}

internal sealed class ProofClock : TimeProvider
{
    private DateTimeOffset _now = new(2026, 6, 1, 0, 0, 0, TimeSpan.Zero);

    public override DateTimeOffset GetUtcNow() => _now;

    public void Advance(TimeSpan by) => _now += by;
}
