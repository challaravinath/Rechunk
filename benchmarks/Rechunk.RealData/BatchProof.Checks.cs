using System.Globalization;

namespace Rechunk.RealData;

public static partial class BatchProof
{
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
}
