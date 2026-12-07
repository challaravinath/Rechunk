namespace Rechunk.Core.Tests.Store;

/// <summary>
/// What a batch has to do on every store. Create returns a new empty store each time, so a batch and the same
/// calls made one at a time can be compared on two copies. Redis and SQL Server skip when they are not configured.
/// </summary>
public abstract class BatchWriteContract : IDisposable
{
    private const string Scope = "tenant-a";
    private const string Card = "4111 1111 1111 1111";

    protected readonly ManualTimeProvider Clock = new();

    protected abstract IFingerprintStore Create(RechunkOptions options, TimeProvider time);

    public virtual void Dispose()
    {
    }

    private RechunkOptions Options(bool blockCards = false)
    {
        var options = new RechunkOptions();
        options.SimHash.Enabled = true;
        options.MinHash.Enabled = true;
        options.Failures.MaxAttempts = 2;
        options.Failures.RetryDelay = TimeSpan.Zero;
        options.Store.AutoRenewLeases = false;
        if (blockCards)
        {
            options.Pii.Enabled = true;
            options.Pii.Set(PiiType.Card, PiiPolicy.Block);
        }

        return options;
    }

    private IFingerprintStore NewStore(bool blockCards = false) => Create(Options(blockCards), Clock);

    private ChunkFingerprinter Printer(bool blockCards = false) => new(Options(blockCards));

    private static string Paragraph(int seed, int words = 80) => TestText.Paragraph(seed, words);

    private static string Edited(string text, int position)
    {
        var words = text.Split(' ');
        words[position] = "zq" + new string(position.ToString().Select(c => (char)('a' + c - '0')).ToArray());
        return string.Join(' ', words);
    }

    private (ClaimRequest Request, ChunkFingerprint Fingerprint, ChunkId Id) Describe(string text, string holder, int lease = 60)
    {
        var fingerprint = Printer().Compute(text);
        var id = LanguageTags.IdFor(fingerprint.ExactHash.Span, null);
        return (new ClaimRequest(Scope, id, fingerprint.ExactHash, holder, TimeSpan.FromSeconds(lease)), fingerprint, id);
    }

    private static CommitRequest ToCommit(ClaimRequest request, ClaimResult claim, ChunkFingerprint fingerprint, bool checkNear) =>
        new(request.Scope, request.Id, request.ExactHash, request.Holder, null, fingerprint)
        {
            LeaseToken = claim.LeaseToken,
            CheckNearDuplicates = checkNear,
        };

    private static void AssertSameClaim(ClaimResult batch, ClaimResult single, string where)
    {
        Assert.Equal(single.Status, batch.Status);
        Assert.Equal(single.Owner, batch.Owner);
        Assert.Equal(single.LeaseUntil, batch.LeaseUntil);
        Assert.Equal(single.Won, batch.Won);
        Assert.Equal(string.IsNullOrEmpty(single.LeaseToken), string.IsNullOrEmpty(batch.LeaseToken));
        Assert.True(batch.Won == !string.IsNullOrEmpty(batch.LeaseToken), where);
    }

    private static void AssertSameCommit(CommitResult batch, CommitResult single)
    {
        Assert.Equal(single.Status, batch.Status);
        Assert.Equal(single.NearDuplicateOf, batch.NearDuplicateOf);
        Assert.Equal(single.Stage, batch.Stage);
    }

    private static async Task AssertSameRows(IFingerprintStore batch, IFingerprintStore single, params (ClaimRequest Request, ChunkId Id)[] rows)
    {
        foreach (var row in rows)
        {
            Assert.Equal(
                await single.Exact.FindAsync(row.Request.Scope, row.Request.ExactHash),
                await batch.Exact.FindAsync(row.Request.Scope, row.Request.ExactHash));
        }
    }

    [SkippableFact]
    public async Task A_batch_of_new_claims_matches_the_same_claims_made_one_at_a_time()
    {
        var batch = NewStore();
        var single = NewStore();
        Assert.Empty(await batch.ClaimBatchAsync(Array.Empty<ClaimRequest>()));

        var texts = new[] { Paragraph(1), Paragraph(99), Paragraph(50) };
        var batchRequests = texts.Select(text => Describe(text, "w1").Request).ToList();
        var singleRequests = texts.Select(text => Describe(text, "w1").Request).ToList();

        var batchResults = await batch.ClaimBatchAsync(batchRequests);
        var singleResults = new List<ClaimResult>();
        foreach (var request in singleRequests)
        {
            singleResults.Add(await single.ClaimAsync(request));
        }

        Assert.Equal(texts.Length, batchResults.Count);
        for (var i = 0; i < texts.Length; i++)
        {
            Assert.Equal(ClaimStatus.Claimed, batchResults[i].Status);
            AssertSameClaim(batchResults[i], singleResults[i], texts[i]);
        }

        await AssertSameRows(
            batch,
            single,
            batchRequests.Select(request => (request, request.Id)).ToArray());
    }

    [SkippableFact]
    public async Task A_duplicate_inside_a_claim_batch_matches_two_single_claims()
    {
        var text = Paragraph(2);
        var batch = NewStore();
        var single = NewStore();
        var first = Describe(text, "w1");
        var again = Describe(text, "w1");
        var other = Describe(text, "w2");

        var batchSameHolder = await batch.ClaimBatchAsync(new[] { first.Request, again.Request });
        var singleFirst = await single.ClaimAsync(first.Request);
        var singleAgain = await single.ClaimAsync(again.Request);

        Assert.Equal(ClaimStatus.Claimed, batchSameHolder[0].Status);
        Assert.Equal(ClaimStatus.Renewed, batchSameHolder[1].Status);
        Assert.Equal(batchSameHolder[0].LeaseToken, batchSameHolder[1].LeaseToken);
        Assert.Equal(singleFirst.LeaseToken, singleAgain.LeaseToken);
        AssertSameClaim(batchSameHolder[0], singleFirst, "first");
        AssertSameClaim(batchSameHolder[1], singleAgain, "again");

        var batchOther = NewStore();
        var singleOther = NewStore();
        var batched = await batchOther.ClaimBatchAsync(new[] { first.Request, other.Request });
        var left = await singleOther.ClaimAsync(first.Request);
        var right = await singleOther.ClaimAsync(other.Request);
        Assert.Equal(ClaimStatus.InFlight, batched[1].Status);
        Assert.False(batched[1].Won);
        AssertSameClaim(batched[0], left, "holder");
        AssertSameClaim(batched[1], right, "other holder");
    }

    [SkippableFact]
    public async Task A_batch_claim_of_a_hash_another_worker_holds_matches_a_single_claim()
    {
        var held = Describe(Paragraph(3), "w1");
        var fresh = Describe(Paragraph(4), "w1");
        var batch = NewStore();
        var single = NewStore();
        await batch.ClaimAsync(held.Request);
        await single.ClaimAsync(held.Request);

        var late = Describe(Paragraph(3), "w2");
        var batched = await batch.ClaimBatchAsync(new[] { late.Request, fresh.Request });
        var one = await single.ClaimAsync(late.Request);
        var two = await single.ClaimAsync(fresh.Request);

        Assert.Equal(ClaimStatus.InFlight, batched[0].Status);
        Assert.Equal(held.Id, batched[0].Owner);
        Assert.Equal(ClaimStatus.Claimed, batched[1].Status);
        AssertSameClaim(batched[0], one, "held");
        AssertSameClaim(batched[1], two, "fresh");
        Assert.Null(await batch.Exact.FindAsync(Scope, held.Request.ExactHash));
        Assert.Null(await single.Exact.FindAsync(Scope, held.Request.ExactHash));
        Assert.Equal(
            await single.Exact.FindAsync(Scope, fresh.Request.ExactHash),
            await batch.Exact.FindAsync(Scope, fresh.Request.ExactHash));
    }

    [SkippableFact]
    public async Task A_batch_claim_after_the_lease_ends_matches_a_single_takeover()
    {
        var old = Describe(Paragraph(5), "w1", lease: 30);
        var batch = NewStore();
        var single = NewStore();
        await batch.ClaimAsync(old.Request);
        await single.ClaimAsync(old.Request);
        Clock.Advance(TimeSpan.FromSeconds(31));

        var next = Describe(Paragraph(5), "w2", lease: 60);
        var batched = await batch.ClaimBatchAsync(new[] { next.Request });
        var taken = await single.ClaimAsync(next.Request);

        Assert.Equal(ClaimStatus.TakenOver, batched[0].Status);
        Assert.True(batched[0].Won);
        AssertSameClaim(batched[0], taken, "takeover");

        var batchCommit = await batch.CommitAsync(ToCommit(next.Request, batched[0], next.Fingerprint, false));
        var singleCommit = await single.CommitAsync(ToCommit(next.Request, taken, next.Fingerprint, false));
        AssertSameCommit(batchCommit, singleCommit);
        Assert.Equal(next.Id, await batch.Exact.FindAsync(Scope, next.Request.ExactHash));
        Assert.Equal(next.Id, await single.Exact.FindAsync(Scope, next.Request.ExactHash));
    }

    [SkippableFact]
    public async Task A_batch_of_commits_matches_the_same_commits_made_one_at_a_time()
    {
        var near = Paragraph(33, 300);
        var edited = Edited(near, 100);
        var other = Paragraph(99);
        var done = Paragraph(7);
        var missing = Paragraph(8);

        var batch = NewStore();
        var single = NewStore();
        var batchCommits = new List<CommitRequest>();
        var singleCommits = new List<CommitRequest>();

        foreach (var text in new[] { done, near, edited, other })
        {
            var left = Describe(text, "w1");
            var right = Describe(text, "w1");
            var leftClaim = await batch.ClaimAsync(left.Request);
            var rightClaim = await single.ClaimAsync(right.Request);
            batchCommits.Add(ToCommit(left.Request, leftClaim, left.Fingerprint, true));
            singleCommits.Add(ToCommit(right.Request, rightClaim, right.Fingerprint, true));
        }

        await batch.CommitAsync(batchCommits[0]);
        await single.CommitAsync(singleCommits[0]);

        var absent = Describe(missing, "w1");
        batchCommits.Add(ToCommit(absent.Request, new ClaimResult(ClaimStatus.Claimed, absent.Id, null, "missing"), absent.Fingerprint, true));
        singleCommits.Add(ToCommit(absent.Request, new ClaimResult(ClaimStatus.Claimed, absent.Id, null, "missing"), absent.Fingerprint, true));

        var batched = await batch.CommitBatchAsync(batchCommits);
        var oneByOne = new List<CommitResult>();
        foreach (var commit in singleCommits)
        {
            oneByOne.Add(await single.CommitAsync(commit));
        }

        Assert.Equal(oneByOne.Count, batched.Count);
        for (var i = 0; i < oneByOne.Count; i++)
        {
            AssertSameCommit(batched[i], oneByOne[i]);
        }

        Assert.Equal(CommitStatus.AlreadyCommitted, batched[0].Status);
        Assert.Equal(CommitStatus.Committed, batched[1].Status);
        Assert.Equal(CommitStatus.NearDuplicate, batched[2].Status);
        Assert.Equal(batchCommits[1].Id, batched[2].NearDuplicateOf);
        Assert.Equal(CommitStatus.Committed, batched[3].Status);
        Assert.Equal(CommitStatus.NotHeld, batched[4].Status);
        Assert.Null(await batch.Exact.FindAsync(Scope, absent.Request.ExactHash));
        Assert.Null(await single.Exact.FindAsync(Scope, absent.Request.ExactHash));

        var lookupText = new[] { near, edited, other };
        var batchLookup = await batch.LookupBandsBatchAsync(Scope, lookupText.Select(text => Describe(text, "w1").Fingerprint).ToList());
        var singleLookup = new List<BandLookup>();
        foreach (var text in lookupText)
        {
            var fingerprint = Describe(text, "w1").Fingerprint;
            IReadOnlyList<NearDuplicateMatch> sim = fingerprint.HasSimHash
                ? await single.SimHash.FindAsync(fingerprint, Scope)
                : Array.Empty<NearDuplicateMatch>();
            IReadOnlyList<NearDuplicateMatch> min = fingerprint.HasMinHash
                ? await single.MinHash.FindAsync(fingerprint, Scope)
                : Array.Empty<NearDuplicateMatch>();
            singleLookup.Add(new BandLookup(sim, min));
        }

        AssertSameBands(batchLookup, singleLookup);
    }

    [SkippableFact]
    public async Task A_band_lookup_for_several_fingerprints_matches_looking_them_up_one_at_a_time()
    {
        var stored = Paragraph(33, 300);
        var edited = Edited(stored, 100);
        var far = Paragraph(99);
        var batch = NewStore();
        var single = NewStore();
        foreach (var store in new[] { batch, single })
        {
            var item = Describe(stored, "w1");
            var claim = await store.ClaimAsync(item.Request);
            await store.CommitAsync(ToCommit(item.Request, claim, item.Fingerprint, true));
        }

        var fingerprints = new[] { stored, edited, far }.Select(text => Describe(text, "w1").Fingerprint).ToList();
        var together = await batch.LookupBandsBatchAsync(Scope, fingerprints);
        var apart = new List<BandLookup>();
        foreach (var fingerprint in fingerprints)
        {
            apart.Add(new BandLookup(
                fingerprint.HasSimHash ? await single.SimHash.FindAsync(fingerprint, Scope) : Array.Empty<NearDuplicateMatch>(),
                fingerprint.HasMinHash ? await single.MinHash.FindAsync(fingerprint, Scope) : Array.Empty<NearDuplicateMatch>()));
        }

        AssertSameBands(together, apart);
        Assert.Contains(together[1].SimHash, match => match.Existing == Describe(stored, "w1").Id);
        Assert.DoesNotContain(together[2].SimHash, match => match.Existing == Describe(stored, "w1").Id);
    }

    [SkippableFact]
    public async Task An_ingest_of_several_chunks_matches_ingesting_them_one_at_a_time()
    {
        var plainA = Paragraph(1);
        var plainB = Paragraph(99);
        var blocked = Paragraph(4, 40) + " card " + Card + " end";
        var options = Options(blockCards: true);
        var batchStore = Create(options, Clock);
        var singleStore = Create(options, Clock);
        var batch = Ingestor(batchStore, options);
        var single = Ingestor(singleStore, options);

        var together = await batch.IngestAsync(Request("m1", plainA, plainA, blocked, plainB));
        var apart = new List<IngestResult>
        {
            await single.IngestAsync(Request("m1", plainA)),
            await single.IngestAsync(Request("m1", plainA)),
            await single.IngestAsync(Request("m1", blocked)),
            await single.IngestAsync(Request("m1", plainB)),
        };

        Assert.Equal(ChunkStatus.Stored, together.Outcomes[0].Status);
        Assert.Equal(ChunkStatus.Duplicate, together.Outcomes[1].Status);
        Assert.Equal(ChunkStatus.Blocked, together.Outcomes[2].Status);
        Assert.Equal(ChunkStatus.Stored, together.Outcomes[3].Status);
        for (var i = 0; i < apart.Count; i++)
        {
            Assert.Equal(together.Outcomes[i].Status, apart[i].Outcomes[0].Status);
        }

        Assert.Equal(together.Outcomes[0].Id, together.Outcomes[1].Target);
        Assert.Equal(apart[0].Outcomes[0].Id, apart[1].Outcomes[0].Target);
        Assert.Equal(2, together.Embedded);
        Assert.Equal(1, together.Blocked);
        Assert.Equal(1, together.Duplicates);
        Assert.Equal(2, apart.Sum(result => result.Embedded));
        Assert.Contains(together.Outcomes[2].Findings ?? Array.Empty<PiiHit>(), hit => hit.Type == PiiType.Card);

        var held = Paragraph(11);
        var extra = Paragraph(12);
        var batchHeld = Create(options, Clock);
        var singleHeld = Create(options, Clock);
        await Hold(batchHeld, held, "other", 300);
        await Hold(singleHeld, held, "other", 300);
        var batchHeldResult = await Ingestor(batchHeld, options).IngestAsync(Request("m2", held, extra));
        var singleHeldFirst = await Ingestor(singleHeld, options).IngestAsync(Request("m2", held));
        var singleHeldSecond = await Ingestor(singleHeld, options).IngestAsync(Request("m2", extra));
        Assert.Equal(ChunkStatus.InFlight, batchHeldResult.Outcomes[0].Status);
        Assert.Equal(ChunkStatus.Stored, batchHeldResult.Outcomes[1].Status);
        Assert.Equal(ChunkStatus.InFlight, singleHeldFirst.Outcomes[0].Status);
        Assert.Equal(ChunkStatus.Stored, singleHeldSecond.Outcomes[0].Status);

        var expired = Paragraph(13);
        var batchExpired = Create(options, Clock);
        var singleExpired = Create(options, Clock);
        await Hold(batchExpired, expired, "old", 30);
        await Hold(singleExpired, expired, "old", 30);
        Clock.Advance(TimeSpan.FromSeconds(31));
        var batchExpiredResult = await Ingestor(batchExpired, options).IngestAsync(Request("m3", expired));
        var singleExpiredResult = await Ingestor(singleExpired, options).IngestAsync(Request("m3", expired));
        Assert.Equal(ChunkStatus.Stored, batchExpiredResult.Outcomes[0].Status);
        Assert.Equal(ChunkStatus.Stored, singleExpiredResult.Outcomes[0].Status);
        Assert.Equal(batchExpiredResult.Outcomes[0].Id, singleExpiredResult.Outcomes[0].Id);
    }

    [SkippableFact]
    public async Task A_claim_batch_that_fails_partway_leaves_claims_the_sweep_can_clear_and_a_retry_finishes()
    {
        var inner = NewStore();
        var store = new FaultingStore(inner) { FailOnClaimNumber = 3 };
        var texts = Enumerable.Range(0, 5).Select(i => Paragraph(20 + i)).ToArray();
        var requests = texts.Select(text => Describe(text, "w1").Request).ToList();

        var error = await Assert.ThrowsAsync<BatchFailedException<ClaimResult>>(() => AsStore(store).ClaimBatchAsync(requests).AsTask());
        Assert.IsType<IOException>(error.InnerException);
        Assert.Equal(2, error.Completed.Count);
        Assert.All(error.Completed, result => Assert.Equal(ClaimStatus.Claimed, result.Status));
        foreach (var request in requests)
        {
            Assert.Null(await inner.Exact.FindAsync(Scope, request.ExactHash));
        }

        Clock.Advance(TimeSpan.FromSeconds(61));
        var expired = await inner.ListExpiredClaimsAsync(Scope, Clock.GetUtcNow(), 10);
        Assert.Equal(2, expired.Count);
        Assert.Equal(
            requests.Take(2).Select(request => request.Id.Value).OrderBy(id => id, StringComparer.Ordinal).ToArray(),
            expired.Select(claim => claim.Id.Value).OrderBy(id => id, StringComparer.Ordinal).ToArray());
        foreach (var claim in expired)
        {
            Assert.False(string.IsNullOrEmpty(claim.LeaseToken));
            Assert.False(await inner.RemoveExpiredClaimAsync(claim with { LeaseToken = "not-the-token" }, Clock.GetUtcNow()));
            Assert.True(await inner.RemoveExpiredClaimAsync(claim, Clock.GetUtcNow()));
        }

        Assert.Empty(await inner.ListExpiredClaimsAsync(Scope, Clock.GetUtcNow(), 10));
        store.FailOnClaimNumber = int.MaxValue;
        var retried = await AsStore(store).ClaimBatchAsync(requests);
        Assert.All(retried, result => Assert.True(result.Won));
        var commits = new List<CommitRequest>();
        for (var i = 0; i < requests.Count; i++)
        {
            commits.Add(ToCommit(requests[i], retried[i], Describe(texts[i], "w1").Fingerprint, false));
        }

        var committed = await AsStore(store).CommitBatchAsync(commits);
        Assert.All(committed, result => Assert.Equal(CommitStatus.Committed, result.Status));
        foreach (var request in requests)
        {
            Assert.Equal(request.Id, await inner.Exact.FindAsync(Scope, request.ExactHash));
        }

        Assert.Empty(await inner.ListExpiredClaimsAsync(Scope, Clock.GetUtcNow(), 10));
    }

    [SkippableFact]
    public async Task A_commit_batch_that_fails_partway_leaves_no_commit_without_a_claim_and_a_retry_finishes()
    {
        var inner = NewStore();
        var store = new FaultingStore(inner) { FailOnCommitNumber = 3 };
        var texts = Enumerable.Range(0, 4).Select(i => Paragraph(40 + i)).ToArray();
        var described = texts.Select(text => Describe(text, "w1")).ToArray();
        var claims = new List<ClaimResult>();
        foreach (var item in described)
        {
            claims.Add(await store.ClaimAsync(item.Request));
        }

        var commits = new List<CommitRequest>();
        for (var i = 0; i < described.Length; i++)
        {
            commits.Add(ToCommit(described[i].Request, claims[i], described[i].Fingerprint, false));
        }

        var error = await Assert.ThrowsAsync<BatchFailedException<CommitResult>>(() => AsStore(store).CommitBatchAsync(commits).AsTask());
        Assert.IsType<IOException>(error.InnerException);
        Assert.Equal(2, error.Completed.Count);
        Assert.All(error.Completed, result => Assert.Equal(CommitStatus.Committed, result.Status));
        for (var i = 0; i < described.Length; i++)
        {
            var found = await inner.Exact.FindAsync(Scope, described[i].Request.ExactHash);
            if (i < 2)
            {
                Assert.Equal(described[i].Id, found);
            }
            else
            {
                Assert.Null(found);
            }
        }

        var never = Describe(Paragraph(80), "w1");
        var rejected = await store.CommitAsync(ToCommit(never.Request, new ClaimResult(ClaimStatus.Claimed, never.Id, null, "none"), never.Fingerprint, false));
        Assert.Equal(CommitStatus.NotHeld, rejected.Status);
        Assert.Null(await inner.Exact.FindAsync(Scope, never.Request.ExactHash));

        Clock.Advance(TimeSpan.FromSeconds(61));
        var expired = await inner.ListExpiredClaimsAsync(Scope, Clock.GetUtcNow(), 10);
        Assert.Equal(2, expired.Count);
        Assert.Equal(
            described.Skip(2).Select(item => item.Id.Value).OrderBy(id => id, StringComparer.Ordinal).ToArray(),
            expired.Select(claim => claim.Id.Value).OrderBy(id => id, StringComparer.Ordinal).ToArray());
        Assert.All(expired, claim => Assert.False(string.IsNullOrEmpty(claim.LeaseToken)));
        Assert.DoesNotContain(expired, claim => claim.Id == described[0].Id || claim.Id == described[1].Id);

        store.FailOnCommitNumber = int.MaxValue;
        var retried = await AsStore(store).CommitBatchAsync(commits);
        Assert.Equal(CommitStatus.AlreadyCommitted, retried[0].Status);
        Assert.Equal(CommitStatus.AlreadyCommitted, retried[1].Status);
        Assert.Equal(CommitStatus.Committed, retried[2].Status);
        Assert.Equal(CommitStatus.Committed, retried[3].Status);
        foreach (var item in described)
        {
            Assert.Equal(item.Id, await inner.Exact.FindAsync(Scope, item.Request.ExactHash));
        }

        Assert.Empty(await inner.ListExpiredClaimsAsync(Scope, Clock.GetUtcNow(), 10));
    }

    [SkippableFact]
    public async Task Batch_and_single_call_workers_racing_leave_one_committed_chunk_per_hash()
    {
        for (var seed = 1; seed <= 5; seed++)
        {
            await RaceAsync(seed);
        }
    }

    [SkippableFact]
    public async Task The_ingestor_commits_written_chunks_in_one_batch_call_and_new_chunks_are_claimed_together()
    {
        var inner = NewStore();
        var store = new CountingStore(inner);
        var ingestor = Ingestor(store, Options());
        var result = await ingestor.IngestAsync(Request("m1", Paragraph(1), Paragraph(99)));

        Assert.Equal(2, result.Embedded);
        Assert.True(result.IsComplete);
        Assert.Equal(1, store.ClaimBatches);
        Assert.Equal(2, store.LargestClaimBatch);
        Assert.Equal(1, store.CommitBatches);
        Assert.Equal(2, store.LargestCommitBatch);
        Assert.Equal(1, store.BandLookups);
        Assert.Equal(2, store.LargestBandLookup);
    }

    private async Task RaceAsync(int seed)
    {
        var label = "seed " + seed;
        var store = NewStore();
        var near = Paragraph(33, 300);
        var edited = Edited(near, 100);
        var unrelated = new[] { Paragraph(1), Paragraph(99), Paragraph(50), Paragraph(150) };
        var random = new Random(seed);
        var gate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var tasks = new List<Task>();
        for (var i = 0; i < 6; i++)
        {
            var mine = new List<string> { near, edited, unrelated[random.Next(unrelated.Length)], unrelated[(i + seed) % unrelated.Length] };
            var useBatch = i % 2 == 0;
            var holder = (useBatch ? "batch-" : "single-") + i.ToString();
            tasks.Add(Task.Run(async () =>
            {
                await gate.Task.WaitAsync(TimeSpan.FromSeconds(30));
                if (useBatch)
                {
                    await RunBatchAsync(store, holder, mine, label);
                }
                else
                {
                    await RunSingleAsync(store, holder, mine, label);
                }
            }));
        }

        gate.SetResult();
        await Task.WhenAll(tasks);
        await WritePathInvariant.CheckAsync(store, Scope, Rows(near, edited, unrelated), Clock.GetUtcNow().AddHours(1), label);

        await RunBatchAsync(store, "batch-retry", new[] { near, edited }.Concat(unrelated).ToList(), label);
        await RunSingleAsync(store, "single-retry", new[] { near, edited }.Concat(unrelated).ToList(), label);
        await WritePathInvariant.CheckAsync(store, Scope, Rows(near, edited, unrelated), Clock.GetUtcNow().AddHours(1), label + " retry");
    }

    private IReadOnlyList<WritePathInvariant.Row> Rows(string near, string edited, IReadOnlyList<string> unrelated)
    {
        var rows = new List<WritePathInvariant.Row>
        {
            Row(near, true),
            Row(edited, true),
        };
        rows.AddRange(unrelated.Select(text => Row(text, false)));
        return rows;
    }

    private WritePathInvariant.Row Row(string text, bool nearCluster)
    {
        var item = Describe(text, "row");
        return new WritePathInvariant.Row(item.Id, item.Fingerprint, nearCluster);
    }

    private async Task RunBatchAsync(IFingerprintStore store, string holder, IReadOnlyList<string> texts, string label)
    {
        var items = texts.Select(text => Describe(text, holder)).ToList();
        var claimed = await store.ClaimBatchAsync(items.Select(item => item.Request).ToList());
        var commits = new List<CommitRequest>();
        for (var i = 0; i < items.Count; i++)
        {
            if (claimed[i].Won)
            {
                commits.Add(ToCommit(items[i].Request, claimed[i], items[i].Fingerprint, true));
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
            throw new InvalidOperationException(label + " commit batch stopped after " + ex.Completed.Count, ex);
        }
    }

    private async Task RunSingleAsync(IFingerprintStore store, string holder, IReadOnlyList<string> texts, string label)
    {
        foreach (var text in texts)
        {
            var item = Describe(text, holder);
            var claimed = await store.ClaimAsync(item.Request);
            if (!claimed.Won)
            {
                continue;
            }

            var committed = await store.CommitAsync(ToCommit(item.Request, claimed, item.Fingerprint, true));
            Assert.True(
                committed.Status is CommitStatus.Committed or CommitStatus.AlreadyCommitted or CommitStatus.NearDuplicate,
                label + " " + committed.Status);
        }
    }

    private async Task Hold(IFingerprintStore store, string text, string holder, int lease)
    {
        var pipeline = RechunkPipeline.CreateBuilder()
            .UseSimHash().UseMinHash()
            .UseFingerprintStore(store)
            .Build();
        await pipeline.DeduplicateAsync(Scope, new[] { new ChunkInput(0, text) }, new DedupClaimOptions(holder, TimeSpan.FromSeconds(lease)));
    }

    private ChunkIngestor Ingestor(IFingerprintStore store, RechunkOptions options)
    {
        var pipeline = RechunkPipeline.CreateBuilder()
            .UseSimHash().UseMinHash()
            .UseFingerprintStore(store)
            .Configure(o =>
            {
                o.Pii.Enabled = options.Pii.Enabled;
                o.Pii.DefaultPolicy = options.Pii.DefaultPolicy;
                foreach (var policy in options.Pii.Policies)
                {
                    o.Pii.Set(policy.Key, policy.Value);
                }

                o.Failures.MaxAttempts = options.Failures.MaxAttempts;
                o.Failures.RetryDelay = TimeSpan.Zero;
                o.Store.AutoRenewLeases = false;
            })
            .Build();
        return new ChunkIngestor(pipeline, new ScriptedEmbedder(), new RecordingSink(), new InMemoryDeadLetterStore(), time: Clock);
    }

    // The batch methods are default interface methods, so a wrapper has to be seen as the interface.
    private static IFingerprintStore AsStore(IFingerprintStore store) => store;

    private static IngestRequest Request(string holder, params string[] texts) =>
        new(Scope, new DocumentId("doc-1"), texts.Select((text, i) => new ChunkInput(i, text)).ToList(), holder);

    private static void AssertSameBands(IReadOnlyList<BandLookup> batch, IReadOnlyList<BandLookup> single)
    {
        Assert.Equal(single.Count, batch.Count);
        for (var i = 0; i < single.Count; i++)
        {
            AssertSameMatches(batch[i].SimHash, single[i].SimHash);
            AssertSameMatches(batch[i].MinHash, single[i].MinHash);
        }
    }

    private static void AssertSameMatches(IReadOnlyList<NearDuplicateMatch> batch, IReadOnlyList<NearDuplicateMatch> single)
    {
        Assert.Equal(single.Count, batch.Count);
        for (var i = 0; i < single.Count; i++)
        {
            Assert.Equal(single[i].Existing, batch[i].Existing);
            Assert.Equal(single[i].Stage, batch[i].Stage);
            Assert.Equal(single[i].HammingDistance, batch[i].HammingDistance);
            Assert.Equal(single[i].EstimatedJaccard, batch[i].EstimatedJaccard);
            Assert.Equal(single[i].GuardSignature, batch[i].GuardSignature);
        }
    }

    /// <summary>
    /// The rules the crash sweep and the one-winner tests already rely on, checked after a batch run.
    /// A committed hash has one owner, a near pair has one committed chunk, and a claim that is still
    /// pending once its lease is over is not left where the sweep cannot see it.
    /// </summary>
    internal static class WritePathInvariant
    {
        internal readonly record struct Row(ChunkId Id, ChunkFingerprint Fingerprint, bool NearCluster);

        public static async Task CheckAsync(
            IFingerprintStore store, string scope, IReadOnlyList<Row> rows, DateTimeOffset afterLease, string label)
        {
            var nearCommitted = 0;
            foreach (var row in rows)
            {
                var owner = await store.Exact.FindAsync(scope, row.Fingerprint.ExactHash);
                if (owner is null)
                {
                    continue;
                }

                Assert.True(owner == row.Id, label + " owner " + owner.Value);
                if (row.NearCluster)
                {
                    nearCommitted++;
                }
            }

            Assert.True(nearCommitted == 1, label + " near committed " + nearCommitted);
            var expired = await store.ListExpiredClaimsAsync(scope, afterLease, 50);
            Assert.True(expired.Count == 0, label + " left " + expired.Count + " claims the sweep would still see");
            foreach (var row in rows.Where(row => !row.NearCluster))
            {
                var owner = await store.Exact.FindAsync(scope, row.Fingerprint.ExactHash);
                Assert.True(owner == row.Id, label + " missing " + row.Id.Value);
            }
        }
    }

    private sealed class FaultingStore(IFingerprintStore inner) : IFingerprintStore
    {
        private int _claims;
        private int _commits;

        public int FailOnClaimNumber { get; set; } = int.MaxValue;

        public int FailOnCommitNumber { get; set; } = int.MaxValue;

        public IExactHashIndex Exact => inner.Exact;

        public INearDuplicateIndex SimHash => inner.SimHash;

        public IMinHashIndex MinHash => inner.MinHash;

        public ValueTask<ClaimResult> ClaimAsync(ClaimRequest request, CancellationToken ct = default)
        {
            if (Interlocked.Increment(ref _claims) == FailOnClaimNumber)
            {
                throw new IOException("the store stopped");
            }

            return inner.ClaimAsync(request, ct);
        }

        public ValueTask<bool> TryRenewLeaseAsync(RenewLeaseRequest request, CancellationToken ct = default) =>
            inner.TryRenewLeaseAsync(request, ct);

        public ValueTask<CommitResult> CommitAsync(CommitRequest request, CancellationToken ct = default)
        {
            if (Interlocked.Increment(ref _commits) == FailOnCommitNumber)
            {
                throw new IOException("the store stopped");
            }

            return inner.CommitAsync(request, ct);
        }

        public ValueTask<bool> ReleaseAsync(ReleaseRequest request, CancellationToken ct = default) =>
            inner.ReleaseAsync(request, ct);

        public ValueTask<int> ForgetAsync(
            string scope, ChunkId owner, IReadOnlyList<ReadOnlyMemory<byte>> exactHashes, CancellationToken ct = default) =>
            inner.ForgetAsync(scope, owner, exactHashes, ct);

        public ValueTask<int> ForgetExactAsync(
            string scope, ChunkId owner, IReadOnlyList<ReadOnlyMemory<byte>> exactHashes, CancellationToken ct = default) =>
            inner.ForgetExactAsync(scope, owner, exactHashes, ct);

        public ValueTask<IReadOnlyList<byte[]>> ListOwnedHashesAsync(string scope, ChunkId owner, CancellationToken ct = default) =>
            inner.ListOwnedHashesAsync(scope, owner, ct);

        public ValueTask<byte[]?> FindHashByTextIdAsync(string scope, ChunkId textId, CancellationToken ct = default) =>
            inner.FindHashByTextIdAsync(scope, textId, ct);

        public ValueTask<IReadOnlyList<ExpiredClaim>> ListExpiredClaimsAsync(
            string? scope, DateTimeOffset now, int take, CancellationToken ct = default) =>
            inner.ListExpiredClaimsAsync(scope, now, take, ct);

        public ValueTask<bool> RemoveExpiredClaimAsync(ExpiredClaim claim, DateTimeOffset now, CancellationToken ct = default) =>
            inner.RemoveExpiredClaimAsync(claim, now, ct);
    }

    private sealed class CountingStore(IFingerprintStore inner) : IFingerprintStore
    {
        public int ClaimBatches;
        public int CommitBatches;
        public int BandLookups;
        public int LargestClaimBatch;
        public int LargestCommitBatch;
        public int LargestBandLookup;

        public IExactHashIndex Exact => inner.Exact;

        public INearDuplicateIndex SimHash => inner.SimHash;

        public IMinHashIndex MinHash => inner.MinHash;

        public ValueTask<ClaimResult> ClaimAsync(ClaimRequest request, CancellationToken ct = default) =>
            inner.ClaimAsync(request, ct);

        public ValueTask<IReadOnlyList<ClaimResult>> ClaimBatchAsync(IReadOnlyList<ClaimRequest> requests, CancellationToken ct = default)
        {
            ClaimBatches++;
            LargestClaimBatch = Math.Max(LargestClaimBatch, requests.Count);
            return inner.ClaimBatchAsync(requests, ct);
        }

        public ValueTask<bool> TryRenewLeaseAsync(RenewLeaseRequest request, CancellationToken ct = default) =>
            inner.TryRenewLeaseAsync(request, ct);

        public ValueTask<CommitResult> CommitAsync(CommitRequest request, CancellationToken ct = default) =>
            inner.CommitAsync(request, ct);

        public ValueTask<IReadOnlyList<CommitResult>> CommitBatchAsync(IReadOnlyList<CommitRequest> requests, CancellationToken ct = default)
        {
            CommitBatches++;
            LargestCommitBatch = Math.Max(LargestCommitBatch, requests.Count);
            return inner.CommitBatchAsync(requests, ct);
        }

        public ValueTask<IReadOnlyList<BandLookup>> LookupBandsBatchAsync(
            string scope, IReadOnlyList<ChunkFingerprint> fingerprints, CancellationToken ct = default)
        {
            BandLookups++;
            LargestBandLookup = Math.Max(LargestBandLookup, fingerprints.Count);
            return inner.LookupBandsBatchAsync(scope, fingerprints, ct);
        }

        public ValueTask<bool> ReleaseAsync(ReleaseRequest request, CancellationToken ct = default) =>
            inner.ReleaseAsync(request, ct);

        public ValueTask<int> ForgetAsync(
            string scope, ChunkId owner, IReadOnlyList<ReadOnlyMemory<byte>> exactHashes, CancellationToken ct = default) =>
            inner.ForgetAsync(scope, owner, exactHashes, ct);

        public ValueTask<int> ForgetExactAsync(
            string scope, ChunkId owner, IReadOnlyList<ReadOnlyMemory<byte>> exactHashes, CancellationToken ct = default) =>
            inner.ForgetExactAsync(scope, owner, exactHashes, ct);

        public ValueTask<IReadOnlyList<byte[]>> ListOwnedHashesAsync(string scope, ChunkId owner, CancellationToken ct = default) =>
            inner.ListOwnedHashesAsync(scope, owner, ct);

        public ValueTask<byte[]?> FindHashByTextIdAsync(string scope, ChunkId textId, CancellationToken ct = default) =>
            inner.FindHashByTextIdAsync(scope, textId, ct);

        public ValueTask<IReadOnlyList<ExpiredClaim>> ListExpiredClaimsAsync(
            string? scope, DateTimeOffset now, int take, CancellationToken ct = default) =>
            inner.ListExpiredClaimsAsync(scope, now, take, ct);

        public ValueTask<bool> RemoveExpiredClaimAsync(ExpiredClaim claim, DateTimeOffset now, CancellationToken ct = default) =>
            inner.RemoveExpiredClaimAsync(claim, now, ct);
    }
}
