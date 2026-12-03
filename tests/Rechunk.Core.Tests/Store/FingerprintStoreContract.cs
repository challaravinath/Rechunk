using System.Security.Cryptography;
using System.Text;

namespace Rechunk.Core.Tests.Store;

/// <summary>
/// What every fingerprint store has to do, whatever it keeps its data in. The in memory store, the SQLite backend and
/// the Redis backend each get a subclass that only says how to build one. Create can be called more than once in a
/// test, and what comes back has to see the same data, like two workers that use the same database.
/// </summary>
public abstract class FingerprintStoreContract : IDisposable
{
    protected readonly ManualTimeProvider Clock = new();
    protected const string Scope = "tenant-a";

    protected abstract IFingerprintStore Create(RechunkOptions options, TimeProvider time);

    public virtual void Dispose()
    {
    }

    private IFingerprintStore Store(RechunkOptions? options = null) => Create(options ?? Options(), Clock);

    private static RechunkOptions Options()
    {
        var options = new RechunkOptions();
        options.SimHash.Enabled = true;
        options.MinHash.Enabled = true;
        return options;
    }

    private static byte[] Hash(string text) => SHA256.HashData(Encoding.UTF8.GetBytes(text));

    private static ClaimRequest Claim(string text, string holder, string scope = Scope, int lease = 60) =>
        new(scope, new ChunkId("id-" + text), Hash(text), holder, TimeSpan.FromSeconds(lease));

    private static CommitRequest Commit(ClaimRequest claim, ChunkId? alias = null) =>
        new(claim.Scope, claim.Id, claim.ExactHash, claim.Holder, alias);

    private static CommitRequest CommitToken(ClaimRequest claim, string? token) =>
        new(claim.Scope, claim.Id, claim.ExactHash, claim.Holder) { LeaseToken = token };

    private static ReleaseRequest Release(ClaimRequest claim, string? token = null) =>
        new(claim.Scope, claim.Id, claim.ExactHash, claim.Holder) { LeaseToken = token };

    private static RenewLeaseRequest Renew(ClaimRequest claim, string token, int lease = 60) =>
        new(claim.Scope, claim.Id, claim.ExactHash, claim.Holder, token, TimeSpan.FromSeconds(lease));

    // ---- claim and commit lifecycle ----

    [SkippableFact]
    public async Task A_new_hash_is_claimed()
    {
        var result = await Store().ClaimAsync(Claim("a", "w1"));

        Assert.Equal(ClaimStatus.Claimed, result.Status);
        Assert.True(result.Won);
        Assert.Equal(new ChunkId("id-a"), result.Owner);
        Assert.Equal(Clock.GetUtcNow().AddSeconds(60), result.LeaseUntil);
    }

    [SkippableFact]
    public async Task A_pending_claim_is_not_seen_by_the_exact_index()
    {
        var store = Store();
        var claim = Claim("a", "w1");
        await store.ClaimAsync(claim);

        Assert.Null(await store.Exact.FindAsync(Scope, claim.ExactHash));
    }

    [SkippableFact]
    public async Task A_committed_hash_is_found_by_the_exact_index()
    {
        var store = Store();
        var claim = Claim("a", "w1");
        await store.ClaimAsync(claim);

        Assert.Equal(CommitStatus.Committed, (await store.CommitAsync(Commit(claim))).Status);
        Assert.Equal(claim.Id, await store.Exact.FindAsync(Scope, claim.ExactHash));
    }

    [SkippableFact]
    public async Task The_same_holder_asking_again_keeps_the_claim_and_extends_the_lease()
    {
        var store = Store();
        var first = await store.ClaimAsync(Claim("a", "w1", lease: 60));
        Clock.Advance(TimeSpan.FromSeconds(30));
        var again = await store.ClaimAsync(Claim("a", "w1", lease: 60));

        Assert.Equal(ClaimStatus.Renewed, again.Status);
        Assert.True(again.Won);
        Assert.Equal(first.LeaseUntil!.Value.AddSeconds(30), again.LeaseUntil);
        Assert.False(string.IsNullOrEmpty(first.LeaseToken));
        Assert.Equal(first.LeaseToken, again.LeaseToken);
    }

    [SkippableFact]
    public async Task Another_holder_is_told_the_chunk_is_in_flight_until_the_lease_ends()
    {
        var store = Store();
        var first = await store.ClaimAsync(Claim("a", "w1", lease: 60));

        var second = await store.ClaimAsync(Claim("a", "w2"));

        Assert.Equal(ClaimStatus.InFlight, second.Status);
        Assert.False(second.Won);
        Assert.Equal(new ChunkId("id-a"), second.Owner);
        Assert.Equal(first.LeaseUntil, second.LeaseUntil);
    }

    [SkippableFact]
    public async Task After_the_lease_ends_another_holder_takes_over_and_the_first_can_no_longer_commit()
    {
        var store = Store();
        await store.ClaimAsync(Claim("a", "w1", lease: 60));
        Clock.Advance(TimeSpan.FromSeconds(61));

        var taken = await store.ClaimAsync(Claim("a", "w2"));
        Assert.Equal(ClaimStatus.TakenOver, taken.Status);
        Assert.True(taken.Won);

        Assert.Equal(CommitStatus.NotHeld, (await store.CommitAsync(Commit(Claim("a", "w1")))).Status);
        Assert.Equal(CommitStatus.Committed, (await store.CommitAsync(Commit(Claim("a", "w2")))).Status);
    }

    [SkippableFact]
    public async Task An_expired_lease_that_nobody_took_over_can_still_be_committed()
    {
        var store = Store();
        await store.ClaimAsync(Claim("a", "w1", lease: 60));
        Clock.Advance(TimeSpan.FromMinutes(10));

        Assert.Equal(CommitStatus.Committed, (await store.CommitAsync(Commit(Claim("a", "w1")))).Status);
    }

    [SkippableFact]
    public async Task Claiming_a_committed_hash_says_who_owns_it()
    {
        var store = Store();
        var claim = Claim("a", "w1");
        await store.ClaimAsync(claim);
        await store.CommitAsync(Commit(claim));

        var late = await store.ClaimAsync(Claim("a", "w2"));

        Assert.Equal(ClaimStatus.AlreadyCommitted, late.Status);
        Assert.False(late.Won);
        Assert.Equal(claim.Id, late.Owner);
    }

    [SkippableFact]
    public async Task Committing_twice_is_harmless()
    {
        var store = Store();
        var claim = Claim("a", "w1");
        await store.ClaimAsync(claim);
        await store.CommitAsync(Commit(claim));

        Assert.Equal(CommitStatus.AlreadyCommitted, (await store.CommitAsync(Commit(claim))).Status);
    }

    [SkippableFact]
    public async Task Committing_without_a_claim_or_with_the_wrong_holder_does_nothing()
    {
        var store = Store();
        Assert.Equal(CommitStatus.NotHeld, (await store.CommitAsync(Commit(Claim("a", "w1")))).Status);

        await store.ClaimAsync(Claim("a", "w1"));
        Assert.Equal(CommitStatus.NotHeld, (await store.CommitAsync(Commit(Claim("a", "w2")))).Status);
        Assert.Null(await store.Exact.FindAsync(Scope, Hash("a")));
    }

    [SkippableFact]
    public async Task Releasing_drops_a_pending_claim_so_the_next_try_wins()
    {
        var store = Store();
        var claim = Claim("a", "w1");
        await store.ClaimAsync(claim);

        Assert.True(await store.ReleaseAsync(new ReleaseRequest(Scope, claim.Id, claim.ExactHash, "w1")));
        Assert.Null(await store.Exact.FindAsync(Scope, claim.ExactHash));

        var next = await store.ClaimAsync(Claim("a", "w2"));
        Assert.Equal(ClaimStatus.Claimed, next.Status);
    }

    [SkippableFact]
    public async Task Releasing_somebody_elses_claim_or_a_committed_one_does_nothing()
    {
        var store = Store();
        var claim = Claim("a", "w1");
        await store.ClaimAsync(claim);

        Assert.False(await store.ReleaseAsync(new ReleaseRequest(Scope, claim.Id, claim.ExactHash, "w2")));
        Assert.Equal(ClaimStatus.InFlight, (await store.ClaimAsync(Claim("a", "w2"))).Status);

        await store.CommitAsync(Commit(claim));
        Assert.False(await store.ReleaseAsync(new ReleaseRequest(Scope, claim.Id, claim.ExactHash, "w1")));
        Assert.Equal(claim.Id, await store.Exact.FindAsync(Scope, claim.ExactHash));
    }

    [SkippableFact]
    public async Task Renewing_a_lease_extends_it_past_the_original_expiry_and_blocks_the_other_holder()
    {
        var store = Store();
        var claim = Claim("a", "w1", lease: 60);
        var first = await store.ClaimAsync(claim);
        Assert.False(string.IsNullOrEmpty(first.LeaseToken));

        Clock.Advance(TimeSpan.FromSeconds(50));
        Assert.True(await store.TryRenewLeaseAsync(Renew(claim, first.LeaseToken!)));

        // t=70 is past the original end at t=60, and inside the renewed end at t=110
        Clock.Advance(TimeSpan.FromSeconds(20));
        var blocked = await store.ClaimAsync(Claim("a", "w2"));

        Assert.Equal(ClaimStatus.InFlight, blocked.Status);
        Assert.Equal(first.LeaseUntil!.Value.AddSeconds(50), blocked.LeaseUntil);
    }

    [SkippableFact]
    public async Task When_renewal_stops_the_other_holder_takes_over_with_a_new_token()
    {
        var store = Store();
        var claim = Claim("a", "w1", lease: 60);
        var first = await store.ClaimAsync(claim);
        Clock.Advance(TimeSpan.FromSeconds(30));
        Assert.True(await store.TryRenewLeaseAsync(Renew(claim, first.LeaseToken!, 60)));

        Clock.Advance(TimeSpan.FromSeconds(61));
        var taken = await store.ClaimAsync(Claim("a", "w2", lease: 60));

        Assert.Equal(ClaimStatus.TakenOver, taken.Status);
        Assert.False(string.IsNullOrEmpty(taken.LeaseToken));
        Assert.NotEqual(first.LeaseToken, taken.LeaseToken);
    }

    [SkippableFact]
    public async Task A_stale_token_cannot_renew_commit_or_release()
    {
        var store = Store();
        var a = Claim("a", "w1", lease: 60);
        var first = await store.ClaimAsync(a);
        Clock.Advance(TimeSpan.FromSeconds(61));
        var b = Claim("a", "w2", lease: 60);
        var taken = await store.ClaimAsync(b);
        Assert.Equal(ClaimStatus.TakenOver, taken.Status);

        Assert.False(await store.TryRenewLeaseAsync(Renew(a, first.LeaseToken!)));
        Assert.Equal(CommitStatus.NotHeld, (await store.CommitAsync(CommitToken(a, first.LeaseToken))).Status);
        Assert.False(await store.ReleaseAsync(Release(a, first.LeaseToken)));
        Assert.Equal(CommitStatus.NotHeld, (await store.CommitAsync(CommitToken(b, first.LeaseToken))).Status);
        Assert.False(await store.ReleaseAsync(Release(b, first.LeaseToken)));

        var still = await store.ClaimAsync(Claim("a", "w3"));
        Assert.Equal(ClaimStatus.InFlight, still.Status);
        Assert.Equal(taken.LeaseUntil, still.LeaseUntil);

        Assert.Equal(CommitStatus.Committed, (await store.CommitAsync(CommitToken(b, taken.LeaseToken))).Status);
        Assert.Equal(b.Id, await store.Exact.FindAsync(Scope, b.ExactHash));
        Assert.False(await store.ReleaseAsync(Release(a, first.LeaseToken)));
        Assert.Equal(b.Id, await store.Exact.FindAsync(Scope, b.ExactHash));
    }

    [SkippableFact]
    public async Task A_wrong_token_cannot_commit_or_release_a_claim_the_holder_still_has()
    {
        var store = Store();
        var claim = Claim("a", "w1");
        var first = await store.ClaimAsync(claim);

        Assert.False(await store.TryRenewLeaseAsync(Renew(claim, "not-the-token")));
        Assert.Equal(CommitStatus.NotHeld, (await store.CommitAsync(CommitToken(claim, "not-the-token"))).Status);
        Assert.False(await store.ReleaseAsync(Release(claim, "not-the-token")));
        Assert.Equal(ClaimStatus.InFlight, (await store.ClaimAsync(Claim("a", "w2"))).Status);

        Assert.Equal(CommitStatus.Committed, (await store.CommitAsync(CommitToken(claim, first.LeaseToken))).Status);
        Assert.False(await store.TryRenewLeaseAsync(Renew(claim, first.LeaseToken!)));
    }

    [SkippableFact]
    public async Task A_released_claim_cannot_be_renewed()
    {
        var store = Store();
        var claim = Claim("a", "w1");
        var first = await store.ClaimAsync(claim);

        Assert.True(await store.ReleaseAsync(Release(claim, first.LeaseToken)));
        Assert.False(await store.TryRenewLeaseAsync(Renew(claim, first.LeaseToken!)));
        Assert.Equal(ClaimStatus.Claimed, (await store.ClaimAsync(Claim("a", "w2"))).Status);
    }

    [SkippableFact]
    public async Task A_lease_that_has_run_out_can_still_be_renewed_until_someone_else_takes_it()
    {
        var store = Store();
        var claim = Claim("a", "w1", lease: 60);
        var first = await store.ClaimAsync(claim);
        Clock.Advance(TimeSpan.FromSeconds(90));

        Assert.True(await store.TryRenewLeaseAsync(Renew(claim, first.LeaseToken!, 60)));
        Assert.Equal(ClaimStatus.InFlight, (await store.ClaimAsync(Claim("a", "w2"))).Status);
    }

    [SkippableFact]
    public async Task A_chunk_committed_as_an_alias_resolves_to_the_chunk_it_stands_for()
    {
        var store = Store();
        var claim = Claim("b", "w1");
        await store.ClaimAsync(claim);
        var canonical = new ChunkId("id-a");

        await store.CommitAsync(Commit(claim, canonical));

        Assert.Equal(canonical, await store.Exact.FindAsync(Scope, claim.ExactHash));
        Assert.Equal(canonical, (await store.ClaimAsync(Claim("b", "w2"))).Owner);
    }

    [SkippableFact]
    public async Task The_exact_index_can_remove_a_hash()
    {
        var store = Store();
        var claim = Claim("a", "w1");
        await store.ClaimAsync(claim);
        await store.CommitAsync(Commit(claim));

        Assert.True(await store.Exact.RemoveAsync(Scope, claim.ExactHash));
        Assert.Null(await store.Exact.FindAsync(Scope, claim.ExactHash));
        Assert.False(await store.Exact.RemoveAsync(Scope, claim.ExactHash));
        Assert.Equal(ClaimStatus.Claimed, (await store.ClaimAsync(Claim("a", "w2"))).Status);
    }

    [SkippableFact]
    public async Task Scopes_do_not_see_each_other()
    {
        var store = Store();
        var a = Claim("a", "w1", "tenant-a");
        var b = Claim("a", "w2", "tenant-b");

        Assert.Equal(ClaimStatus.Claimed, (await store.ClaimAsync(a)).Status);
        Assert.Equal(ClaimStatus.Claimed, (await store.ClaimAsync(b)).Status);
        await store.CommitAsync(Commit(a));

        Assert.NotNull(await store.Exact.FindAsync("tenant-a", a.ExactHash));
        Assert.Null(await store.Exact.FindAsync("tenant-b", a.ExactHash));
    }

    [SkippableFact]
    public async Task A_scope_with_braces_and_odd_characters_works_and_stays_separate()
    {
        var store = Store();
        var odd = Claim("a", "w1", "t{1}%x:y");
        var plain = Claim("a", "w1", "t");
        await store.ClaimAsync(odd);
        await store.CommitAsync(Commit(odd));

        Assert.NotNull(await store.Exact.FindAsync("t{1}%x:y", odd.ExactHash));
        Assert.Null(await store.Exact.FindAsync("t", plain.ExactHash));
    }

    [SkippableFact]
    public async Task A_second_store_on_the_same_data_sees_the_same_claims()
    {
        var one = Store();
        var two = Store();
        var claim = Claim("a", "w1");

        await one.ClaimAsync(claim);
        Assert.Equal(ClaimStatus.InFlight, (await two.ClaimAsync(Claim("a", "w2"))).Status);

        await one.CommitAsync(Commit(claim));
        Assert.Equal(claim.Id, await two.Exact.FindAsync(Scope, claim.ExactHash));
    }

    // ---- near duplicates through the pipeline ----

    private static readonly string[] Long = TestText.Words(33, 300);

    private static readonly string[] Medium = TestText.Words(34, 150);

    private static readonly int[] ThreeEdits = { 20, 70, 120 };

    private static string Text(string[] words) => string.Join(' ', words);

    private static string Edited(string[] words, int position) => EditedMany(words, position);

    private static string Swap(string[] words, int position, string replacement)
    {
        var copy = (string[])words.Clone();
        copy[position] = replacement;
        return string.Join(' ', copy);
    }

    private static string EditedMany(string[] words, params int[] positions)
    {
        var copy = (string[])words.Clone();
        foreach (var position in positions)
        {
            copy[position] = "zq" + new string(position.ToString().Select(c => (char)('a' + c - '0')).ToArray());
        }

        return string.Join(' ', copy);
    }

    private static RechunkPipeline Worker(IFingerprintStore store, DuplicatePolicy policy = DuplicatePolicy.Skip) =>
        RechunkPipeline.CreateBuilder().UseSimHash().UseMinHash().OnDuplicate(policy).UseFingerprintStore(store).Build();

    private static IReadOnlyList<ChunkInput> Chunks(params string[] texts) => texts.Select((t, i) => new ChunkInput(i, t)).ToList();

    private static async Task CommitAll(IFingerprintStore store, DedupReport report)
    {
        foreach (var claim in report.Claims)
        {
            await store.CommitAsync(claim.ToCommit());
        }
    }

    [SkippableFact]
    public async Task A_second_worker_sees_a_committed_chunk_as_an_exact_duplicate()
    {
        var one = Store();
        var two = Store();

        var first = await Worker(one).DeduplicateAsync(Scope, Chunks(Text(Long)), new DedupClaimOptions("m1"));
        Assert.Equal(DedupOutcome.Unique, first.Decisions[0].Outcome);
        await CommitAll(one, first);

        var second = await Worker(two).DeduplicateAsync(Scope, Chunks("  " + Text(Long).Replace(" ", "  ")), new DedupClaimOptions("m2"));
        Assert.Equal(DedupOutcome.Duplicate, second.Decisions[0].Outcome);
        Assert.Equal(MatchStage.Exact, second.Decisions[0].Stage);
        Assert.Equal(first.Decisions[0].Id, second.Decisions[0].DuplicateOf);
    }

    [SkippableFact]
    public async Task A_second_worker_does_not_embed_a_chunk_that_is_pending_elsewhere()
    {
        var one = Store();
        var two = Store();

        var first = await Worker(one).DeduplicateAsync(Scope, Chunks(Text(Long)), new DedupClaimOptions("m1"));
        var second = await Worker(two).DeduplicateAsync(Scope, Chunks(Text(Long)), new DedupClaimOptions("m2"));

        Assert.Single(first.Claims);
        Assert.Equal(DedupOutcome.InFlight, second.Decisions[0].Outcome);
        Assert.Empty(second.Claims);
        Assert.Equal(1, second.InFlightCount);
    }

    [SkippableFact]
    public async Task A_near_duplicate_is_found_by_SimHash_and_MinHash_once_the_first_chunk_is_committed()
    {
        var one = Store();
        var two = Store();

        var first = await Worker(one).DeduplicateAsync(Scope, Chunks(Text(Long)), new DedupClaimOptions("m1"));
        await CommitAll(one, first);

        var second = await Worker(two).DeduplicateAsync(Scope, Chunks(Edited(Long, 100)), new DedupClaimOptions("m2"));

        var decision = second.Decisions[0];
        Assert.Equal(DedupOutcome.Duplicate, decision.Outcome);
        Assert.Equal(MatchStage.SimHash, decision.Stage);
        Assert.Equal(first.Decisions[0].Id, decision.DuplicateOf);
        Assert.NotNull(decision.EstimatedJaccard);
    }

    [SkippableFact]
    public async Task A_near_duplicate_is_not_matched_while_the_first_chunk_is_still_pending()
    {
        var one = Store();
        var two = Store();

        await Worker(one).DeduplicateAsync(Scope, Chunks(Text(Long)), new DedupClaimOptions("m1"));
        var second = await Worker(two).DeduplicateAsync(Scope, Chunks(Edited(Long, 100)), new DedupClaimOptions("m2"));

        Assert.Equal(DedupOutcome.Unique, second.Decisions[0].Outcome);
        Assert.Single(second.Claims);
    }

    [SkippableFact]
    public async Task A_released_chunk_leaves_nothing_behind_in_any_index()
    {
        var one = Store();
        var two = Store();

        var first = await Worker(one).DeduplicateAsync(Scope, Chunks(Text(Long)), new DedupClaimOptions("m1"));
        foreach (var claim in first.Claims)
        {
            await one.ReleaseAsync(claim.ToRelease());
        }

        var again = await Worker(two).DeduplicateAsync(Scope, Chunks(Text(Long), Edited(Long, 100)), new DedupClaimOptions("m2"));

        // the first text is new again, the edited one is only close to it inside this batch
        Assert.Equal(DedupOutcome.Unique, again.Decisions[0].Outcome);
        Assert.Equal(MatchStage.SimHash, again.Decisions[1].Stage);
        Assert.Equal(again.Decisions[0].Id, again.Decisions[1].DuplicateOf);
    }

    [SkippableFact]
    public async Task Committing_again_after_a_half_finished_commit_repairs_the_near_indexes()
    {
        var one = Store();
        var two = Store();

        var first = await Worker(one).DeduplicateAsync(Scope, Chunks(Text(Long)), new DedupClaimOptions("m1"));
        var claim = first.Claims.Single();

        // the hash row is final but the near entries were never written, as after a crash in the middle of a commit
        await one.CommitAsync(new CommitRequest(claim.Scope, claim.Id, claim.ExactHash, claim.Holder));
        var before = await Worker(two).DeduplicateAsync(Scope, Chunks(Edited(Long, 100)), new DedupClaimOptions("m2"));
        Assert.Equal(DedupOutcome.Unique, before.Decisions[0].Outcome);
        await two.ReleaseAsync(before.Claims.Single().ToRelease());

        Assert.Equal(CommitStatus.AlreadyCommitted, (await one.CommitAsync(claim.ToCommit())).Status);

        var after = await Worker(two).DeduplicateAsync(Scope, Chunks(Edited(Long, 100)), new DedupClaimOptions("m3"));
        Assert.Equal(DedupOutcome.Duplicate, after.Decisions[0].Outcome);
        Assert.Equal(claim.Id, after.Decisions[0].DuplicateOf);
    }

    [SkippableFact]
    public async Task Near_duplicates_of_other_scopes_are_not_matched()
    {
        var store = Store();
        var worker = Worker(store);

        var first = await worker.DeduplicateAsync("tenant-a", Chunks(Text(Long)), new DedupClaimOptions("m1"));
        await CommitAll(store, first);

        var other = await worker.DeduplicateAsync("tenant-b", Chunks(Edited(Long, 100)), new DedupClaimOptions("m2"));
        Assert.Equal(DedupOutcome.Unique, other.Decisions[0].Outcome);
    }

    [SkippableFact]
    public async Task A_near_duplicate_in_the_same_batch_waits_for_the_first_chunk_and_is_committed_with_it()
    {
        var store = Store();
        var worker = Worker(store);

        var report = await worker.DeduplicateAsync(Scope, Chunks(Text(Long), Edited(Long, 100)), new DedupClaimOptions("m1"));

        Assert.Equal(DedupOutcome.Unique, report.Decisions[0].Outcome);
        Assert.Equal(DedupOutcome.Duplicate, report.Decisions[1].Outcome);
        var alias = report.Decisions[1].Claim!;
        Assert.Equal(report.Decisions[0].Id, alias.AliasOf);

        // the alias is pending until the real chunk is, and then it points at it
        Assert.Null(await store.Exact.FindAsync(Scope, alias.ExactHash));
        await CommitAll(store, report);
        Assert.Equal(report.Decisions[0].Id, await store.Exact.FindAsync(Scope, alias.ExactHash));
    }

    [SkippableFact]
    public async Task The_same_text_twice_in_a_batch_is_embedded_once()
    {
        var store = Store();

        var report = await Worker(store).DeduplicateAsync(Scope, Chunks(Text(Long), Text(Long)), new DedupClaimOptions("m1"));

        Assert.Equal(DedupOutcome.Unique, report.Decisions[0].Outcome);
        Assert.Equal(DedupOutcome.Duplicate, report.Decisions[1].Outcome);
        Assert.Single(report.Claims);
    }

    [SkippableFact]
    public async Task Retrying_a_batch_with_the_same_holder_gets_the_same_claims_back()
    {
        var store = Store();
        var worker = Worker(store);

        var first = await worker.DeduplicateAsync(Scope, Chunks(Text(Long)), new DedupClaimOptions("m1"));
        var retry = await worker.DeduplicateAsync(Scope, Chunks(Text(Long)), new DedupClaimOptions("m1"));

        Assert.Equal(DedupOutcome.Unique, retry.Decisions[0].Outcome);
        Assert.Equal(first.Claims.Single().Id, retry.Claims.Single().Id);
    }

    // ---- many callers at once ----

    [SkippableFact]
    public async Task Many_parallel_claimers_of_one_hash_give_exactly_one_winner()
    {
        var stores = Enumerable.Range(0, 4).Select(_ => Store()).ToArray();
        var gate = new TaskCompletionSource();

        var tasks = Enumerable.Range(0, 64).Select(i => Task.Run(async () =>
        {
            await gate.Task;
            return await stores[i % stores.Length].ClaimAsync(Claim("hot", "worker-" + i));
        })).ToArray();
        gate.SetResult();
        var results = await Task.WhenAll(tasks);

        Assert.Equal(1, results.Count(r => r.Won));
        Assert.Equal(1, results.Count(r => r.Status == ClaimStatus.Claimed));
        Assert.Equal(63, results.Count(r => r.Status == ClaimStatus.InFlight));
        Assert.All(results, r => Assert.Equal(new ChunkId("id-hot"), r.Owner));
    }

    [SkippableFact]
    public async Task Parallel_claimers_of_many_hashes_give_one_winner_for_each()
    {
        var stores = Enumerable.Range(0, 4).Select(_ => Store()).ToArray();
        var gate = new TaskCompletionSource();
        const int hashes = 20;
        const int claimersPerHash = 8;

        var tasks = Enumerable.Range(0, hashes * claimersPerHash).Select(i => Task.Run(async () =>
        {
            await gate.Task;
            var hash = i % hashes;
            var result = await stores[i % stores.Length].ClaimAsync(Claim("h" + hash, "worker-" + i));
            return (hash, result);
        })).ToArray();
        gate.SetResult();
        var results = await Task.WhenAll(tasks);

        foreach (var group in results.GroupBy(r => r.hash))
        {
            Assert.Equal(1, group.Count(r => r.result.Won));
        }
    }

    [SkippableFact]
    public async Task Parallel_workers_with_the_same_batch_claim_each_chunk_once_in_total()
    {
        var stores = Enumerable.Range(0, 4).Select(_ => Store()).ToArray();
        var texts = Enumerable.Range(0, 10).Select(i => Text(TestText.Words(500 + i, 120))).ToArray();
        var gate = new TaskCompletionSource();

        var tasks = Enumerable.Range(0, 16).Select(i => Task.Run(async () =>
        {
            await gate.Task;
            var worker = Worker(stores[i % stores.Length]);
            return await worker.DeduplicateAsync(Scope, Chunks(texts), new DedupClaimOptions("msg-" + i));
        })).ToArray();
        gate.SetResult();
        var reports = await Task.WhenAll(tasks);

        Assert.Equal(texts.Length, reports.Sum(r => r.Claims.Count()));
        var claimedIds = reports.SelectMany(r => r.Claims).Select(c => c.Id.Value).ToList();
        Assert.Equal(claimedIds.Count, claimedIds.Distinct().Count());
    }

    [SkippableFact]
    public async Task Parallel_commits_of_different_chunks_all_land_in_the_near_indexes()
    {
        var store = Store();
        var worker = Worker(store);
        var texts = Enumerable.Range(0, 12).Select(i => Text(TestText.Words(900 + i, 200))).ToArray();
        var report = await worker.DeduplicateAsync(Scope, Chunks(texts), new DedupClaimOptions("m1"));
        Assert.Equal(texts.Length, report.Claims.Count());

        await Task.WhenAll(report.Claims.Select(c => Task.Run(async () => await store.CommitAsync(c.ToCommit()))));

        var other = Worker(Store());
        var edited = texts.Select(t => t.Replace(t.Split(' ')[100], "zqa")).ToArray();
        var again = await other.DeduplicateAsync(Scope, Chunks(edited), new DedupClaimOptions("m2"));
        Assert.All(again.Decisions, d => Assert.Equal(DedupOutcome.Duplicate, d.Outcome));
    }

    // ---- the whole ingest on top of the store ----

    [SkippableFact]
    public async Task A_chunk_that_failed_to_embed_is_not_marked_as_seen()
    {
        var store = Store();
        var deadLetters = new InMemoryDeadLetterStore();
        var sink = new RecordingSink();
        var embedder = new ScriptedEmbedder { Hook = (_, _) => throw new InvalidOperationException("model is down") };
        var ingestor = Ingestor(store, embedder, sink, deadLetters);

        var failed = await ingestor.IngestAsync(Request("msg-1", Text(Long)));
        Assert.Equal(1, failed.DeadLetterCount);
        Assert.Empty(sink.StoredIds);

        embedder.Hook = null;
        var retried = await ingestor.IngestAsync(Request("msg-2", Text(Long)));

        Assert.Equal(1, retried.Embedded);
        Assert.Equal(0, retried.Duplicates);
        Assert.Single(sink.StoredIds);
    }

    [SkippableFact]
    public async Task A_chunk_that_failed_to_write_is_not_marked_as_seen_and_its_pending_claim_is_gone()
    {
        var store = Store();
        var sink = new RecordingSink { Hook = (_, _) => throw new TimeoutException("vector store timed out") };
        var ingestor = Ingestor(store, new ScriptedEmbedder(), sink, new InMemoryDeadLetterStore());

        var failed = await ingestor.IngestAsync(Request("msg-1", Text(Long)));
        Assert.Equal(DeadLetterStage.VectorWrite, failed.DeadLetters.Single().Stage);

        // nobody has to wait for a lease: the claim was released
        var claim = await store.ClaimAsync(Claim(Text(Long), "other"));
        Assert.Equal(ClaimStatus.Claimed, claim.Status);
    }

    [SkippableFact]
    public async Task Ingesting_the_same_message_twice_stores_each_chunk_once()
    {
        var store = Store();
        var sink = new RecordingSink();
        var embedder = new ScriptedEmbedder();
        var ingestor = Ingestor(store, embedder, sink, new InMemoryDeadLetterStore());

        var first = await ingestor.IngestAsync(Request("msg-1", Text(Long), Text(TestText.Words(7, 100))));
        var again = await ingestor.IngestAsync(Request("msg-1", Text(Long), Text(TestText.Words(7, 100))));

        Assert.Equal(2, first.Embedded);
        Assert.Equal(0, again.Embedded);
        Assert.Equal(2, again.Duplicates);
        Assert.Equal(2, sink.StoredIds.Count);
    }

    // ---- forgetting a chunk ----

    private static IReadOnlyList<ReadOnlyMemory<byte>> Hashes(params byte[][] hashes) => hashes.Select(h => (ReadOnlyMemory<byte>)h).ToList();

    [SkippableFact]
    public async Task Forgetting_a_chunk_removes_its_exact_row_and_the_text_can_be_claimed_again()
    {
        var store = Store();
        var claim = Claim("a", "w1");
        await store.ClaimAsync(claim);
        await store.CommitAsync(Commit(claim));

        var removed = await store.ForgetAsync(Scope, claim.Id, Hashes(claim.ExactHash.ToArray()));

        Assert.Equal(1, removed);
        Assert.Null(await store.Exact.FindAsync(Scope, claim.ExactHash));
        var again = await store.ClaimAsync(Claim("a", "w2"));
        Assert.Equal(ClaimStatus.Claimed, again.Status);
    }

    [SkippableFact]
    public async Task Forgetting_leaves_a_row_that_belongs_to_another_chunk()
    {
        var store = Store();
        var claim = Claim("a", "w1");
        await store.ClaimAsync(claim);
        await store.CommitAsync(Commit(claim));

        var removed = await store.ForgetAsync(Scope, new ChunkId("someone-else"), Hashes(claim.ExactHash.ToArray()));

        Assert.Equal(0, removed);
        Assert.Equal(claim.Id, await store.Exact.FindAsync(Scope, claim.ExactHash));
    }

    [SkippableFact]
    public async Task Forgetting_leaves_a_claim_that_is_still_pending()
    {
        var store = Store();
        var claim = Claim("a", "w1");
        await store.ClaimAsync(claim);

        var removed = await store.ForgetAsync(Scope, claim.Id, Hashes(claim.ExactHash.ToArray()));

        Assert.Equal(0, removed);
        Assert.Equal(CommitStatus.Committed, (await store.CommitAsync(Commit(claim))).Status);
    }

    [SkippableFact]
    public async Task Forgetting_removes_the_rows_of_duplicates_that_were_stored_as_aliases()
    {
        var store = Store();
        var owner = Claim("a", "w1");
        await store.ClaimAsync(owner);
        await store.CommitAsync(Commit(owner));

        var alias = Claim("b", "w2");
        await store.ClaimAsync(alias);
        await store.CommitAsync(Commit(alias, owner.Id));
        Assert.Equal(owner.Id, await store.Exact.FindAsync(Scope, alias.ExactHash));

        var removed = await store.ForgetAsync(Scope, owner.Id, Hashes(owner.ExactHash.ToArray(), alias.ExactHash.ToArray()));

        Assert.Equal(2, removed);
        Assert.Null(await store.Exact.FindAsync(Scope, owner.ExactHash));
        Assert.Null(await store.Exact.FindAsync(Scope, alias.ExactHash));
    }

    [SkippableFact]
    public async Task Forgetting_twice_does_nothing_the_second_time()
    {
        var store = Store();
        var claim = Claim("a", "w1");
        await store.ClaimAsync(claim);
        await store.CommitAsync(Commit(claim));

        Assert.Equal(1, await store.ForgetAsync(Scope, claim.Id, Hashes(claim.ExactHash.ToArray())));
        Assert.Equal(0, await store.ForgetAsync(Scope, claim.Id, Hashes(claim.ExactHash.ToArray())));
    }

    [SkippableFact]
    public async Task Forgetting_is_limited_to_its_scope()
    {
        var store = Store();
        var here = Claim("a", "w1");
        var there = Claim("a", "w1", scope: "tenant-b");
        await store.ClaimAsync(here);
        await store.CommitAsync(Commit(here));
        await store.ClaimAsync(there);
        await store.CommitAsync(Commit(there));

        await store.ForgetAsync(Scope, here.Id, Hashes(here.ExactHash.ToArray()));

        Assert.Null(await store.Exact.FindAsync(Scope, here.ExactHash));
        Assert.Equal(there.Id, await store.Exact.FindAsync("tenant-b", there.ExactHash));
    }

    [SkippableFact]
    public async Task A_forgotten_chunk_is_no_longer_found_as_a_near_duplicate_and_the_text_is_unique_again()
    {
        var one = Store();
        var two = Store();

        var first = await Worker(one).DeduplicateAsync(Scope, Chunks(Text(Long)), new DedupClaimOptions("m1"));
        await CommitAll(one, first);
        var id = first.Decisions[0].Id;
        var claim = first.Claims.First();

        var edited = Edited(Long, 100);
        var before = await Worker(two).DeduplicateAsync(Scope, Chunks(edited), new DedupClaimOptions("m2"));
        Assert.Equal(DedupOutcome.Duplicate, before.Decisions[0].Outcome);
        foreach (var pending in before.Claims)
        {
            await two.ReleaseAsync(pending.ToRelease());
        }

        await one.ForgetAsync(Scope, id, Hashes(claim.ExactHash.ToArray()));

        var exact = await Worker(two).DeduplicateAsync(Scope, Chunks(Text(Long)), new DedupClaimOptions("m3"));
        Assert.Equal(DedupOutcome.Unique, exact.Decisions[0].Outcome);
        await two.ReleaseAsync(exact.Claims.First().ToRelease());

        // a different edit of the same text, so no exact row of an earlier skipped duplicate gets in the way
        var near = await Worker(two).DeduplicateAsync(Scope, Chunks(Edited(Long, 150)), new DedupClaimOptions("m4"));
        Assert.Equal(DedupOutcome.Unique, near.Decisions[0].Outcome);
    }

    // ---- commit time near duplicates ----

    [SkippableFact]
    public async Task Concurrent_SimHash_near_duplicates_leave_one_committed_chunk()
    {
        var texts = new[]
        {
            Text(Long),
            Swap(Long, 100, "zqaaa"),
            Swap(Long, 100, "zqbbb"),
            Swap(Long, 100, "zqccc"),
        };
        await AssertOneWinnerAsync(texts, null);
    }

    [SkippableFact]
    public async Task Two_concurrent_SimHash_near_duplicates_name_the_winner_stage()
    {
        await AssertOneWinnerAsync(new[] { Text(Long), Edited(Long, 100) }, MatchStage.SimHash);
    }

    [SkippableFact]
    public async Task Concurrent_MinHash_near_duplicates_leave_one_committed_chunk()
    {
        var texts = new[]
        {
            Text(Medium),
            EditedMany(Medium, ThreeEdits),
        };
        await AssertOneWinnerAsync(texts, MatchStage.MinHash);
    }

    [SkippableFact]
    public async Task Near_duplicates_in_different_scopes_both_commit()
    {
        var store = Store();
        var leftScope = FreshScope();
        var rightScope = FreshScope();
        var left = await Worker(store).DeduplicateAsync(leftScope, Chunks(Text(Long)), new DedupClaimOptions("w1"));
        var right = await Worker(store).DeduplicateAsync(rightScope, Chunks(Edited(Long, 100)), new DedupClaimOptions("w2"));
        var barrier = new AsyncGate(2);
        var results = await Task.WhenAll(
            CommitPast(store, left, barrier),
            CommitPast(store, right, barrier));

        Assert.All(results, result => Assert.Equal(CommitStatus.Committed, result.Status));
        Assert.NotNull(await store.Exact.FindAsync(leftScope, left.Claims.Single().ExactHash));
        Assert.NotNull(await store.Exact.FindAsync(rightScope, right.Claims.Single().ExactHash));
    }

    [SkippableFact]
    public async Task Concurrent_chunks_that_are_not_near_duplicates_all_commit()
    {
        var store = Store();
        var scope = FreshScope();
        var texts = new[] { TestText.Paragraph(1, 80), TestText.Paragraph(99, 80) };
        var reports = new DedupReport[texts.Length];
        for (var i = 0; i < texts.Length; i++)
        {
            reports[i] = await Worker(store).DeduplicateAsync(scope, Chunks(texts[i]), new DedupClaimOptions("w" + i));
            Assert.Equal(DedupOutcome.Unique, reports[i].Decisions[0].Outcome);
        }

        var barrier = new AsyncGate(texts.Length);
        var results = await Task.WhenAll(reports.Select(report => CommitPast(store, report, barrier)));

        Assert.All(results, result => Assert.Equal(CommitStatus.Committed, result.Status));
        foreach (var report in reports)
        {
            var claim = report.Claims.Single();
            Assert.Equal(claim.Id, await store.Exact.FindAsync(claim.Scope, claim.ExactHash));
        }

        var neighbours = await store.SimHash.FindAsync(reports[0].Claims.Single().Fingerprint, reports[0].Claims.Single().Scope);
        Assert.DoesNotContain(neighbours, match => match.Existing == reports[1].Claims.Single().Id);
    }

    [SkippableFact]
    public async Task A_stale_lease_token_is_rejected_even_when_a_near_duplicate_is_committed()
    {
        var store = Store();
        var scope = FreshScope();
        var first = await Worker(store).DeduplicateAsync(scope, Chunks(Text(Long)), new DedupClaimOptions("w1"));
        var second = await Worker(store).DeduplicateAsync(scope, Chunks(Edited(Long, 100)), new DedupClaimOptions("w2"));
        var claim = second.Claims.Single();
        await CommitAll(store, first);
        Assert.True(claim.CheckNearDuplicates);
        var bad = claim.ToCommit() with { LeaseToken = "not-the-token" };

        var rejected = await store.CommitAsync(bad);

        Assert.Equal(CommitStatus.NotHeld, rejected.Status);
        Assert.Null(rejected.NearDuplicateOf);
        Assert.Null(await store.Exact.FindAsync(claim.Scope, claim.ExactHash));
        Assert.True(await store.TryRenewLeaseAsync(claim.ToRenew(TimeSpan.FromSeconds(60))));

        var lost = await store.CommitAsync(claim.ToCommit());
        Assert.Equal(CommitStatus.NearDuplicate, lost.Status);
        Assert.Equal(first.Decisions[0].Id, lost.NearDuplicateOf);
        Assert.Equal(MatchStage.SimHash, lost.Stage);
        Assert.Null(await store.Exact.FindAsync(claim.Scope, claim.ExactHash));
        var again = await store.ClaimAsync(new ClaimRequest(claim.Scope, claim.Id, claim.ExactHash, "w3", TimeSpan.FromSeconds(60)));
        Assert.Equal(ClaimStatus.Claimed, again.Status);
    }

    [SkippableFact]
    public async Task An_exact_duplicate_racing_a_near_duplicate_leaves_one_chunk()
    {
        var store = Store();
        var scope = FreshScope();
        var original = await Worker(store).DeduplicateAsync(scope, Chunks(Text(Long)), new DedupClaimOptions("exact"));
        var busy = await Worker(store).DeduplicateAsync(scope, Chunks(Text(Long)), new DedupClaimOptions("other-exact"));
        var near = await Worker(store).DeduplicateAsync(scope, Chunks(Edited(Long, 100)), new DedupClaimOptions("near"));

        Assert.Equal(DedupOutcome.Unique, original.Decisions[0].Outcome);
        Assert.Equal(DedupOutcome.InFlight, busy.Decisions[0].Outcome);
        Assert.Equal(DedupOutcome.Unique, near.Decisions[0].Outcome);

        var barrier = new AsyncGate(2);
        var results = await Task.WhenAll(CommitPast(store, original, barrier), CommitPast(store, near, barrier));
        var winner = Assert.Single(results, result => result.Status == CommitStatus.Committed);
        var loser = Assert.Single(results, result => result.Status == CommitStatus.NearDuplicate);
        Assert.Equal(winner == results[0] ? original.Decisions[0].Id : near.Decisions[0].Id, loser.NearDuplicateOf);

        var originalId = await store.Exact.FindAsync(original.Claims.Single().Scope, original.Claims.Single().ExactHash);
        var nearId = await store.Exact.FindAsync(near.Claims.Single().Scope, near.Claims.Single().ExactHash);
        Assert.Equal(1, (originalId is null ? 0 : 1) + (nearId is null ? 0 : 1));

        // other-exact never held the claim. A committed hash for this same chunk is already final, so a
        // repeat comes back already committed. If the near duplicate won, the claim was released and there
        // is nothing left to commit. Either way this call must not add a second chunk.
        var repeat = await store.CommitAsync(new CommitRequest(
            original.Claims.Single().Scope, original.Decisions[0].Id, original.Claims.Single().ExactHash, "other-exact"));
        Assert.Equal(originalId is null ? CommitStatus.NotHeld : CommitStatus.AlreadyCommitted, repeat.Status);
        Assert.Equal(originalId, await store.Exact.FindAsync(original.Claims.Single().Scope, original.Claims.Single().ExactHash));
        Assert.Equal(nearId, await store.Exact.FindAsync(near.Claims.Single().Scope, near.Claims.Single().ExactHash));
    }

    [SkippableFact]
    public async Task A_changed_number_is_not_dropped_at_commit()
    {
        var store = Store();
        var scope = FreshScope();
        var before = Text(Long) + " the notice period is 30 days";
        var after = Text(Long) + " the notice period is 60 days";
        var first = await Worker(store).DeduplicateAsync(scope, Chunks(before), new DedupClaimOptions("w1"));
        await CommitAll(store, first);
        var second = await Worker(store).DeduplicateAsync(scope, Chunks(after), new DedupClaimOptions("w2"));

        Assert.Equal(DedupOutcome.Unique, second.Decisions[0].Outcome);
        var committed = await store.CommitAsync(second.Claims.Single().ToCommit());

        Assert.Equal(CommitStatus.Committed, committed.Status);
        Assert.Equal(first.Decisions[0].Id, await store.Exact.FindAsync(first.Claims.Single().Scope, first.Claims.Single().ExactHash));
        Assert.Equal(second.Decisions[0].Id, await store.Exact.FindAsync(second.Claims.Single().Scope, second.Claims.Single().ExactHash));
    }

    [SkippableFact]
    public async Task The_flag_policy_keeps_concurrent_near_duplicates()
    {
        var store = Store();
        var scope = FreshScope();
        var texts = new[] { Text(Long), Edited(Long, 100) };
        var reports = new DedupReport[texts.Length];
        for (var i = 0; i < texts.Length; i++)
        {
            reports[i] = await Worker(store, DuplicatePolicy.Flag).DeduplicateAsync(scope, Chunks(texts[i]), new DedupClaimOptions("w" + i));
            Assert.Equal(DedupOutcome.Unique, reports[i].Decisions[0].Outcome);
            Assert.False(reports[i].Claims.Single().CheckNearDuplicates);
        }

        var barrier = new AsyncGate(texts.Length);
        var results = await Task.WhenAll(reports.Select(report => CommitPast(store, report, barrier)));

        Assert.All(results, result => Assert.Equal(CommitStatus.Committed, result.Status));
        foreach (var report in reports)
        {
            var claim = report.Claims.Single();
            Assert.Equal(claim.Id, await store.Exact.FindAsync(claim.Scope, claim.ExactHash));
        }
    }

    [SkippableFact]
    public async Task Workers_that_pass_the_pre_embed_check_together_store_one_chunk()
    {
        const int workers = 4;
        var texts = new[]
        {
            Text(Long),
            Swap(Long, 100, "zqaaa"),
            Swap(Long, 100, "zqbbb"),
            Swap(Long, 100, "zqccc"),
        };
        var store = Store();
        var scope = FreshScope();
        var embedder = new GatedEmbedder(workers);
        var sink = new RecordingSink();
        var letters = new InMemoryDeadLetterStore();
        var audit = new InMemoryAuditLog();
        var ingestor = CheckedIngestor(store, embedder, sink, letters, audit);

        var results = await Task.WhenAll(Enumerable.Range(0, workers).Select(i =>
            ingestor.IngestAsync(RequestIn(scope, "worker-" + i, texts[i])).AsTask()));

        Assert.Equal(1, results.Sum(result => result.Embedded));
        Assert.Equal(workers - 1, results.Sum(result => result.Duplicates));
        Assert.All(results, result => Assert.True(result.IsComplete));
        Assert.Equal(0, results.Sum(result => result.LostClaims));
        Assert.Equal(0, results.Sum(result => result.DeadLetterCount));
        var stored = Assert.Single(results.SelectMany(result => result.Outcomes), outcome => outcome.Status == ChunkStatus.Stored);
        var copies = results.SelectMany(result => result.Outcomes).Where(outcome => outcome.Status == ChunkStatus.Duplicate).ToList();
        Assert.Equal(workers - 1, copies.Count);
        Assert.All(copies, copy =>
        {
            Assert.Equal(stored.Id, copy.Target);
            Assert.Equal(stored.Id, copy.Matched);
            Assert.True(copy.Stage is MatchStage.SimHash or MatchStage.MinHash);
        });
        Assert.Equal(new[] { stored.Id.Value }, sink.StoredIds.OrderBy(id => id, StringComparer.Ordinal).ToArray());
        Assert.Contains(audit.Events, auditEvent => auditEvent.Kind == AuditKind.New && auditEvent.Chunk == stored.Id);
        Assert.Equal(workers - 1, audit.Events.Count(auditEvent => auditEvent.Kind == AuditKind.Aliased && auditEvent.Related == stored.Id));

        var committed = 0;
        foreach (var result in results)
        {
            var outcome = result.Outcomes[0];
            var hash = await store.FindHashByTextIdAsync(result.Scope, outcome.Id);
            if (outcome.Status == ChunkStatus.Stored)
            {
                Assert.NotNull(hash);
                Assert.Equal(outcome.Id, await store.Exact.FindAsync(result.Scope, hash));
                committed++;
            }
            else
            {
                Assert.Null(hash);
            }
        }

        Assert.Equal(1, committed);
    }

    [SkippableFact]
    public async Task A_loser_whose_vector_delete_fails_is_dead_lettered_and_not_stored()
    {
        var store = Store();
        var scope = FreshScope();
        var embedder = new GatedEmbedder(2);
        var sink = new RecordingSink { OnDelete = _ => new InvalidOperationException("the vector store is down") };
        var letters = new InMemoryDeadLetterStore();
        var ingestor = CheckedIngestor(store, embedder, sink, letters, audit: null);
        var texts = new[] { Text(Long), Edited(Long, 100) };

        var results = await Task.WhenAll(
            ingestor.IngestAsync(RequestIn(scope, "w1", texts[0])).AsTask(),
            ingestor.IngestAsync(RequestIn(scope, "w2", texts[1])).AsTask());

        Assert.Equal(1, results.Sum(result => result.Embedded));
        Assert.Equal(1, results.Sum(result => result.DeadLetterCount));
        var letter = Assert.Single(results.SelectMany(result => result.DeadLetters));
        Assert.Equal(DeadLetterStage.VectorWrite, letter.Stage);
        var failed = Assert.Single(results.SelectMany(result => result.Outcomes), outcome => outcome.Status == ChunkStatus.Failed);
        Assert.Equal(letter.Chunk, failed.Id);
        Assert.Null(await store.FindHashByTextIdAsync(scope, failed.Id));
        var stored = Assert.Single(results.SelectMany(result => result.Outcomes), outcome => outcome.Status == ChunkStatus.Stored);
        var storedHash = await store.FindHashByTextIdAsync(scope, stored.Id);
        Assert.NotNull(storedHash);
        Assert.Equal(stored.Id, await store.Exact.FindAsync(scope, storedHash));
    }

    private async Task AssertOneWinnerAsync(string[] texts, MatchStage? stage)
    {
        var store = Store();
        var scope = FreshScope();
        var reports = new DedupReport[texts.Length];
        for (var i = 0; i < texts.Length; i++)
        {
            reports[i] = await Worker(store).DeduplicateAsync(scope, Chunks(texts[i]), new DedupClaimOptions("w" + i));
            Assert.Equal(DedupOutcome.Unique, reports[i].Decisions[0].Outcome);
            Assert.True(reports[i].Claims.Single().CheckNearDuplicates);
        }

        var barrier = new AsyncGate(texts.Length);
        var results = await Task.WhenAll(reports.Select(report => CommitPast(store, report, barrier)));
        var winner = Assert.Single(results, result => result.Status == CommitStatus.Committed);
        var winnerIndex = Array.IndexOf(results, winner);
        var winnerId = reports[winnerIndex].Decisions[0].Id;
        Assert.All(results.Where(result => result.Status == CommitStatus.NearDuplicate), result =>
        {
            Assert.Equal(winnerId, result.NearDuplicateOf);
            if (stage is { } expected)
            {
                Assert.Equal(expected, result.Stage);
            }
            else
            {
                Assert.True(result.Stage is MatchStage.SimHash or MatchStage.MinHash);
            }
        });
        Assert.Equal(texts.Length - 1, results.Count(result => result.Status == CommitStatus.NearDuplicate));

        var committed = 0;
        for (var i = 0; i < reports.Length; i++)
        {
            var claim = reports[i].Claims.Single();
            var found = await store.Exact.FindAsync(claim.Scope, claim.ExactHash);
            if (found is null)
            {
                var taken = await store.ClaimAsync(new ClaimRequest(claim.Scope, claim.Id, claim.ExactHash, "later-" + i, TimeSpan.FromSeconds(60)));
                Assert.Equal(ClaimStatus.Claimed, taken.Status);
                await store.ReleaseAsync(new ReleaseRequest(claim.Scope, claim.Id, claim.ExactHash, "later-" + i) { LeaseToken = taken.LeaseToken });
            }
            else
            {
                committed++;
                Assert.Equal(winnerId, found);
            }
        }

        Assert.Equal(1, committed);
        var neighbours = await store.SimHash.FindAsync(reports[winnerIndex].Claims.Single().Fingerprint, reports[winnerIndex].Claims.Single().Scope);
        if (stage == MatchStage.SimHash)
        {
            Assert.Single(neighbours);
        }

        var loose = await store.MinHash.FindAsync(reports[winnerIndex].Claims.Single().Fingerprint, reports[winnerIndex].Claims.Single().Scope);
        Assert.DoesNotContain(loose, match => match.Existing != winnerId);
    }

    private static async Task<CommitResult> CommitPast(IFingerprintStore store, DedupReport report, AsyncGate gate)
    {
        await gate.ArriveAsync();
        return await store.CommitAsync(report.Claims.Single().ToCommit());
    }

    [SkippableFact]
    public async Task An_expired_pending_claim_can_be_listed_and_removed_and_a_live_or_committed_one_cannot()
    {
        var store = Store();
        var expired = Claim("old", "w1", lease: 30);
        var live = Claim("live", "w1", lease: 120);
        var kept = Claim("kept", "w1", lease: 30);
        await store.ClaimAsync(expired);
        await store.ClaimAsync(live);
        await store.ClaimAsync(kept);
        await store.CommitAsync(Commit(kept));
        await store.ClaimAsync(Claim("other", "w1", "tenant-b", 30));
        Clock.Advance(TimeSpan.FromSeconds(31));

        var listed = await store.ListExpiredClaimsAsync(Scope, Clock.GetUtcNow(), 10);
        var row = Assert.Single(listed);
        Assert.Equal(new ChunkId("id-old"), row.Id);
        Assert.Equal(expired.ExactHash.ToArray(), row.ExactHash);
        Assert.Equal("w1", row.Holder);
        Assert.False(string.IsNullOrEmpty(row.LeaseToken));
        Assert.Single(await store.ListExpiredClaimsAsync(Scope, Clock.GetUtcNow(), 1));

        var everywhere = await store.ListExpiredClaimsAsync(null, Clock.GetUtcNow(), 10);
        Assert.Equal(new[] { "id-old", "id-other" }, everywhere.Select(c => c.Id.Value).OrderBy(id => id, StringComparer.Ordinal).ToArray());

        Assert.False(await store.RemoveExpiredClaimAsync(row with { LeaseToken = "not-the-token" }, Clock.GetUtcNow()));
        Assert.Single(await store.ListExpiredClaimsAsync(Scope, Clock.GetUtcNow(), 10));

        var committedCopy = row with { };
        await store.CommitAsync(Commit(expired));
        Assert.False(await store.RemoveExpiredClaimAsync(committedCopy, Clock.GetUtcNow()));
        Assert.Equal(kept.Id, await store.Exact.FindAsync(Scope, kept.ExactHash));
        Assert.Equal(expired.Id, await store.Exact.FindAsync(Scope, expired.ExactHash));
        await store.ReleaseAsync(Release(expired));
        Assert.Equal(expired.Id, await store.Exact.FindAsync(Scope, expired.ExactHash));

        var fresh = Claim("fresh", "w1", lease: 30);
        var freshClaim = await store.ClaimAsync(fresh);
        Clock.Advance(TimeSpan.FromSeconds(31));
        var freshRow = Assert.Single(await store.ListExpiredClaimsAsync(Scope, Clock.GetUtcNow(), 10));
        Assert.True(await store.RemoveExpiredClaimAsync(freshRow, Clock.GetUtcNow()));
        Assert.Empty(await store.ListExpiredClaimsAsync(Scope, Clock.GetUtcNow(), 10));
        Assert.Null(await store.Exact.FindAsync(Scope, fresh.ExactHash));
        Assert.Equal(ClaimStatus.InFlight, (await store.ClaimAsync(Claim("live", "w2"))).Status);
        Assert.Equal(kept.Id, await store.Exact.FindAsync(Scope, kept.ExactHash));
        Assert.Single(await store.ListExpiredClaimsAsync("tenant-b", Clock.GetUtcNow(), 10));
        Assert.False(string.IsNullOrEmpty(freshClaim.LeaseToken));
    }

    [SkippableFact]
    public async Task A_renewed_lease_is_not_expired_and_a_taken_over_claim_is_not_removed_as_the_old_one()
    {
        var store = Store();
        var claim = Claim("renew", "w1", lease: 60);
        var first = await store.ClaimAsync(claim);
        Clock.Advance(TimeSpan.FromSeconds(50));
        Assert.True(await store.TryRenewLeaseAsync(Renew(claim, first.LeaseToken!)));
        Clock.Advance(TimeSpan.FromSeconds(20));
        Assert.Empty(await store.ListExpiredClaimsAsync(Scope, Clock.GetUtcNow(), 10));

        var old = Claim("gone", "w1", lease: 30);
        await store.ClaimAsync(old);
        Clock.Advance(TimeSpan.FromSeconds(31));
        var listed = Assert.Single(await store.ListExpiredClaimsAsync(Scope, Clock.GetUtcNow(), 10));
        var taken = await store.ClaimAsync(Claim("gone", "w2", lease: 60));
        Assert.Equal(ClaimStatus.TakenOver, taken.Status);
        Assert.False(await store.RemoveExpiredClaimAsync(listed, Clock.GetUtcNow()));
        Assert.Equal(ClaimStatus.InFlight, (await store.ClaimAsync(Claim("gone", "w3"))).Status);
        Assert.Empty(await store.ListExpiredClaimsAsync(Scope, Clock.GetUtcNow(), 10));
    }

    [SkippableFact]
    public async Task A_crash_after_the_vector_write_and_before_commit_is_cleared_by_the_expired_claim_sweep()
    {
        var store = Store();
        var sink = new RecordingSink();
        var embedder = new ScriptedEmbedder();
        var letters = new InMemoryDeadLetterStore();
        var subjects = new InMemorySubjectIndex();
        var wrapping = Enumerable.Repeat((byte)9, 32).ToArray();
        using var keys = new LocalWrappedKeyProvider(wrapping, new InMemoryWrappedKeyStore());
        await keys.CreateAsync(Scope);
        var pipeline = RechunkPipeline.CreateBuilder()
            .UseKeyProvider(keys)
            .UseSubjectIndex(subjects)
            .UseFingerprintStore(store)
            .Configure(o =>
            {
                o.Failures.MaxAttempts = 1;
                o.Failures.RetryDelay = TimeSpan.Zero;
                o.Store.AutoRenewLeases = false;
                o.Store.LeaseDuration = TimeSpan.FromSeconds(60);
            })
            .Build();
        var ingestor = new ChunkIngestor(pipeline, embedder, sink, letters, time: Clock);
        var subject = new SubjectRef(SubjectKinds.Customer, "cust-crash");
        var kept = TestText.Paragraph(11, 40);
        var orphanText = TestText.Paragraph(12, 40);

        var stored = await ingestor.IngestAsync(new IngestRequest(
            Scope, new DocumentId("doc-1"), new[] { new ChunkInput(0, kept) { Subjects = new[] { subject } } }, "worker-a"));
        Assert.Equal(1, stored.Embedded);
        var keptId = stored.Outcomes[0].Id;

        var report = await pipeline.DeduplicateAsync(
            Scope,
            new[] { new ChunkInput(0, orphanText) { Subjects = new[] { subject } } },
            new DedupClaimOptions("worker-b", TimeSpan.FromSeconds(60)));
        var decision = Assert.Single(report.Decisions);
        Assert.NotNull(decision.Claim);
        var vector = (await embedder.EmbedAsync(new[] { decision.Input.Text }))[0];
        await sink.UpsertAsync(new[]
        {
            new EmbeddedChunk(decision.Id, new DocumentId("doc-1"), 1, decision.Input.Text, vector, embedder.ModelId, Scope, decision.Language),
        });

        Assert.Contains(keptId.Value, sink.StoredIds);
        Assert.Contains(decision.Id.Value, sink.StoredIds);
        Assert.Null(await store.Exact.FindAsync(Scope, decision.Claim!.ExactHash));
        Clock.Advance(TimeSpan.FromSeconds(61));
        var pending = await store.ListExpiredClaimsAsync(Scope, Clock.GetUtcNow(), 10);
        Assert.Contains(pending, claim => claim.Id == decision.Id);
        Assert.DoesNotContain(pending, claim => claim.Id == keptId);

        var sweep = await ingestor.SweepExpiredClaimsAsync(Scope);
        Assert.Equal(1, sweep.ClaimsRemoved);
        Assert.Equal(0, sweep.Failed);
        Assert.DoesNotContain(decision.Id.Value, sink.StoredIds);
        Assert.Contains(keptId.Value, sink.StoredIds);
        Assert.Empty(await store.ListExpiredClaimsAsync(Scope, Clock.GetUtcNow(), 10));
        Assert.Null(await store.Exact.FindAsync(Scope, decision.Claim.ExactHash));
        Assert.Equal(1, (await pipeline.AccessReportAsync(Scope, subject)).ChunkCount);

        var receipt = await pipeline.EraseSubjectAsync(Scope, subject);
        Assert.True(receipt.Available);
        Assert.Contains(keptId.Value, receipt.ChunkIds);
        Assert.DoesNotContain(decision.Id.Value, receipt.ChunkIds);
        if (receipt.ChunkIds.Count > 0)
        {
            await sink.DeleteAsync(Scope, receipt.ChunkIds.Select(id => new ChunkId(id)).ToList());
        }

        Assert.Empty(sink.StoredIds);
        Assert.Equal(0, (await pipeline.AccessReportAsync(Scope, subject)).ChunkCount);
        Assert.Empty(await store.ListExpiredClaimsAsync(Scope, Clock.GetUtcNow(), 10));
        Assert.Null(await store.Exact.FindAsync(Scope, decision.Claim.ExactHash));

        var keptAgain = await pipeline.DeduplicateAsync(Scope, new[] { new ChunkInput(0, kept) }, new DedupClaimOptions("check", TimeSpan.FromSeconds(30)));
        var orphanAgain = await pipeline.DeduplicateAsync(Scope, new[] { new ChunkInput(0, orphanText) }, new DedupClaimOptions("check", TimeSpan.FromSeconds(30)));
        Assert.Equal(DedupOutcome.Unique, keptAgain.Decisions[0].Outcome);
        Assert.Equal(DedupOutcome.Unique, orphanAgain.Decisions[0].Outcome);
        await store.ReleaseAsync(keptAgain.Decisions[0].Claim!.ToRelease());
        await store.ReleaseAsync(orphanAgain.Decisions[0].Claim!.ToRelease());
        Assert.Empty(await store.ListExpiredClaimsAsync(null, Clock.GetUtcNow(), 10));
        Assert.Equal(0, await subjects.CountAsync(Scope));
    }

    [SkippableFact]
    public async Task A_failed_vector_delete_leaves_the_expired_claim_so_the_sweep_can_run_again()
    {
        var store = Store();
        var sink = new RecordingSink { OnDelete = _ => new IOException("vector store is down") };
        var pipeline = RechunkPipeline.CreateBuilder()
            .UseFingerprintStore(store)
            .Configure(o => o.Store.AutoRenewLeases = false)
            .Build();
        var ingestor = new ChunkIngestor(pipeline, new ScriptedEmbedder(), sink, new InMemoryDeadLetterStore(), time: Clock);
        var claim = Claim("orphan", "w1", lease: 30);
        var won = await store.ClaimAsync(claim);
        await sink.UpsertAsync(new[]
        {
            new EmbeddedChunk(claim.Id, new DocumentId("doc-1"), 1, "orphan", new float[] { 1 }, "test-model", Scope, null),
        });
        Clock.Advance(TimeSpan.FromSeconds(31));

        var blocked = await ingestor.SweepExpiredClaimsAsync(Scope);
        Assert.Equal(0, blocked.ClaimsRemoved);
        Assert.True(blocked.Failed > 0);
        Assert.Contains(claim.Id.Value, sink.StoredIds);
        Assert.Equal(won.LeaseToken, Assert.Single(await store.ListExpiredClaimsAsync(Scope, Clock.GetUtcNow(), 10)).LeaseToken);

        sink.OnDelete = null;
        var cleared = await ingestor.SweepExpiredClaimsAsync(Scope);
        Assert.Equal(1, cleared.ClaimsRemoved);
        Assert.Equal(0, cleared.Failed);
        Assert.DoesNotContain(claim.Id.Value, sink.StoredIds);
        Assert.Empty(await store.ListExpiredClaimsAsync(Scope, Clock.GetUtcNow(), 10));
        Assert.Null(await store.Exact.FindAsync(Scope, claim.ExactHash));
    }

    private ChunkIngestor CheckedIngestor(
        IFingerprintStore store, IChunkEmbedder embedder, RecordingSink sink, IDeadLetterStore deadLetters, InMemoryAuditLog? audit)
    {
        var pipeline = RechunkPipeline.CreateBuilder()
            .UseSimHash().UseMinHash()
            .UseFingerprintStore(store)
            .Configure(o =>
            {
                o.Failures.MaxAttempts = 2;
                o.Failures.RetryDelay = TimeSpan.Zero;
                o.Store.AutoRenewLeases = false;
            })
            .Build();
        var writer = audit is null ? null : new AuditWriter(audit, new InMemoryAuditOutbox(), new AuditOptions(), time: Clock);
        return new ChunkIngestor(pipeline, embedder, sink, deadLetters, time: Clock, audit: writer);
    }

    private ChunkIngestor Ingestor(IFingerprintStore store, ScriptedEmbedder embedder, RecordingSink sink, IDeadLetterStore deadLetters)
    {
        var pipeline = RechunkPipeline.CreateBuilder()
            .UseSimHash().UseMinHash()
            .UseFingerprintStore(store)
            .Configure(o => { o.Failures.MaxAttempts = 2; o.Failures.RetryDelay = TimeSpan.Zero; })
            .Build();
        return new ChunkIngestor(pipeline, embedder, sink, deadLetters, time: Clock);
    }

    private static string FreshScope() => "near-" + Guid.NewGuid().ToString("N");

    private static IngestRequest Request(string holder, params string[] texts) =>
        new(Scope, new DocumentId("doc-1"), Chunks(texts), holder);

    private static IngestRequest RequestIn(string scope, string holder, params string[] texts) =>
        new(scope, new DocumentId("doc-1"), Chunks(texts), holder);

    /// <summary>Lets every caller reach the same point without holding a thread while the others catch up.</summary>
    private sealed class AsyncGate
    {
        private readonly int _count;
        private int _arrived;
        private readonly TaskCompletionSource _ready = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public AsyncGate(int count) => _count = count;

        public async Task ArriveAsync()
        {
            if (Interlocked.Increment(ref _arrived) == _count)
            {
                _ready.TrySetResult();
            }

            await _ready.Task.WaitAsync(TimeSpan.FromSeconds(30));
        }
    }

    private sealed class GatedEmbedder : IChunkEmbedder
    {
        private readonly AsyncGate _gate;

        public GatedEmbedder(int workers) => _gate = new AsyncGate(workers);

        public string ModelId => "test-model";

        public async ValueTask<IReadOnlyList<ReadOnlyMemory<float>>> EmbedAsync(IReadOnlyList<string> texts, CancellationToken ct = default)
        {
            await _gate.ArriveAsync();
            ct.ThrowIfCancellationRequested();
            IReadOnlyList<ReadOnlyMemory<float>> vectors = texts.Select(t => (ReadOnlyMemory<float>)new float[] { t.Length, 1 }).ToList();
            return vectors;
        }
    }
}
