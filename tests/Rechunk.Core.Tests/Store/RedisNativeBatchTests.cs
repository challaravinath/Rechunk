using System.Buffers.Binary;
using Rechunk.Storage.Redis;
using StackExchange.Redis;
using Xunit.Abstractions;

namespace Rechunk.Core.Tests.Store;

/// <summary>
/// What the Redis batch can claim beyond the shared contract: fewer round trips, a batch that
/// crosses a chunk, and a failure after some rows have already been written.
/// </summary>
public sealed class RedisNativeBatchTests : IDisposable
{
    private const string Scope = "tenant-a";

    private readonly ITestOutputHelper _output;
    private readonly List<RedisTestEnvironment> _envs = new();

    public RedisNativeBatchTests(ITestOutputHelper output) => _output = output;

    public void Dispose()
    {
        foreach (var env in _envs)
        {
            env.Dispose();
        }
    }

    [SkippableFact]
    public async Task A_redis_batch_uses_one_round_trip_per_chunk_and_a_band_lookup_stays_within_one_chunk()
    {
        var backend = Open();
        var options = BothStages();
        var store = new BackedFingerprintStore(backend, options);

        const int small = 8;
        var singleClaims = await CountAsync(async () =>
        {
            for (var i = 0; i < small; i++)
            {
                await store.ClaimAsync(Claim(i));
            }
        });
        Assert.Equal(small, singleClaims.RoundTrips);

        var batchSmall = await CountAsync(() => store.ClaimBatchAsync(Claims(100, small)).AsTask());
        var batchLarge = await CountAsync(() => store.ClaimBatchAsync(Claims(200, small * 2)).AsTask());
        Assert.Equal(1, batchSmall.RoundTrips);
        Assert.Equal(batchSmall.RoundTrips, batchLarge.RoundTrips);
        Assert.True(batchLarge.RoundTrips < singleClaims.RoundTrips * 2);

        var claimed = await backend.ClaimBatchAsync(Claims(300, small), Now());
        var singleCommits = await CountAsync(async () =>
        {
            for (var i = 0; i < claimed.Count; i++)
            {
                await backend.CommitAsync(Commit(Claim(300 + i), claimed[i].LeaseToken));
            }
        });
        Assert.Equal(small * 2, singleCommits.RoundTrips);

        var more = await backend.ClaimBatchAsync(Claims(400, small * 2), Now());
        var batchCommits = await CountAsync(() => backend.CommitBatchAsync(Commits(400, more)).AsTask());
        var moreAgain = await backend.ClaimBatchAsync(Claims(500, small), Now());
        var batchCommitsSmall = await CountAsync(() => backend.CommitBatchAsync(Commits(500, moreAgain)).AsTask());
        Assert.Equal(1, batchCommits.RoundTrips);
        Assert.Equal(batchCommitsSmall.RoundTrips, batchCommits.RoundTrips);
        Assert.True(batchCommits.RoundTrips < singleCommits.RoundTrips);

        var simBands = ((BandedSimHashIndex)store.SimHash).MaxHammingDistance + 1;
        var minBands = ((BandedMinHashIndex)store.MinHash).Lsh.Bands;
        var bands = Math.Max(simBands, minBands);
        var chunk = backend.BandKeysPerChunk;
        Assert.True(chunk >= bands * 2);
        var few = Math.Min(8, chunk / bands / 2);
        few = Math.Max(2, few);
        var many = few * 2;
        Assert.True(many * bands <= chunk);

        var printer = new ChunkFingerprinter(options);
        var fewPrints = Prints(printer, 1, few);
        var manyPrints = Prints(printer, 100, many);
        Assert.All(manyPrints, print => Assert.True(print.HasSimHash && print.HasMinHash));

        var lookupFew = await CountAsync(() => store.LookupBandsBatchAsync(Scope, fewPrints).AsTask());
        var lookupMany = await CountAsync(() => store.LookupBandsBatchAsync(Scope, manyPrints).AsTask());
        var lookupSingles = await CountAsync(async () =>
        {
            foreach (var print in manyPrints)
            {
                await store.SimHash.FindAsync(print, Scope);
                await store.MinHash.FindAsync(print, Scope);
            }
        });
        Assert.Equal(2, lookupFew.RoundTrips);
        Assert.Equal(lookupFew.RoundTrips, lookupMany.RoundTrips);
        Assert.True(lookupMany.RoundTrips < lookupSingles.RoundTrips);
        Assert.True(lookupSingles.RoundTrips >= many);
    }

    [SkippableFact]
    public async Task An_empty_redis_batch_and_a_batch_past_the_chunk_match_single_calls()
    {
        var backend = Open(out var env);
        var empty = await CountAsync(async () =>
        {
            Assert.Empty(await backend.ClaimBatchAsync(Array.Empty<ClaimRequest>(), Now()));
            Assert.Empty(await backend.CommitBatchAsync(Array.Empty<CommitRequest>()));
            Assert.Empty(await backend.QueryBatchAsync(Scope, BandKind.SimHash, Array.Empty<IReadOnlyList<BandKey>>()));
        });
        Assert.Equal(0, empty.RoundTrips);

        var now = Now();
        var rowChunk = backend.RowsPerChunk;
        var batchClaims = new List<ClaimRequest>();
        for (var i = 0; i < rowChunk + 1; i++)
        {
            batchClaims.Add(Claim(i));
        }

        batchClaims.Add(batchClaims[0] with { Lease = TimeSpan.FromSeconds(120) });
        var singleClaims = batchClaims.Select(Copy).ToList();
        var batch = Open();
        var single = Open();
        var batched = await batch.ClaimBatchAsync(batchClaims, now);
        var oneByOne = new List<ClaimResult>();
        foreach (var request in singleClaims)
        {
            oneByOne.Add(await single.ClaimAsync(request, now));
        }

        Assert.Equal(oneByOne.Count, batched.Count);
        Assert.Equal(ClaimStatus.Claimed, batched[0].Status);
        Assert.Equal(ClaimStatus.Renewed, batched[^1].Status);
        Assert.Equal(batched[0].LeaseToken, batched[^1].LeaseToken);
        Assert.Equal(oneByOne[0].LeaseToken, oneByOne[^1].LeaseToken);
        Assert.Equal(now.AddSeconds(120), batched[^1].LeaseUntil);
        for (var i = 0; i < batched.Count; i++)
        {
            Assert.Equal(oneByOne[i].Status, batched[i].Status);
            Assert.Equal(oneByOne[i].Owner, batched[i].Owner);
            Assert.Equal(oneByOne[i].LeaseUntil, batched[i].LeaseUntil);
            Assert.Equal(oneByOne[i].Won, batched[i].Won);
        }

        var claimTrips = await CountAsync(() => batch.ClaimBatchAsync(Claims(1000, rowChunk + 1), now).AsTask());
        Assert.True(claimTrips.RoundTrips > 1);
        Assert.True(claimTrips.RoundTrips < rowChunk + 1);

        var batchCommitted = await batch.CommitBatchAsync(Commits(batchClaims, batched));
        var singleCommitted = new List<CommitStatus>();
        for (var i = 0; i < singleClaims.Count; i++)
        {
            singleCommitted.Add(await single.CommitAsync(Commit(singleClaims[i], oneByOne[i].LeaseToken)));
        }

        Assert.Equal(singleCommitted, batchCommitted);
        Assert.Equal(CommitStatus.Committed, batchCommitted[0]);
        Assert.Equal(CommitStatus.AlreadyCommitted, batchCommitted[^1]);
        Assert.Equal(batchClaims[0].Id, await batch.FindCommittedAsync(Scope, batchClaims[0].ExactHash));
        Assert.Equal(singleClaims[1].Id, await single.FindCommittedAsync(Scope, singleClaims[1].ExactHash));

        var limit = backend.BandKeysPerChunk;
        var width = 16;
        var setCount = (limit / width) + 2;
        var sets = new List<IReadOnlyList<BandKey>>();
        for (var s = 0; s < setCount; s++)
        {
            var keys = new BandKey[width];
            for (var k = 0; k < width; k++)
            {
                keys[k] = new BandKey((s + k) % 5, (ulong)((s * width) + k + 1));
            }

            sets.Add(keys);
        }

        sets.Insert(1, Array.Empty<BandKey>());
        var first = sets[0][0];
        var last = sets[^1][0];
        await backend.PutAsync(Scope, BandKind.SimHash, "left", new byte[] { 1, 2 }, new[] { first });
        await backend.PutAsync(Scope, BandKind.SimHash, "right", new byte[] { 3 }, new[] { last, first });
        var names = new RedisKeys(env.Prefix);
        await env.Redis.GetDatabase().SetAddAsync(names.Band(Scope, BandKind.SimHash, first), "gone");

        IReadOnlyList<IReadOnlyList<BandEntry>> lookedUp = Array.Empty<IReadOnlyList<BandEntry>>();
        var pages = await CountAsync(async () =>
        {
            lookedUp = await backend.QueryBatchAsync(Scope, BandKind.SimHash, sets);
        });
        var apart = new List<IReadOnlyList<BandEntry>>();
        foreach (var set in sets)
        {
            apart.Add(await backend.QueryAsync(Scope, BandKind.SimHash, set));
        }

        Assert.Equal(apart.Count, lookedUp.Count);
        for (var i = 0; i < apart.Count; i++)
        {
            Assert.Equal(apart[i].Select(entry => entry.Id).ToArray(), lookedUp[i].Select(entry => entry.Id).ToArray());
            for (var n = 0; n < apart[i].Count; n++)
            {
                Assert.Equal(apart[i][n].Payload, lookedUp[i][n].Payload);
            }
        }

        Assert.Empty(lookedUp[1]);
        Assert.Contains(lookedUp[0], entry => entry.Id == "left");
        Assert.Contains(lookedUp[0], entry => entry.Id == "right");
        Assert.DoesNotContain(lookedUp[0], entry => entry.Id == "gone");
        Assert.Contains(lookedUp[^1], entry => entry.Id == "right");
        Assert.DoesNotContain(lookedUp[^1], entry => entry.Id == "gone");
        var keyCount = sets.Sum(set => set.Count);
        Assert.True(pages.RoundTrips > 2);
        Assert.True(pages.RoundTrips < keyCount);
        Assert.True(pages.RoundTrips < setCount);
    }

    [SkippableFact]
    public async Task A_redis_batch_that_fails_partway_keeps_the_finished_rows_and_a_retry_finishes()
    {
        var backend = Open();
        var start = Now();
        var later = start.AddSeconds(61);
        var requests = Enumerable.Range(0, 5).Select(i => Claim(i)).ToList();
        backend.RowsPerChunk = 2;
        backend.StopBatchAfter = done =>
        {
            if (done == 2)
            {
                throw new IOException("the store stopped");
            }
        };

        var claimTrips = await CountAsync(async () =>
        {
            var claimError = await Assert.ThrowsAsync<BatchFailedException<ClaimResult>>(() => backend.ClaimBatchAsync(requests, start).AsTask());
            Assert.IsType<IOException>(claimError.InnerException);
            Assert.Equal(2, claimError.Completed.Count);
            Assert.All(claimError.Completed, result => Assert.Equal(ClaimStatus.Claimed, result.Status));
        });
        Assert.Equal(1, claimTrips.RoundTrips);
        foreach (var request in requests)
        {
            Assert.Null(await backend.FindCommittedAsync(Scope, request.ExactHash));
        }

        var expired = await backend.ListExpiredClaimsAsync(Scope, later, 10);
        Assert.Equal(2, expired.Count);
        Assert.Equal(
            requests.Take(2).Select(request => request.Id.Value).OrderBy(id => id, StringComparer.Ordinal).ToArray(),
            expired.Select(claim => claim.Id.Value).OrderBy(id => id, StringComparer.Ordinal).ToArray());
        foreach (var claim in expired)
        {
            Assert.False(string.IsNullOrEmpty(claim.LeaseToken));
            Assert.False(await backend.RemoveExpiredClaimAsync(claim with { LeaseToken = "not-the-token" }, later));
            Assert.True(await backend.RemoveExpiredClaimAsync(claim, later));
        }

        Assert.Empty(await backend.ListExpiredClaimsAsync(Scope, later, 10));
        backend.StopBatchAfter = null;
        var retried = await backend.ClaimBatchAsync(requests, later);
        Assert.All(retried, result => Assert.True(result.Won));
        var committed = await backend.CommitBatchAsync(Commits(requests, retried));
        Assert.All(committed, status => Assert.Equal(CommitStatus.Committed, status));
        foreach (var request in requests)
        {
            Assert.Equal(request.Id, await backend.FindCommittedAsync(Scope, request.ExactHash));
        }

        Assert.Empty(await backend.ListExpiredClaimsAsync(Scope, later.AddHours(1), 10));

        var heldBackend = Open();
        var held = Enumerable.Range(10, 4).Select(i => Claim(i)).ToArray();
        var claims = new List<ClaimResult>();
        foreach (var request in held)
        {
            claims.Add(await heldBackend.ClaimAsync(request, start));
        }

        var commits = Commits(held, claims);
        heldBackend.RowsPerChunk = 2;
        heldBackend.StopBatchAfter = done =>
        {
            if (done == 2)
            {
                throw new IOException("the store stopped");
            }
        };
        var commitTrips = await CountAsync(async () =>
        {
            var commitError = await Assert.ThrowsAsync<BatchFailedException<CommitStatus>>(() => heldBackend.CommitBatchAsync(commits).AsTask());
            Assert.IsType<IOException>(commitError.InnerException);
            Assert.Equal(2, commitError.Completed.Count);
            Assert.All(commitError.Completed, status => Assert.Equal(CommitStatus.Committed, status));
        });
        Assert.Equal(1, commitTrips.RoundTrips);
        for (var i = 0; i < held.Length; i++)
        {
            var found = await heldBackend.FindCommittedAsync(Scope, held[i].ExactHash);
            if (i < 2)
            {
                Assert.Equal(held[i].Id, found);
            }
            else
            {
                Assert.Null(found);
            }
        }

        var never = Claim(80);
        var rejected = await heldBackend.CommitAsync(Commit(never, "none"));
        Assert.Equal(CommitStatus.NotHeld, rejected);
        Assert.Null(await heldBackend.FindCommittedAsync(Scope, never.ExactHash));

        var stillPending = await heldBackend.ListExpiredClaimsAsync(Scope, later, 10);
        Assert.Equal(2, stillPending.Count);
        Assert.Equal(
            held.Skip(2).Select(request => request.Id.Value).OrderBy(id => id, StringComparer.Ordinal).ToArray(),
            stillPending.Select(claim => claim.Id.Value).OrderBy(id => id, StringComparer.Ordinal).ToArray());
        Assert.All(stillPending, claim => Assert.False(string.IsNullOrEmpty(claim.LeaseToken)));
        Assert.DoesNotContain(stillPending, claim => claim.Id == held[0].Id || claim.Id == held[1].Id);
        foreach (var claim in stillPending)
        {
            Assert.False(await heldBackend.RemoveExpiredClaimAsync(claim with { LeaseToken = "not-the-token" }, later));
        }

        heldBackend.StopBatchAfter = null;
        var finished = await heldBackend.CommitBatchAsync(commits);
        Assert.Equal(CommitStatus.AlreadyCommitted, finished[0]);
        Assert.Equal(CommitStatus.AlreadyCommitted, finished[1]);
        Assert.Equal(CommitStatus.Committed, finished[2]);
        Assert.Equal(CommitStatus.Committed, finished[3]);
        foreach (var request in held)
        {
            Assert.Equal(request.Id, await heldBackend.FindCommittedAsync(Scope, request.ExactHash));
        }

        Assert.Empty(await heldBackend.ListExpiredClaimsAsync(Scope, later.AddHours(1), 10));

        var blocked = Open();
        await blocked.BeginAsync("tenant-b");
        var across = new[]
        {
            Claim(1, "tenant-ok"),
            Claim(2, "tenant-b"),
            Claim(3, "tenant-later"),
        };
        var blockedTrips = await CountAsync(async () =>
        {
            var blockedError = await Assert.ThrowsAsync<BatchFailedException<ClaimResult>>(() => blocked.ClaimBatchAsync(across, start).AsTask());
            Assert.IsType<MigrationInProgressException>(blockedError.InnerException);
            Assert.Equal(ClaimStatus.Claimed, Assert.Single(blockedError.Completed).Status);
        });
        Assert.Equal(2, blockedTrips.RoundTrips);
        Assert.Equal(across[0].Id, (await blocked.ListExpiredClaimsAsync("tenant-ok", later, 10)).Single().Id);
        Assert.Null(await blocked.FindHashByTextIdAsync("tenant-b", across[1].Id));
        Assert.Null(await blocked.FindHashByTextIdAsync("tenant-later", across[2].Id));

        var mixedBackend = Open();
        var mixed = new List<ClaimRequest>
        {
            Claim(70),
            Claim(71),
            new ClaimRequest(Scope, new ChunkId("k2.abcd"), Hash(90), "w1", TimeSpan.FromSeconds(60))
            {
                HashVersion = ChunkIds.HmacHashVersion,
                KeyVersion = 1,
            },
            Claim(72),
        };
        var mixedTrips = await CountAsync(async () =>
        {
            var mixedError = await Assert.ThrowsAsync<BatchFailedException<ClaimResult>>(() => mixedBackend.ClaimBatchAsync(mixed, start).AsTask());
            var mismatch = Assert.IsType<MixedHashVersionException>(mixedError.InnerException);
            Assert.Equal(2, mixedError.Completed.Count);
            Assert.All(mixedError.Completed, result => Assert.Equal(ClaimStatus.Claimed, result.Status));
            Assert.Equal(1, mismatch.StoredHashVersion);
            Assert.Equal(0, mismatch.StoredKeyVersion);
            Assert.Equal(ChunkIds.HmacHashVersion, mismatch.HashVersion);
            Assert.Equal(1, mismatch.KeyVersion);
        });
        Assert.Equal(1, mixedTrips.RoundTrips);
        Assert.Null(await mixedBackend.FindCommittedAsync(Scope, mixed[2].ExactHash));
        Assert.Null(await mixedBackend.FindHashByTextIdAsync(Scope, mixed[2].Id));
        Assert.Null(await mixedBackend.FindHashByTextIdAsync(Scope, mixed[3].Id));
        var mixedExpired = await mixedBackend.ListExpiredClaimsAsync(Scope, later, 10);
        Assert.Equal(2, mixedExpired.Count);
        foreach (var claim in mixedExpired)
        {
            Assert.False(await mixedBackend.RemoveExpiredClaimAsync(claim with { LeaseToken = "not-the-token" }, later));
            Assert.True(await mixedBackend.RemoveExpiredClaimAsync(claim, later));
        }

        Assert.Empty(await mixedBackend.ListExpiredClaimsAsync(Scope, later, 10));
        var mixedRetry = new[] { mixed[0], mixed[1], mixed[3] };
        var mixedAgain = await mixedBackend.ClaimBatchAsync(mixedRetry, later);
        Assert.All(mixedAgain, result => Assert.True(result.Won));
        var mixedCommitted = await mixedBackend.CommitBatchAsync(Commits(mixedRetry, mixedAgain));
        Assert.All(mixedCommitted, status => Assert.Equal(CommitStatus.Committed, status));
        foreach (var request in mixedRetry)
        {
            Assert.Equal(request.Id, await mixedBackend.FindCommittedAsync(Scope, request.ExactHash));
        }

        Assert.Null(await mixedBackend.FindCommittedAsync(Scope, mixed[2].ExactHash));

        var migratingCommit = Open();
        var ok = Claim(210, "tenant-ok");
        var claimedOk = await migratingCommit.ClaimAsync(ok, start);
        await migratingCommit.BeginAsync("tenant-b");
        var acrossCommits = new[]
        {
            Commit(ok, claimedOk.LeaseToken),
            Commit(Claim(211, "tenant-b"), "tok"),
        };
        var commitBlocked = await Assert.ThrowsAsync<BatchFailedException<CommitStatus>>(() => migratingCommit.CommitBatchAsync(acrossCommits).AsTask());
        Assert.IsType<MigrationInProgressException>(commitBlocked.InnerException);
        Assert.Equal(CommitStatus.Committed, Assert.Single(commitBlocked.Completed));
        Assert.Equal(ok.Id, await migratingCommit.FindCommittedAsync("tenant-ok", ok.ExactHash));
        Assert.Null(await migratingCommit.FindCommittedAsync("tenant-b", acrossCommits[1].ExactHash));
    }

    [SkippableFact]
    public async Task Batch_and_single_call_workers_racing_on_redis_leave_one_committed_chunk_per_hash()
    {
        _output.WriteLine("seeds 1, 2, 3, 4, 5");
        for (var seed = 1; seed <= 5; seed++)
        {
            _output.WriteLine("seed " + seed);
            try
            {
                await RaceAsync(seed);
            }
            catch (Exception ex) when (ex is not Xunit.Sdk.XunitException and not Xunit.SkipException)
            {
                throw new InvalidOperationException("seed " + seed, ex);
            }
        }
    }

    private async Task RaceAsync(int seed)
    {
        var label = "seed " + seed;
        var clock = new ManualTimeProvider();
        var options = BothStages();
        options.Store.AutoRenewLeases = false;
        var store = new BackedFingerprintStore(Open(), options, clock);
        var near = TestText.Paragraph(33, 300);
        var edited = Edited(near, 100);
        var unrelated = new[]
        {
            TestText.Paragraph(1, 80),
            TestText.Paragraph(99, 80),
            TestText.Paragraph(50, 80),
            TestText.Paragraph(150, 80),
        };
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
                    await RunBatchAsync(store, options, holder, mine, label);
                }
                else
                {
                    await RunSingleAsync(store, options, holder, mine, label);
                }
            }));
        }

        gate.SetResult();
        await Task.WhenAll(tasks);
        var rows = Rows(options, near, edited, unrelated);
        await BatchWriteContract.WritePathInvariant.CheckAsync(store, Scope, rows, clock.GetUtcNow().AddHours(1), label);

        await RunBatchAsync(store, options, "batch-retry", new[] { near, edited }.Concat(unrelated).ToList(), label);
        await RunSingleAsync(store, options, "single-retry", new[] { near, edited }.Concat(unrelated).ToList(), label);
        await BatchWriteContract.WritePathInvariant.CheckAsync(store, Scope, rows, clock.GetUtcNow().AddHours(1), label + " retry");
    }

    private RedisFingerprintBackend Open() => Open(out _);

    private RedisFingerprintBackend Open(out RedisTestEnvironment env)
    {
        env = new RedisTestEnvironment();
        _envs.Add(env);
        return new RedisFingerprintBackend(env.Redis, new RedisStorageOptions { KeyPrefix = env.Prefix });
    }

    private static async Task<Count> CountAsync(Func<Task> work)
    {
        using var scope = RedisRoundTrips.Start();
        await work();
        return new Count(scope.RoundTrips);
    }

    private static RechunkOptions BothStages()
    {
        var options = new RechunkOptions();
        options.SimHash.Enabled = true;
        options.MinHash.Enabled = true;
        options.Store.AutoRenewLeases = false;
        return options;
    }

    private static DateTimeOffset Now() => new(2026, 6, 1, 0, 0, 0, TimeSpan.Zero);

    private static List<ClaimRequest> Claims(int start, int count)
    {
        var requests = new List<ClaimRequest>(count);
        for (var i = 0; i < count; i++)
        {
            requests.Add(Claim(start + i));
        }

        return requests;
    }

    private static ClaimRequest Claim(int n, string? scope = null) =>
        new(scope ?? Scope, new ChunkId("c" + n), Hash(n), "w1", TimeSpan.FromSeconds(60));

    private static ClaimRequest Copy(ClaimRequest request) =>
        new(request.Scope, request.Id, request.ExactHash.ToArray(), request.Holder, request.Lease)
        {
            HashVersion = request.HashVersion,
            KeyVersion = request.KeyVersion,
        };

    private static List<CommitRequest> Commits(int start, IReadOnlyList<ClaimResult> claims)
    {
        var requests = new List<CommitRequest>(claims.Count);
        for (var i = 0; i < claims.Count; i++)
        {
            requests.Add(Commit(Claim(start + i), claims[i].LeaseToken));
        }

        return requests;
    }

    private static List<CommitRequest> Commits(IReadOnlyList<ClaimRequest> claims, IReadOnlyList<ClaimResult> results)
    {
        var requests = new List<CommitRequest>(claims.Count);
        for (var i = 0; i < claims.Count; i++)
        {
            requests.Add(Commit(claims[i], results[i].LeaseToken));
        }

        return requests;
    }

    private static CommitRequest Commit(ClaimRequest request, string? token) =>
        new(request.Scope, request.Id, request.ExactHash, request.Holder)
        {
            LeaseToken = token,
        };

    private static byte[] Hash(int n)
    {
        var bytes = new byte[32];
        BinaryPrimitives.WriteInt32LittleEndian(bytes, n);
        return bytes;
    }

    private static List<ChunkFingerprint> Prints(ChunkFingerprinter printer, int seed, int count)
    {
        var prints = new List<ChunkFingerprint>(count);
        for (var i = 0; i < count; i++)
        {
            prints.Add(printer.Compute(TestText.Paragraph(seed + i, 40)));
        }

        return prints;
    }

    private static string Edited(string text, int position)
    {
        var words = text.Split(' ');
        words[position] = "zq" + new string(position.ToString().Select(c => (char)('a' + c - '0')).ToArray());
        return string.Join(' ', words);
    }

    private static IReadOnlyList<BatchWriteContract.WritePathInvariant.Row> Rows(
        RechunkOptions options, string near, string edited, IReadOnlyList<string> unrelated)
    {
        var rows = new List<BatchWriteContract.WritePathInvariant.Row>
        {
            Row(options, near, true),
            Row(options, edited, true),
        };
        rows.AddRange(unrelated.Select(text => Row(options, text, false)));
        return rows;
    }

    private static BatchWriteContract.WritePathInvariant.Row Row(RechunkOptions options, string text, bool nearCluster)
    {
        var printer = new ChunkFingerprinter(options);
        var fingerprint = printer.Compute(text);
        var id = LanguageTags.IdFor(fingerprint.ExactHash.Span, null);
        return new BatchWriteContract.WritePathInvariant.Row(id, fingerprint, nearCluster);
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
            throw new InvalidOperationException(label + " commit batch stopped after " + ex.Completed.Count, ex);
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
            Assert.True(
                committed.Status is CommitStatus.Committed or CommitStatus.AlreadyCommitted or CommitStatus.NearDuplicate,
                label + " " + committed.Status);
        }
    }

    private static (ClaimRequest Request, ChunkFingerprint Fingerprint) Describe(ChunkFingerprinter printer, string text, string holder)
    {
        var fingerprint = printer.Compute(text);
        var id = LanguageTags.IdFor(fingerprint.ExactHash.Span, null);
        return (new ClaimRequest(Scope, id, fingerprint.ExactHash, holder, TimeSpan.FromSeconds(60)), fingerprint);
    }

    private static CommitRequest ToCommit(ClaimRequest request, ClaimResult claim, ChunkFingerprint fingerprint) =>
        new(request.Scope, request.Id, request.ExactHash, request.Holder, null, fingerprint)
        {
            LeaseToken = claim.LeaseToken,
            CheckNearDuplicates = true,
        };

    private readonly record struct Count(int RoundTrips);
}
