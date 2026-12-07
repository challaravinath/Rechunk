using System.Buffers.Binary;
using Rechunk.Storage.Sqlite;

namespace Rechunk.Core.Tests.Store;

/// <summary>
/// What the SQLite batch can claim beyond the shared contract: fewer round trips, a batch that
/// crosses the parameter chunk, and a failure inside the transaction.
/// </summary>
public sealed class SqliteNativeBatchTests : IDisposable
{
    private const string Scope = "tenant-a";

    private readonly List<TempSqlite> _files = new();

    public void Dispose()
    {
        foreach (var file in _files)
        {
            file.Dispose();
        }
    }

    [Fact]
    public async Task A_sqlite_batch_uses_one_transaction_and_a_band_lookup_stays_within_one_chunk()
    {
        var backend = Open();
        _ = backend.BandQueryKeysPerChunk;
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
        Assert.Equal(small, singleClaims.Transactions);

        var batchSmall = await CountAsync(() => store.ClaimBatchAsync(Claims(100, small)).AsTask());
        var batchLarge = await CountAsync(() => store.ClaimBatchAsync(Claims(200, small * 2)).AsTask());
        Assert.Equal(1, batchSmall.Transactions);
        Assert.Equal(batchSmall.Transactions, batchLarge.Transactions);
        Assert.True(batchLarge.Transactions < singleClaims.Transactions * 2);

        var claimed = await backend.ClaimBatchAsync(Claims(300, small), Now());
        var singleCommits = await CountAsync(async () =>
        {
            for (var i = 0; i < claimed.Count; i++)
            {
                await backend.CommitAsync(Commit(Claim(300 + i), claimed[i].LeaseToken));
            }
        });
        Assert.Equal(small, singleCommits.Transactions);

        var more = await backend.ClaimBatchAsync(Claims(400, small * 2), Now());
        var batchCommits = await CountAsync(() => backend.CommitBatchAsync(Commits(400, more)).AsTask());
        var moreAgain = await backend.ClaimBatchAsync(Claims(500, small), Now());
        var batchCommitsSmall = await CountAsync(() => backend.CommitBatchAsync(Commits(500, moreAgain)).AsTask());
        Assert.Equal(1, batchCommits.Transactions);
        Assert.Equal(batchCommitsSmall.Transactions, batchCommits.Transactions);
        Assert.True(batchCommits.Transactions < singleCommits.Transactions);

        var simBands = ((BandedSimHashIndex)store.SimHash).MaxHammingDistance + 1;
        var minBands = ((BandedMinHashIndex)store.MinHash).Lsh.Bands;
        var bands = Math.Max(simBands, minBands);
        var chunk = backend.BandQueryKeysPerChunk;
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
        Assert.True(lookupFew.Commands > 0);
        Assert.Equal(lookupFew.Commands, lookupMany.Commands);
        Assert.True(lookupMany.Commands < lookupSingles.Commands);
        Assert.True(lookupSingles.Commands >= many);
    }

    [Fact]
    public async Task An_empty_sqlite_batch_and_a_band_lookup_past_the_parameter_chunk_match_single_calls()
    {
        var backend = Open();
        var chunk = backend.BandQueryKeysPerChunk;
        var empty = await CountAsync(async () =>
        {
            Assert.Empty(await backend.ClaimBatchAsync(Array.Empty<ClaimRequest>(), Now()));
            Assert.Empty(await backend.CommitBatchAsync(Array.Empty<CommitRequest>()));
            Assert.Empty(await backend.QueryBatchAsync(Scope, BandKind.SimHash, Array.Empty<IReadOnlyList<BandKey>>()));
        });
        Assert.Equal(0, empty.Commands);
        Assert.Equal(0, empty.Transactions);

        var now = Now();
        var batchClaims = new List<ClaimRequest>();
        for (var i = 0; i < chunk + 1; i++)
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

        var keys = new BandKey[chunk + 1];
        for (var i = 0; i < keys.Length; i++)
        {
            keys[i] = new BandKey(i % 3, (ulong)(1000 + i));
        }

        var first = keys[0];
        var second = keys[chunk];
        await backend.PutAsync(Scope, BandKind.SimHash, "left", new byte[] { 1, 2 }, new[] { first });
        await backend.PutAsync(Scope, BandKind.SimHash, "right", new byte[] { 3 }, new[] { second, first });
        IReadOnlyList<IReadOnlyList<BandKey>> sets = new IReadOnlyList<BandKey>[]
        {
            keys,
            new[] { first, second, first },
            Array.Empty<BandKey>(),
            new[] { second },
        };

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
            Assert.Equal(apart[i].Select(entry => entry.Id), lookedUp[i].Select(entry => entry.Id));
            for (var n = 0; n < apart[i].Count; n++)
            {
                Assert.Equal(apart[i][n].Payload, lookedUp[i][n].Payload);
            }
        }

        Assert.Equal(new[] { "left", "right" }, lookedUp[0].Select(entry => entry.Id));
        Assert.Equal(new[] { "left", "right" }, lookedUp[1].Select(entry => entry.Id));
        Assert.Empty(lookedUp[2]);
        Assert.Equal("right", Assert.Single(lookedUp[3]).Id);
        var keyCount = sets.Sum(set => set.Count);
        // One chunk is a drop, a create, one insert, the select and a drop. The extra key needs another insert.
        Assert.True(pages.Commands < keyCount);
        Assert.True(pages.Commands > 5);
    }

    [Fact]
    public async Task A_sqlite_batch_that_fails_inside_the_transaction_keeps_the_finished_rows_and_a_retry_finishes()
    {
        var backend = Open();
        var start = Now();
        var later = start.AddSeconds(61);
        var requests = Enumerable.Range(0, 5).Select(i => Claim(i)).ToList();
        backend.StopBatchAfter = done =>
        {
            if (done == 2)
            {
                throw new IOException("the disk stopped");
            }
        };

        var claimError = await Assert.ThrowsAsync<BatchFailedException<ClaimResult>>(() => backend.ClaimBatchAsync(requests, start).AsTask());
        Assert.IsType<IOException>(claimError.InnerException);
        Assert.Equal(2, claimError.Completed.Count);
        Assert.All(claimError.Completed, result => Assert.Equal(ClaimStatus.Claimed, result.Status));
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

        var held = Enumerable.Range(10, 4).Select(i => Claim(i)).ToArray();
        var claims = new List<ClaimResult>();
        foreach (var request in held)
        {
            claims.Add(await backend.ClaimAsync(request, start));
        }

        var commits = Commits(held, claims);
        backend.StopBatchAfter = done =>
        {
            if (done == 2)
            {
                throw new IOException("the disk stopped");
            }
        };
        var commitError = await Assert.ThrowsAsync<BatchFailedException<CommitStatus>>(() => backend.CommitBatchAsync(commits).AsTask());
        Assert.IsType<IOException>(commitError.InnerException);
        Assert.Equal(2, commitError.Completed.Count);
        Assert.All(commitError.Completed, status => Assert.Equal(CommitStatus.Committed, status));
        for (var i = 0; i < held.Length; i++)
        {
            var found = await backend.FindCommittedAsync(Scope, held[i].ExactHash);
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
        var rejected = await backend.CommitAsync(Commit(never, "none"));
        Assert.Equal(CommitStatus.NotHeld, rejected);
        Assert.Null(await backend.FindCommittedAsync(Scope, never.ExactHash));

        var stillPending = await backend.ListExpiredClaimsAsync(Scope, later, 10);
        Assert.Equal(2, stillPending.Count);
        Assert.Equal(
            held.Skip(2).Select(request => request.Id.Value).OrderBy(id => id, StringComparer.Ordinal).ToArray(),
            stillPending.Select(claim => claim.Id.Value).OrderBy(id => id, StringComparer.Ordinal).ToArray());
        Assert.All(stillPending, claim => Assert.False(string.IsNullOrEmpty(claim.LeaseToken)));
        Assert.DoesNotContain(stillPending, claim => claim.Id == held[0].Id || claim.Id == held[1].Id);
        foreach (var claim in stillPending)
        {
            Assert.False(await backend.RemoveExpiredClaimAsync(claim with { LeaseToken = "not-the-token" }, later));
        }

        backend.StopBatchAfter = null;
        var finished = await backend.CommitBatchAsync(commits);
        Assert.Equal(CommitStatus.AlreadyCommitted, finished[0]);
        Assert.Equal(CommitStatus.AlreadyCommitted, finished[1]);
        Assert.Equal(CommitStatus.Committed, finished[2]);
        Assert.Equal(CommitStatus.Committed, finished[3]);
        foreach (var request in held)
        {
            Assert.Equal(request.Id, await backend.FindCommittedAsync(Scope, request.ExactHash));
        }

        Assert.Empty(await backend.ListExpiredClaimsAsync(Scope, later.AddHours(1), 10));

        var blocked = Open();
        await blocked.BeginAsync("tenant-b");
        var across = new[]
        {
            Claim(1, "tenant-ok"),
            Claim(2, "tenant-b"),
        };
        var blockedError = await Assert.ThrowsAsync<BatchFailedException<ClaimResult>>(() => blocked.ClaimBatchAsync(across, start).AsTask());
        Assert.IsType<MigrationInProgressException>(blockedError.InnerException);
        Assert.Equal(ClaimStatus.Claimed, Assert.Single(blockedError.Completed).Status);
        Assert.Equal(across[0].Id, (await blocked.ListExpiredClaimsAsync("tenant-ok", later, 10)).Single().Id);
        Assert.Null(await blocked.FindHashByTextIdAsync("tenant-b", across[1].Id));
    }

    private SqliteFingerprintBackend Open()
    {
        var file = new TempSqlite();
        _files.Add(file);
        return new SqliteFingerprintBackend(file.ConnectionString);
    }

    private static async Task<Count> CountAsync(Func<Task> work)
    {
        using var scope = SqliteCommandCounter.Start();
        await work();
        return new Count(scope.Commands, scope.Transactions);
    }

    private static RechunkOptions BothStages()
    {
        var options = new RechunkOptions();
        options.SimHash.Enabled = true;
        options.MinHash.Enabled = true;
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

    private readonly record struct Count(int Commands, int Transactions);
}
