using System.Security.Cryptography;
using System.Text;
using Microsoft.Data.Sqlite;
using Rechunk.Storage.Sqlite;
using Rechunk.Storage.SqlServer;

namespace Rechunk.Core.Tests.Store;

public class LeaseRenewalPipelineTests
{
    private static readonly TimeSpan Lease = TimeSpan.FromMilliseconds(1500);
    private static readonly TimeSpan Interval = TimeSpan.FromMilliseconds(250);
    private static readonly TimeSpan PastLease = TimeSpan.FromMilliseconds(1900);

    [Fact]
    public async Task A_slow_embed_keeps_its_lease_so_another_worker_does_not_embed_it()
    {
        var embedder = new HoldingEmbedder();
        var otherEmbedder = new ScriptedEmbedder();
        var letters = new InMemoryDeadLetterStore();
        var (ingestor, store) = Open(embedder, new RecordingSink(), letters, renew: true);
        var (other, _) = Open(otherEmbedder, new RecordingSink(), letters, renew: true, store);
        var text = "The slow embedder holds this chunk past the original lease.";
        var running = ingestor.IngestAsync(Request("worker-a", text));

        try
        {
            await embedder.Started.WaitAsync(TimeSpan.FromSeconds(5));
            await Task.Delay(PastLease);

            var blocked = await other.IngestAsync(Request("worker-b", text));
            Assert.Equal(1, blocked.InFlight);
            Assert.Equal(0, otherEmbedder.Calls);
        }
        finally
        {
            embedder.Release();
        }

        var done = await running;
        Assert.Equal(1, done.Embedded);
        Assert.Equal(0, done.LostClaims);
        Assert.True(done.IsComplete);
        Assert.Equal(1, embedder.Calls);
        Assert.NotNull(await store.Exact.FindAsync("tenant-a", Hash(text)));
    }

    [Fact]
    public async Task A_slow_embed_that_fails_releases_the_claim_it_kept_alive()
    {
        var embedder = new HoldingEmbedder { Error = new InvalidOperationException("the model is down") };
        var otherEmbedder = new ScriptedEmbedder();
        var letters = new InMemoryDeadLetterStore();
        var (ingestor, store) = Open(embedder, new RecordingSink(), letters, renew: true);
        var (other, _) = Open(otherEmbedder, new RecordingSink(), letters, renew: true, store);
        var text = "This embed fails after the original lease would have ended.";
        var running = ingestor.IngestAsync(Request("worker-a", text));

        try
        {
            await embedder.Started.WaitAsync(TimeSpan.FromSeconds(5));
            await Task.Delay(PastLease);

            var blocked = await other.IngestAsync(Request("worker-b", text));
            Assert.Equal(1, blocked.InFlight);
            Assert.Equal(0, otherEmbedder.Calls);
        }
        finally
        {
            embedder.Release();
        }

        var done = await running;
        Assert.Equal(1, done.DeadLetterCount);
        Assert.Equal(0, done.Embedded);
        Assert.Null(await store.Exact.FindAsync("tenant-a", Hash(text)));

        var retry = await other.IngestAsync(Request("worker-c", text));
        Assert.Equal(1, retry.Embedded);
        Assert.Equal(0, retry.InFlight);
    }

    [Fact]
    public async Task Cancelling_a_slow_embed_gives_the_renewed_claim_back()
    {
        var embedder = new HoldingEmbedder();
        var otherEmbedder = new ScriptedEmbedder();
        var letters = new InMemoryDeadLetterStore();
        var (ingestor, store) = Open(embedder, new RecordingSink(), letters, renew: true);
        var (other, _) = Open(otherEmbedder, new RecordingSink(), letters, renew: true, store);
        var text = "Cancel this embed after the lease has been renewed.";
        using var cts = new CancellationTokenSource();
        var running = ingestor.IngestAsync(Request("worker-a", text), cts.Token);

        try
        {
            await embedder.Started.WaitAsync(TimeSpan.FromSeconds(5));
            await Task.Delay(PastLease);

            var blocked = await other.IngestAsync(Request("worker-b", text));
            Assert.Equal(1, blocked.InFlight);
            cts.Cancel();
        }
        finally
        {
            embedder.Release();
            cts.Cancel();
        }

        await Assert.ThrowsAnyAsync<OperationCanceledException>(async () => await running);
        Assert.Null(await store.Exact.FindAsync("tenant-a", Hash(text)));

        var retry = await other.IngestAsync(Request("worker-c", text));
        Assert.Equal(1, retry.Embedded);
        Assert.Equal(0, retry.InFlight);
    }

    [Fact]
    public async Task With_renewal_off_a_slow_embed_loses_the_lease_and_does_not_overwrite_the_next_worker()
    {
        var first = new HoldingEmbedder();
        var second = new HoldingEmbedder();
        var letters = new InMemoryDeadLetterStore();
        var lease = TimeSpan.FromMilliseconds(400);
        var (ingestor, store) = Open(first, new RecordingSink(), letters, renew: false, lease: lease);
        var (other, _) = Open(second, new RecordingSink(), letters, renew: false, store: store, lease: lease);
        var text = "No heartbeat, so the second worker takes the chunk.";
        var running = ingestor.IngestAsync(Request("worker-a", text)).AsTask();
        Task<IngestResult>? taken = null;

        try
        {
            await first.Started.WaitAsync(TimeSpan.FromSeconds(5));
            await Task.Delay(TimeSpan.FromMilliseconds(800));
            taken = other.IngestAsync(Request("worker-b", text)).AsTask();
            await second.Started.WaitAsync(TimeSpan.FromSeconds(5));
            first.Release();
            var lost = await running;
            Assert.Equal(1, lost.LostClaims);
            Assert.Null(await store.Exact.FindAsync("tenant-a", Hash(text)));

            second.Release();
            var done = await taken;
            Assert.Equal(1, done.Embedded);
            Assert.Equal(1, first.Calls);
            Assert.Equal(1, second.Calls);
            Assert.NotNull(await store.Exact.FindAsync("tenant-a", Hash(text)));
        }
        finally
        {
            first.Release();
            second.Release();
            try
            {
                await running;
            }
            catch (Exception)
            {
                // the assertion above is the one that should fail the test
            }

            if (taken is not null)
            {
                try
                {
                    await taken;
                }
                catch (Exception)
                {
                    // same as above
                }
            }
        }
    }

    private static (ChunkIngestor Ingestor, InMemoryFingerprintStore Store) Open(
        IChunkEmbedder embedder,
        IVectorSink sink,
        IDeadLetterStore letters,
        bool renew,
        InMemoryFingerprintStore? store = null,
        TimeSpan? lease = null)
    {
        var duration = lease ?? Lease;
        store ??= new InMemoryFingerprintStore(new RechunkOptions(), TimeProvider.System);
        var pipeline = RechunkPipeline.CreateBuilder()
            .UseFingerprintStore(store)
            .Configure(o =>
            {
                o.Store.LeaseDuration = duration;
                o.Store.LeaseRenewInterval = Interval;
                o.Store.AutoRenewLeases = renew;
                o.Failures.MaxAttempts = 1;
                o.Failures.RetryDelay = TimeSpan.Zero;
            })
            .Build();
        return (new ChunkIngestor(pipeline, embedder, sink, letters, time: TimeProvider.System), store);
    }

    private static IngestRequest Request(string holder, string text) =>
        new("tenant-a", new DocumentId("doc-1"), new[] { new ChunkInput(0, text) }, holder);

    private static byte[] Hash(string text) => SHA256.HashData(Encoding.UTF8.GetBytes(text));

    private sealed class HoldingEmbedder : IChunkEmbedder
    {
        private readonly TaskCompletionSource _started = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private readonly TaskCompletionSource _release = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public string ModelId => "test-model";

        public int Calls;

        public Exception? Error { get; set; }

        public Task Started => _started.Task;

        public void Release() => _release.TrySetResult();

        public async ValueTask<IReadOnlyList<ReadOnlyMemory<float>>> EmbedAsync(IReadOnlyList<string> texts, CancellationToken ct = default)
        {
            Interlocked.Increment(ref Calls);
            _started.TrySetResult();
            await _release.Task.WaitAsync(ct).ConfigureAwait(false);
            if (Error is not null)
            {
                throw Error;
            }

            ct.ThrowIfCancellationRequested();
            IReadOnlyList<ReadOnlyMemory<float>> vectors = texts.Select(_ => (ReadOnlyMemory<float>)new float[] { 1f }).ToList();
            return vectors;
        }
    }
}

public class LeaseSchemaTests
{
    [Fact]
    public async Task An_040_exact_table_gains_lease_token_and_still_commits()
    {
        var path = Path.Combine(Path.GetTempPath(), "rechunk-upgrade-" + Guid.NewGuid().ToString("N") + ".db");
        var connectionString = "Data Source=" + path;
        try
        {
            await using (var connection = new SqliteConnection(connectionString))
            {
                await connection.OpenAsync();
                await using var create = connection.CreateCommand();
                create.CommandText = """
                    CREATE TABLE rechunk_exact (
                        scope        TEXT    NOT NULL,
                        hash         BLOB    NOT NULL,
                        chunk        TEXT    NOT NULL,
                        committed    INTEGER NOT NULL,
                        holder       TEXT    NOT NULL,
                        lease_until  INTEGER NOT NULL,
                        hash_version INTEGER NOT NULL DEFAULT 1,
                        key_version  INTEGER NOT NULL DEFAULT 0,
                        text_id      TEXT    NOT NULL DEFAULT '',
                        PRIMARY KEY (scope, hash)
                    ) WITHOUT ROWID;
                    """;
                await create.ExecuteNonQueryAsync();

                var hash = SHA256.HashData(Encoding.UTF8.GetBytes("old"));
                await using var insert = connection.CreateCommand();
                insert.CommandText = """
                    INSERT INTO rechunk_exact (scope, hash, chunk, committed, holder, lease_until, hash_version, key_version, text_id)
                    VALUES ('tenant-a', $hash, 'id-old', 0, 'w1', $lease, 1, 0, 'id-old')
                    """;
                insert.Parameters.AddWithValue("$hash", hash);
                insert.Parameters.AddWithValue("$lease", DateTimeOffset.UtcNow.AddMinutes(5).UtcTicks);
                await insert.ExecuteNonQueryAsync();
            }

            var store = new BackedFingerprintStore(new SqliteFingerprintBackend(connectionString), new RechunkOptions(), TimeProvider.System);
            var fresh = new ClaimRequest("tenant-a", new ChunkId("id-new"), SHA256.HashData(Encoding.UTF8.GetBytes("new")), "w2", TimeSpan.FromSeconds(60));
            var claimed = await store.ClaimAsync(fresh);
            Assert.Equal(ClaimStatus.Claimed, claimed.Status);
            Assert.False(string.IsNullOrEmpty(claimed.LeaseToken));
            Assert.True(await store.TryRenewLeaseAsync(new RenewLeaseRequest("tenant-a", fresh.Id, fresh.ExactHash, "w2", claimed.LeaseToken!, TimeSpan.FromSeconds(60))));

            await using (var connection = new SqliteConnection(connectionString))
            {
                await connection.OpenAsync();
                var names = new List<string>();
                await using (var info = connection.CreateCommand())
                {
                    info.CommandText = "PRAGMA table_info(rechunk_exact);";
                    await using var reader = await info.ExecuteReaderAsync();
                    while (await reader.ReadAsync())
                    {
                        names.Add(reader.GetString(1));
                    }
                }

                Assert.Contains("lease_token", names);
                await using var read = connection.CreateCommand();
                read.CommandText = "SELECT lease_token FROM rechunk_exact WHERE chunk = 'id-old'";
                Assert.Equal(string.Empty, await read.ExecuteScalarAsync() as string);
            }

            var oldHash = SHA256.HashData(Encoding.UTF8.GetBytes("old"));
            Assert.Equal(
                CommitStatus.Committed,
                await store.CommitAsync(new CommitRequest("tenant-a", new ChunkId("id-old"), oldHash, "w1")));
            Assert.Equal(new ChunkId("id-old"), await store.Exact.FindAsync("tenant-a", oldHash));

            var again = new BackedFingerprintStore(new SqliteFingerprintBackend(connectionString), new RechunkOptions(), TimeProvider.System);
            Assert.Equal(new ChunkId("id-old"), await again.Exact.FindAsync("tenant-a", oldHash));
        }
        finally
        {
            SqliteConnection.ClearAllPools();
            TryDelete(path);
        }
    }

    [Fact]
    public async Task Opening_a_table_that_already_has_lease_token_is_safe()
    {
        var path = Path.Combine(Path.GetTempPath(), "rechunk-upgrade-" + Guid.NewGuid().ToString("N") + ".db");
        var connectionString = "Data Source=" + path;
        try
        {
            await using (var connection = new SqliteConnection(connectionString))
            {
                await connection.OpenAsync();
                await using var create = connection.CreateCommand();
                create.CommandText = """
                    CREATE TABLE rechunk_exact (
                        scope        TEXT    NOT NULL,
                        hash         BLOB    NOT NULL,
                        chunk        TEXT    NOT NULL,
                        committed    INTEGER NOT NULL,
                        holder       TEXT    NOT NULL,
                        lease_until  INTEGER NOT NULL,
                        hash_version INTEGER NOT NULL DEFAULT 1,
                        key_version  INTEGER NOT NULL DEFAULT 0,
                        text_id      TEXT    NOT NULL DEFAULT '',
                        PRIMARY KEY (scope, hash)
                    ) WITHOUT ROWID;
                    """;
                await create.ExecuteNonQueryAsync();
                await using var alter = connection.CreateCommand();
                alter.CommandText = "ALTER TABLE rechunk_exact ADD COLUMN lease_token TEXT NOT NULL DEFAULT '';";
                await alter.ExecuteNonQueryAsync();
            }

            var store = new BackedFingerprintStore(new SqliteFingerprintBackend(connectionString));
            var claim = new ClaimRequest("tenant-a", new ChunkId("id-a"), SHA256.HashData(Encoding.UTF8.GetBytes("a")), "w1", TimeSpan.FromSeconds(30));
            var result = await store.ClaimAsync(claim);
            Assert.Equal(ClaimStatus.Claimed, result.Status);
            Assert.False(string.IsNullOrEmpty(result.LeaseToken));
        }
        finally
        {
            SqliteConnection.ClearAllPools();
            TryDelete(path);
        }
    }

    [Fact]
    public void The_sql_server_script_adds_lease_token_for_a_new_table_and_an_old_one()
    {
        var embedded = SqlServerFingerprintBackend.SchemaSql;
        Assert.Contains("lease_token   NVARCHAR(64)   NOT NULL CONSTRAINT df_exact_lease_token DEFAULT N''", embedded, StringComparison.Ordinal);
        Assert.Contains("IF COL_LENGTH(N'{{SCHEMA}}.exact', N'lease_token') IS NULL", embedded, StringComparison.Ordinal);
        Assert.Contains("ALTER TABLE [{{SCHEMA}}].[exact] ADD lease_token NVARCHAR(64) NOT NULL CONSTRAINT df_exact_lease_token DEFAULT N''", embedded, StringComparison.Ordinal);

        var docs = File.ReadAllText(FindRepoFile(Path.Combine("docs", "sqlserver-schema.sql")));
        Assert.Contains("IF COL_LENGTH(N'rechunk.exact', N'lease_token') IS NULL", docs, StringComparison.Ordinal);
        Assert.Contains("ALTER TABLE [rechunk].[exact] ADD lease_token NVARCHAR(64) NOT NULL CONSTRAINT df_exact_lease_token DEFAULT N''", docs, StringComparison.Ordinal);
    }

    private static void TryDelete(string path)
    {
        foreach (var suffix in new[] { string.Empty, "-wal", "-shm" })
        {
            try
            {
                File.Delete(path + suffix);
            }
            catch (IOException)
            {
                // a temp file that stays behind is not worth failing a test for
            }
        }
    }

    private static string FindRepoFile(string relative)
    {
        var dir = new DirectoryInfo(AppContext.BaseDirectory);
        while (dir is not null)
        {
            var candidate = Path.Combine(dir.FullName, relative);
            if (File.Exists(candidate))
            {
                return candidate;
            }

            dir = dir.Parent;
        }

        throw new FileNotFoundException(relative);
    }
}
