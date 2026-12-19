using System.Text;

namespace Rechunk.Chaos.Tests;

public sealed class SqliteChaosVectorSinkTests : IDisposable
{
    private readonly string _directory = Path.Combine(Path.GetTempPath(), "rechunk-chaos-" + Guid.NewGuid().ToString("N"));
    private readonly string _path;

    public SqliteChaosVectorSinkTests()
    {
        Directory.CreateDirectory(_directory);
        _path = Path.Combine(_directory, "vectors.db");
    }

    [Fact]
    public async Task A_second_instance_reads_vectors_committed_by_the_first()
    {
        var alpha = Chunk("docs", "alpha", 1f, "alpha-text");
        var beta = Chunk("other", "beta", 2f, "beta-text");
        await using (var writer = Open())
        {
            await writer.UpsertAsync(new[] { alpha, beta });
            Assert.Equal(_path, writer.DatabasePath);
        }

        await using (var reader = Open())
        {
            Assert.Equal(2, await reader.CountAsync());
            Assert.Equal(1, await reader.CountAsync("docs"));
            Assert.Equal(new[] { "alpha" }, await IdsAsync(reader, "docs"));
            var stored = await reader.FindAsync("docs", new ChunkId("alpha"));
            Assert.NotNull(stored);
            Assert.Equal(alpha.Document, stored!.Document);
            Assert.Equal(alpha.Revision, stored.Revision);
            Assert.Equal(alpha.Text, stored.Text);
            Assert.Equal(alpha.EmbeddingModel, stored.EmbeddingModel);
            Assert.Equal(alpha.Language, stored.Language);
            Assert.Equal(alpha.Vector.ToArray(), stored.Vector.ToArray());
            Assert.Equal(new[] { "beta" }, await IdsAsync(reader, "other"));
        }

        AssertWalHeader(_path);
    }

    [Fact]
    public async Task Upsert_of_an_existing_id_keeps_one_row()
    {
        await using var sink = Open();
        await sink.UpsertAsync(new[]
        {
            Chunk("docs", "a", 1f, "first"),
            Chunk("docs", "a", 2f, "second"),
            Chunk("docs", "b", 3f, "b"),
        });
        await sink.UpsertAsync(new[] { Chunk("docs", "a", 9f, "third") });

        Assert.Equal(2, await sink.CountAsync());
        Assert.Equal(2, await sink.CountAsync("docs"));
        Assert.Equal(new[] { "a", "b" }, await IdsAsync(sink, "docs"));
        var updated = await sink.FindAsync("docs", new ChunkId("a"));
        Assert.NotNull(updated);
        Assert.Equal("third", updated!.Text);
        Assert.Equal(9f, updated.Vector.Span[0]);
        Assert.Equal(3f, (await sink.FindAsync("docs", new ChunkId("b")))!.Vector.Span[0]);
    }

    [Fact]
    public async Task Delete_is_idempotent_for_missing_and_repeated_ids()
    {
        await using var sink = Open();
        await sink.UpsertAsync(Array.Empty<EmbeddedChunk>());
        await sink.DeleteAsync("docs", Array.Empty<ChunkId>());
        await sink.DeleteAsync("docs", new ChunkId("missing"));
        await sink.DeleteAsync("docs", new[] { new ChunkId("missing"), new ChunkId("also-missing") });

        await sink.UpsertAsync(new[]
        {
            Chunk("docs", "a", 1f),
            Chunk("docs", "b", 2f),
            Chunk("other", "a", 3f),
        });
        await sink.DeleteAsync("docs", new ChunkId("a"));
        await sink.DeleteAsync("docs", new ChunkId("a"));
        await sink.DeleteAsync("docs", new[] { new ChunkId("b"), new ChunkId("missing") });

        Assert.Equal(0, await sink.CountAsync("docs"));
        Assert.Equal(1, await sink.CountAsync("other"));
        Assert.Equal(1, await sink.CountAsync());
        Assert.Empty(await IdsAsync(sink, "docs"));
        Assert.Equal(3f, (await sink.FindAsync("other", new ChunkId("a")))!.Vector.Span[0]);
    }

    [Fact]
    public async Task Concurrent_connections_upsert_and_delete_without_lock_failures()
    {
        var expected = new HashSet<string>(StringComparer.Ordinal);
        await using (var setup = Open())
        {
            var seed = new List<EmbeddedChunk> { Chunk("other", "keep", 1f) };
            for (var i = 0; i < 10; i++)
            {
                seed.Add(Chunk("docs", "seed-" + i, i));
                expected.Add("seed-" + i);
            }

            await setup.UpsertAsync(seed);
        }

        expected.Add("shared");
        var tasks = new List<Task>();
        for (var worker = 0; worker < 4; worker++)
        {
            var id = worker;
            tasks.Add(Task.Run(async () =>
            {
                await using var sink = Open();
                var rows = new List<EmbeddedChunk>();
                for (var n = 0; n < 8; n++)
                {
                    rows.Add(Chunk("docs", "w" + id + "-" + n, id));
                }

                await sink.UpsertAsync(rows);
                if (id % 2 == 0)
                {
                    await sink.DeleteAsync("docs", new[]
                    {
                        new ChunkId("seed-" + id),
                        new ChunkId("seed-" + (id + 1)),
                        new ChunkId("missing-" + id),
                    });
                }
            }));
        }

        tasks.Add(HammerAsync("left"));
        tasks.Add(HammerAsync("right"));
        await Task.WhenAll(tasks);

        for (var worker = 0; worker < 4; worker++)
        {
            for (var n = 0; n < 8; n++)
            {
                expected.Add("w" + worker + "-" + n);
            }

            if (worker % 2 == 0)
            {
                expected.Remove("seed-" + worker);
                expected.Remove("seed-" + (worker + 1));
            }
        }

        await using var check = Open();
        Assert.Equal(expected.OrderBy(id => id, StringComparer.Ordinal), await IdsAsync(check, "docs"));
        Assert.Equal(expected.Count, await check.CountAsync("docs"));
        Assert.Equal(1, await check.CountAsync("other"));
        Assert.Equal(expected.Count + 1, await check.CountAsync());
        var shared = await check.FindAsync("docs", new ChunkId("shared"));
        Assert.NotNull(shared);
        Assert.True(
            shared!.Text.StartsWith("left-", StringComparison.Ordinal) || shared.Text.StartsWith("right-", StringComparison.Ordinal),
            shared.Text);

        Task HammerAsync(string prefix) => Task.Run(async () =>
        {
            await using var sink = Open();
            for (var n = 0; n < 8; n++)
            {
                await sink.UpsertAsync(new[] { Chunk("docs", "shared", n, prefix + "-" + n) });
                await sink.DeleteAsync("docs", new ChunkId("absent-" + prefix + "-" + n));
            }
        });
    }

    [Fact]
    public async Task A_cancelled_call_leaves_committed_rows_in_place()
    {
        await using var sink = Open();
        await sink.UpsertAsync(new[] { Chunk("docs", "keep", 1f) });
        using var cts = new CancellationTokenSource();
        cts.Cancel();

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
            sink.UpsertAsync(new[] { Chunk("docs", "nope", 2f) }, cts.Token).AsTask());
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
            sink.DeleteAsync("docs", new ChunkId("keep"), cts.Token).AsTask());

        Assert.Equal(new[] { "keep" }, await IdsAsync(sink, "docs"));
        Assert.Equal(1, await sink.CountAsync());
    }

    public void Dispose()
    {
        if (Directory.Exists(_directory))
        {
            Directory.Delete(_directory, recursive: true);
        }
    }

    private SqliteChaosVectorSink Open() => new(_path);

    private static EmbeddedChunk Chunk(string scope, string id, float marker, string? text = null) =>
        new(
            new ChunkId(id),
            new DocumentId("document-" + id),
            4,
            text ?? "text-" + id,
            new[] { marker, marker + 0.5f },
            "chaos-model",
            scope,
            "en");

    private static async Task<List<string>> IdsAsync(SqliteChaosVectorSink sink, string scope)
    {
        var ids = new List<string>();
        await foreach (var id in sink.ListIdsAsync(scope))
        {
            ids.Add(id.Value);
        }

        return ids;
    }

    private static void AssertWalHeader(string path)
    {
        using var stream = File.OpenRead(path);
        var header = new byte[20];
        Assert.Equal(header.Length, stream.Read(header, 0, header.Length));
        Assert.Equal("SQLite format 3", Encoding.ASCII.GetString(header, 0, 15));
        Assert.Equal(0, header[15]);
        Assert.Equal(2, header[18]);
        Assert.Equal(2, header[19]);
    }
}
