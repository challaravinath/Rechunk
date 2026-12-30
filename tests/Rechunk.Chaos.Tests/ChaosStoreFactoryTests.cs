using System.Security.Cryptography;
using System.Text;

namespace Rechunk.Chaos.Tests;

public sealed class ChaosStoreFactoryTests : IDisposable
{
    private readonly string _directory = Path.Combine(Path.GetTempPath(), "rechunk-chaos-factory-" + Guid.NewGuid().ToString("N"));

    public ChaosStoreFactoryTests() => Directory.CreateDirectory(_directory);

    [Theory]
    [InlineData("sqlite", ChaosStoreBackend.Sqlite)]
    [InlineData("SQLITE", ChaosStoreBackend.Sqlite)]
    [InlineData(" redis ", ChaosStoreBackend.Redis)]
    [InlineData("Redis", ChaosStoreBackend.Redis)]
    [InlineData("sqlserver", ChaosStoreBackend.SqlServer)]
    [InlineData("SQLSERVER", ChaosStoreBackend.SqlServer)]
    [InlineData("sql-server", ChaosStoreBackend.SqlServer)]
    [InlineData("SQL-Server", ChaosStoreBackend.SqlServer)]
    public void Parse_accepts_known_backend_names(string value, ChaosStoreBackend expected)
    {
        Assert.True(ChaosStoreBackends.TryParse(value, out var parsed));
        Assert.Equal(expected, parsed);
        Assert.Equal(expected, ChaosStoreBackends.Parse(value));
    }

    [Theory]
    [InlineData(null)]
    [InlineData("")]
    [InlineData("   ")]
    [InlineData("memory")]
    [InlineData("postgres")]
    [InlineData("sql server")]
    [InlineData("sqlite3")]
    public void Parse_rejects_unknown_backend_names(string? value)
    {
        Assert.False(ChaosStoreBackends.TryParse(value, out _));
        var error = Assert.Throws<ArgumentException>(() => ChaosStoreBackends.Parse(value));
        Assert.Equal("value", error.ParamName);
    }

    [Theory]
    [InlineData(ChaosStoreBackend.Sqlite)]
    [InlineData(ChaosStoreBackend.Redis)]
    [InlineData(ChaosStoreBackend.SqlServer)]
    public void Validate_accepts_a_complete_config_for_each_backend(ChaosStoreBackend backend)
    {
        var config = ValidConfig(backend);
        config.Validate();
        Assert.Equal(ChaosStoreConfig.DefaultClaimLeaseDuration, config.ClaimLeaseDuration);
    }

    [Theory]
    [InlineData("")]
    [InlineData("   ")]
    public void Validate_rejects_a_blank_connection_string(string connectionString)
    {
        var config = ValidConfig(ChaosStoreBackend.Sqlite) with { ConnectionString = connectionString };
        var error = Assert.Throws<ArgumentException>(config.Validate);
        Assert.Equal("ConnectionString", error.ParamName);
    }

    [Theory]
    [InlineData("")]
    [InlineData("   ")]
    public void Validate_rejects_a_blank_vector_path(string vectorDbPath)
    {
        var config = ValidConfig(ChaosStoreBackend.Redis) with { VectorDbPath = vectorDbPath };
        var error = Assert.Throws<ArgumentException>(config.Validate);
        Assert.Equal("VectorDbPath", error.ParamName);
    }

    [Fact]
    public void Validate_rejects_an_in_memory_vector_path()
    {
        var config = ValidConfig(ChaosStoreBackend.Sqlite) with { VectorDbPath = Path.Combine(_directory, ":memory:") };
        var error = Assert.Throws<ArgumentException>(config.Validate);
        Assert.Equal("VectorDbPath", error.ParamName);
    }

    [Theory]
    [InlineData(0)]
    [InlineData(-1)]
    public void Validate_rejects_a_non_positive_lease(int seconds)
    {
        var config = ValidConfig(ChaosStoreBackend.SqlServer) with { ClaimLeaseDuration = TimeSpan.FromSeconds(seconds) };
        var error = Assert.Throws<ArgumentOutOfRangeException>(config.Validate);
        Assert.Equal("ClaimLeaseDuration", error.ParamName);
    }

    [Fact]
    public void Validate_rejects_a_blank_key_prefix()
    {
        var config = ValidConfig(ChaosStoreBackend.Redis) with { KeyPrefix = "  " };
        var error = Assert.Throws<ArgumentException>(config.Validate);
        Assert.Equal("KeyPrefix", error.ParamName);
    }

    [Fact]
    public async Task CreateAsync_rejects_invalid_config_before_opening_files()
    {
        var storePath = Path.Combine(_directory, "missing-store.db");
        var vectorPath = Path.Combine(_directory, "missing-vectors.db");
        var config = new ChaosStoreConfig
        {
            Backend = ChaosStoreBackend.Sqlite,
            ConnectionString = storePath,
            VectorDbPath = vectorPath,
            ClaimLeaseDuration = TimeSpan.Zero,
        };

        await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() => ChaosStoreFactory.CreateAsync(config));
        Assert.False(File.Exists(storePath));
        Assert.False(File.Exists(vectorPath));
    }

    [Fact]
    public async Task CreateAsync_honors_a_cancelled_token()
    {
        using var cts = new CancellationTokenSource();
        cts.Cancel();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
            ChaosStoreFactory.CreateAsync(ValidConfig(ChaosStoreBackend.Sqlite), cts.Token));
    }

    [Fact]
    public async Task Sqlite_bundle_writes_reads_and_releases_its_files()
    {
        var storePath = Path.Combine(_directory, "store.db");
        var vectorPath = Path.Combine(_directory, "vectors.db");
        var config = new ChaosStoreConfig
        {
            Backend = ChaosStoreBackend.Sqlite,
            ConnectionString = storePath,
            VectorDbPath = vectorPath,
            ClaimLeaseDuration = TimeSpan.FromSeconds(2),
        };

        var hash = SHA256.HashData(Encoding.UTF8.GetBytes("chaos-factory-text"));
        var chunk = new ChunkId("chunk-1");
        var document = new DocumentId("doc-1");
        var at = new DateTimeOffset(2026, 4, 1, 9, 0, 0, TimeSpan.Zero);

        await using (var bundle = await ChaosStoreFactory.CreateAsync(config))
        {
            Assert.Equal(ChaosStoreBackend.Sqlite, bundle.Config.Backend);
            Assert.Equal(TimeSpan.FromSeconds(2), bundle.ClaimLeaseDuration);
            Assert.Null(bundle.KeyPrefix);
            Assert.Null(bundle.Keys);
            Assert.NotNull(bundle.Subjects);
            Assert.NotNull(bundle.Plans);
            Assert.NotNull(bundle.DeadLetters);

            var claim = await bundle.Fingerprints.ClaimAsync(
                new ClaimRequest("docs", chunk, hash, "worker-1", bundle.ClaimLeaseDuration));
            Assert.True(claim.Won);
            var committed = await bundle.Fingerprints.CommitAsync(
                new CommitRequest("docs", chunk, hash, "worker-1") { LeaseToken = claim.LeaseToken });
            Assert.Equal(CommitStatus.Committed, committed.Status);
            Assert.Equal(chunk, await bundle.Fingerprints.Exact.FindAsync("docs", hash));

            var revision = await bundle.Revisions.CommitAsync(new CommitRevisionRequest(
                "docs",
                document,
                0,
                new[] { new ManifestEntry(0, chunk, chunk, "en", 1) },
                at));
            Assert.Equal(CommitRevisionStatus.Committed, revision.Status);
            var manifest = await bundle.Revisions.GetAsync("docs", document);
            Assert.NotNull(manifest);
            Assert.Equal(1, manifest!.Revision);
            Assert.Equal(chunk, manifest.Entries[0].Id);

            await bundle.Vectors.UpsertAsync(new[]
            {
                new EmbeddedChunk(chunk, document, 1, "chaos-factory-text", new[] { 1f, 0.5f }, "chaos-model", "docs", "en"),
            });
            var stored = await bundle.Vectors.FindAsync("docs", chunk);
            Assert.NotNull(stored);
            Assert.Equal("chaos-factory-text", stored!.Text);
            Assert.Equal(1, await bundle.Vectors.CountAsync());
        }

        Assert.True(File.Exists(storePath));
        Assert.True(File.Exists(vectorPath));

        await using (var again = await ChaosStoreFactory.CreateAsync(config with { ConnectionString = "Data Source=" + storePath }))
        {
            Assert.Equal(chunk, await again.Fingerprints.Exact.FindAsync("docs", hash));
            Assert.Equal(1, (await again.Revisions.GetAsync("docs", document))!.Revision);
            Assert.Equal("chaos-factory-text", (await again.Vectors.FindAsync("docs", chunk))!.Text);
        }

        Directory.Delete(_directory, recursive: true);
        Assert.False(Directory.Exists(_directory));
        Directory.CreateDirectory(_directory);
    }

    public void Dispose()
    {
        if (Directory.Exists(_directory))
        {
            Directory.Delete(_directory, recursive: true);
        }
    }

    private ChaosStoreConfig ValidConfig(ChaosStoreBackend backend) => new()
    {
        Backend = backend,
        ConnectionString = backend == ChaosStoreBackend.Sqlite
            ? Path.Combine(_directory, "valid-store.db")
            : "synthetic-chaos-connection",
        VectorDbPath = Path.Combine(_directory, "valid-vectors.db"),
        KeyPrefix = backend == ChaosStoreBackend.Redis ? "rechunk-chaos-test" : null,
    };
}
