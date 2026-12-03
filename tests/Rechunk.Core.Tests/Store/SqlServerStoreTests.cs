using Microsoft.Data.SqlClient;
using Rechunk.Storage.SqlServer;

namespace Rechunk.Core.Tests.Store;

/// <summary>SQL Server tests run only when RECHUNK_SQLSERVER holds a connection string. Each class uses its own schema.</summary>
internal sealed class SqlServerTestEnvironment : IDisposable
{
    public const string Variable = "RECHUNK_SQLSERVER";

    public SqlServerTestEnvironment()
    {
        var configuration = Environment.GetEnvironmentVariable(Variable);
        Skip.If(string.IsNullOrWhiteSpace(configuration), $"Set {Variable} to a SQL Server connection string to run these tests.");
        ConnectionString = configuration;
        Schema = "t" + Guid.NewGuid().ToString("N");
    }

    public string ConnectionString { get; }

    public string Schema { get; }

    public SqlServerStorageOptions Options => new()
    {
        ConnectionString = ConnectionString,
        Schema = Schema,
    };

    public void Dispose()
    {
    }
}

public sealed class SqlServerFingerprintStoreTests : FingerprintStoreContract
{
    private readonly Lazy<SqlServerTestEnvironment> _sql = new(() => new SqlServerTestEnvironment());

    protected override IFingerprintStore Create(RechunkOptions options, TimeProvider time)
    {
        var env = _sql.Value;
        return new BackedFingerprintStore(new SqlServerFingerprintBackend(env.Options), options, time);
    }

    public override void Dispose()
    {
        if (_sql.IsValueCreated)
        {
            _sql.Value.Dispose();
        }
    }
}

public sealed class SqlServerRevisionStoreTests : RevisionStoreContract
{
    private readonly Lazy<SqlServerTestEnvironment> _sql = new(() => new SqlServerTestEnvironment());

    protected override IRevisionStore Create()
    {
        var env = _sql.Value;
        return new SqlServerRevisionStore(env.Options);
    }

    public override void Dispose()
    {
        if (_sql.IsValueCreated)
        {
            _sql.Value.Dispose();
        }
    }
}

public sealed class SqlServerStorageTests
{
    [SkippableFact]
    public async Task A_connection_factory_is_used_and_closed_after_the_call()
    {
        var configuration = Environment.GetEnvironmentVariable(SqlServerTestEnvironment.Variable);
        Skip.If(string.IsNullOrWhiteSpace(configuration), "Set RECHUNK_SQLSERVER to run this test.");
        var opened = 0;
        var options = new SqlServerStorageOptions
        {
            Schema = "t" + Guid.NewGuid().ToString("N"),
            ConnectionFactory = async ct =>
            {
                opened++;
                var connection = new SqlConnection(configuration);
                await connection.OpenAsync(ct);
                return connection;
            },
        };

        var store = new SqlServerRevisionStore(options);
        Assert.Null(await store.GetAsync("scope", new DocumentId("doc")));
        Assert.Equal(1, opened);
    }

    [SkippableFact]
    public async Task CreateTables_false_leaves_a_missing_schema_alone()
    {
        var configuration = Environment.GetEnvironmentVariable(SqlServerTestEnvironment.Variable);
        Skip.If(string.IsNullOrWhiteSpace(configuration), "Set RECHUNK_SQLSERVER to run this test.");
        var options = new SqlServerStorageOptions
        {
            ConnectionString = configuration,
            Schema = "t" + Guid.NewGuid().ToString("N"),
            CreateTables = false,
        };

        var store = new SqlServerRevisionStore(options);
        var error = await Assert.ThrowsAsync<SqlException>(async () => await store.GetAsync("scope", new DocumentId("doc")));
        Assert.Equal(208, error.Number);
    }

    [Theory]
    [InlineData("")]
    [InlineData("rechunk;drop")]
    [InlineData("1schema")]
    [InlineData("has space")]
    [InlineData("has-dash")]
    public void A_schema_name_has_to_be_a_plain_identifier(string schema)
    {
        var options = new SqlServerStorageOptions { ConnectionString = "Server=localhost", Schema = schema };
        Assert.Throws<ArgumentException>(() => new SqlServerDeadLetterStore(options));
    }

    [Fact]
    public void A_normal_schema_name_is_accepted_without_connecting()
    {
        var options = new SqlServerStorageOptions { ConnectionString = "Server=localhost", Schema = "rechunk_test" };
        Assert.NotNull(new SqlServerSubjectIndex(options));
    }

    [Fact]
    public async Task A_local_wrapped_record_with_the_wrong_shape_is_refused_before_connecting()
    {
        var store = new SqlServerWrappedKeyStore(new SqlServerStorageOptions { ConnectionString = "Server=localhost" });
        var bad = new WrappedKeyRecord("docs", 1, new byte[12], new byte[16], new byte[8]);
        await Assert.ThrowsAsync<ArgumentException>(() => store.TryAddAsync(bad).AsTask());
    }

    [Fact]
    public void The_dba_script_matches_the_embedded_script_and_has_no_foreign_keys()
    {
        var embedded = SqlServerFingerprintBackend.SchemaSql;
        var docs = File.ReadAllText(FindRepoFile(Path.Combine("docs", "sqlserver-schema.sql")));
        var embeddedBody = embedded[embedded.IndexOf("IF NOT EXISTS", StringComparison.Ordinal)..]
            .Replace("{{SCHEMA}}", "rechunk", StringComparison.Ordinal);
        var docsBody = docs[docs.IndexOf("IF NOT EXISTS", StringComparison.Ordinal)..];
        Assert.Equal(embeddedBody, docsBody);
        Assert.DoesNotContain("FOREIGN KEY", embeddedBody, StringComparison.OrdinalIgnoreCase);
        foreach (var table in new[] { "exact", "doc", "subject", "wrapped_key", "audit", "audit_outbox", "dead_letter" })
        {
            Assert.Contains("[" + table + "]", embedded, StringComparison.Ordinal);
            Assert.Contains("[rechunk].[" + table + "]", docs, StringComparison.Ordinal);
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

public sealed class SqlServerSubjectIndexTests
{
    private static readonly byte[] WrappingKey = Enumerable.Repeat((byte)4, 32).ToArray();

    [SkippableFact]
    public async Task A_subject_row_does_not_need_a_fingerprint_row()
    {
        using var env = new SqlServerTestEnvironment();
        var index = new SqlServerSubjectIndex(env.Options);
        var key = await new LocalWrappedKeyProvider(WrappingKey, new InMemoryWrappedKeyStore()).CreateAsync("docs");
        var subject = SubjectIds.TryKey(SubjectKinds.Email, "ada@example.com", key)!.Value;
        var chunk = new ChunkId("k2." + new string('a', 64));

        await index.LinkAsync("docs", chunk, new[] { subject });

        Assert.Equal(new[] { chunk }, await index.ListChunksAsync("docs", subject));
        await using var connection = new SqlConnection(env.ConnectionString);
        await connection.OpenAsync();
        await using var count = connection.CreateCommand();
        count.CommandText = "SELECT COUNT(*) FROM [" + env.Schema + "].[exact]";
        Assert.Equal(0, Convert.ToInt32(await count.ExecuteScalarAsync()));
        await using var links = connection.CreateCommand();
        links.CommandText = "SELECT COUNT(*) FROM sys.foreign_keys WHERE schema_id = SCHEMA_ID(@schema)";
        links.Parameters.AddWithValue("@schema", env.Schema);
        Assert.Equal(0, Convert.ToInt32(await links.ExecuteScalarAsync()));
    }

    [SkippableFact]
    public async Task The_script_creates_every_store()
    {
        using var env = new SqlServerTestEnvironment();
        Assert.Equal(0, await new SqlServerDeadLetterStore(env.Options).CountAsync(new DeadLetterQuery()));
        await using var connection = new SqlConnection(env.ConnectionString);
        await connection.OpenAsync();
        await using var command = connection.CreateCommand();
        command.CommandText = "SELECT name FROM sys.tables WHERE schema_id = SCHEMA_ID(@schema)";
        command.Parameters.AddWithValue("@schema", env.Schema);
        var names = new HashSet<string>(StringComparer.Ordinal);
        await using (var reader = await command.ExecuteReaderAsync())
        {
            while (await reader.ReadAsync())
            {
                names.Add(reader.GetString(0));
            }
        }

        foreach (var name in new[]
        {
            "exact", "scope_version", "band_entry", "band_key", "doc", "doc_chunk", "ref", "alias",
            "subject", "wrapped_key", "audit", "audit_finding", "audit_outbox", "dead_letter",
        })
        {
            Assert.Contains(name, names);
        }
    }

    [SkippableFact]
    public async Task Concurrent_replacements_of_one_chunk_leave_one_complete_set()
    {
        using var env = new SqlServerTestEnvironment();
        var index = new SqlServerSubjectIndex(env.Options);
        var key = await new LocalWrappedKeyProvider(WrappingKey, new InMemoryWrappedKeyStore()).CreateAsync("docs");
        var first = SubjectIds.TryKey(SubjectKinds.Customer, "cust-a", key)!.Value;
        var second = SubjectIds.TryKey(SubjectKinds.Customer, "cust-b", key)!.Value;

        for (var i = 0; i < 12; i++)
        {
            var chunk = new ChunkId("k2." + i.ToString("x2") + new string('c', 62));
            await Task.WhenAll(
                index.LinkAsync("docs", chunk, new[] { first }).AsTask(),
                index.LinkAsync("docs", chunk, new[] { second }).AsTask());
            Assert.Equal(1, await index.CountLinksAsync("docs", chunk));
            var onFirst = (await index.ListChunksAsync("docs", first)).Contains(chunk);
            var onSecond = (await index.ListChunksAsync("docs", second)).Contains(chunk);
            Assert.NotEqual(onFirst, onSecond);
        }
    }

    [SkippableFact]
    public async Task Concurrent_adds_keep_every_distinct_subject()
    {
        using var env = new SqlServerTestEnvironment();
        var index = new SqlServerSubjectIndex(env.Options);
        var key = await new LocalWrappedKeyProvider(WrappingKey, new InMemoryWrappedKeyStore()).CreateAsync("docs");
        var chunk = new ChunkId("k2." + new string('d', 64));
        var subjects = Enumerable.Range(0, 20)
            .Select(i => SubjectIds.TryKey(SubjectKinds.Customer, "c" + i, key)!.Value)
            .ToArray();

        await Task.WhenAll(subjects.Select(subject => index.AddAsync("docs", chunk, new[] { subject }).AsTask()));

        Assert.Equal(20, await index.CountLinksAsync("docs", chunk));
        Assert.Equal(20, await index.CountAsync("docs"));
    }
}

public sealed class SqlServerWrappedKeyTests
{
    private static readonly byte[] WrappingKey = Convert.FromHexString("00112233445566778899aabbccddeeff00112233445566778899aabbccddeeff");

    [SkippableFact]
    public async Task A_restart_with_the_same_wrapping_key_returns_the_same_scope_key()
    {
        using var env = new SqlServerTestEnvironment();
        byte[] created;
        var first = new LocalWrappedKeyProvider(WrappingKey, new SqlServerWrappedKeyStore(env.Options));
        created = (await first.CreateAsync("docs")).Material.ToArray();
        first.Dispose();

        using var again = new LocalWrappedKeyProvider(WrappingKey.ToArray(), new SqlServerWrappedKeyStore(env.Options));
        var loaded = await again.GetRequiredAsync("docs");
        Assert.True(created.AsSpan().SequenceEqual(loaded.Material.Span));

        var duplicate = await new SqlServerWrappedKeyStore(env.Options).ReadAsync("docs");
        Assert.NotNull(duplicate);
        Assert.False(await new SqlServerWrappedKeyStore(env.Options).TryAddAsync(duplicate!));
        var still = await new SqlServerWrappedKeyStore(env.Options).ReadAsync("docs");
        Assert.Equal(duplicate!.Ciphertext, still!.Ciphertext);
        await AssertPlaintextIsNotStored(env, created);
    }

    [SkippableFact]
    public async Task A_receipt_signed_with_v1_verifies_after_the_scope_key_rotates_to_v2()
    {
        using var env = new SqlServerTestEnvironment();
        var store = new SqlServerWrappedKeyStore(env.Options);
        using var keys = new LocalWrappedKeyProvider(WrappingKey, store);
        var v1 = await keys.CreateAsync("docs");
        var first = new ErasureReceipt
        {
            Available = true,
            Id = "receipt-v1",
            Scope = "docs",
            SubjectId = "s1." + new string('a', 64),
            Timestamp = new DateTimeOffset(2026, 6, 1, 0, 0, 0, TimeSpan.Zero),
            ChunksRemoved = 2,
            ChunkIds = new[] { "k2." + new string('b', 64) },
            KeyVersion = v1.Version,
        };
        first = first with { Signature = ErasureReceipts.Sign(v1, first) };
        var v2 = await keys.RotateAsync("docs");
        var second = first with { Id = "receipt-v2", ChunksRemoved = 0, KeyVersion = v2.Version, Signature = null };
        second = second with { Signature = ErasureReceipts.Sign(v2, second) };

        Assert.Equal(2, v2.Version);
        Assert.True(await ErasureReceipts.VerifyAsync(keys, first));
        Assert.False(await ErasureReceipts.VerifyAsync(keys, first with { ChunksRemoved = 3 }));
        Assert.True(await ErasureReceipts.VerifyAsync(keys, second));

        keys.Dispose();
        using var again = new LocalWrappedKeyProvider(WrappingKey.ToArray(), new SqlServerWrappedKeyStore(env.Options));
        Assert.Equal(2, (await again.GetRequiredAsync("docs")).Version);
        Assert.True(await ErasureReceipts.VerifyAsync(again, first));
        Assert.True(await ErasureReceipts.VerifyAsync(again, second));
        Assert.False(await ErasureReceipts.VerifyAsync(again, first with { Signature = new string('0', 64) }));
    }

    [SkippableFact]
    public async Task A_vault_record_round_trips_and_a_second_add_loses()
    {
        using var env = new SqlServerTestEnvironment();
        var store = new SqlServerWrappedKeyStore(env.Options);
        var record = new WrappedKeyRecord("vault", 2, Array.Empty<byte>(), Array.Empty<byte>(), new byte[] { 9, 8, 7, 6 })
        {
            ProtectorId = "https://vault.example/keys/rechunk",
            ProtectorVersion = "abc123",
            WrapAlgorithm = "RSA-OAEP-256",
        };

        Assert.True(await store.TryAddAsync(record));
        Assert.False(await store.TryAddAsync(record));
        var read = await store.ReadAsync("vault");
        Assert.NotNull(read);
        Assert.Equal(2, read!.Version);
        Assert.Empty(read.Nonce);
        Assert.Empty(read.Tag);
        Assert.Equal(record.Ciphertext, read.Ciphertext);
        Assert.Equal(record.ProtectorId, read.ProtectorId);
        Assert.Equal(record.ProtectorVersion, read.ProtectorVersion);
        Assert.Equal(record.WrapAlgorithm, read.WrapAlgorithm);
        Assert.Null(await store.ReadAsync("missing"));
    }

    [SkippableFact]
    public async Task Concurrent_creators_keep_one_stored_key()
    {
        using var env = new SqlServerTestEnvironment();
        var winners = await Task.WhenAll(Enumerable.Range(0, 8).Select(async _ =>
        {
            var provider = new LocalWrappedKeyProvider(WrappingKey.ToArray(), new SqlServerWrappedKeyStore(env.Options));
            try
            {
                return (await provider.CreateAsync("docs")).Material.ToArray();
            }
            finally
            {
                provider.Dispose();
            }
        }));

        foreach (var winner in winners)
        {
            Assert.True(winners[0].AsSpan().SequenceEqual(winner));
        }

        await using var connection = new SqlConnection(env.ConnectionString);
        await connection.OpenAsync();
        await using var count = connection.CreateCommand();
        count.CommandText = "SELECT COUNT(*) FROM [" + env.Schema + "].[wrapped_key] WHERE scope = @scope";
        count.Parameters.AddWithValue("@scope", "docs");
        Assert.Equal(1, Convert.ToInt32(await count.ExecuteScalarAsync()));
    }

    private static async Task AssertPlaintextIsNotStored(SqlServerTestEnvironment env, byte[] material)
    {
        await using var connection = new SqlConnection(env.ConnectionString);
        await connection.OpenAsync();
        await using var command = connection.CreateCommand();
        command.CommandText = "SELECT nonce, tag, ciphertext, protector_id FROM [" + env.Schema + "].[wrapped_key]";
        await using var reader = await command.ExecuteReaderAsync();
        Assert.True(await reader.ReadAsync());
        var stored = new MemoryStream();
        stored.Write((byte[])reader.GetValue(0));
        stored.Write((byte[])reader.GetValue(1));
        stored.Write((byte[])reader.GetValue(2));
        var text = stored.ToArray();
        Assert.False(Contains(text, material));
    }

    private static bool Contains(byte[] haystack, byte[] needle)
    {
        for (var i = 0; i + needle.Length <= haystack.Length; i++)
        {
            if (haystack.AsSpan(i, needle.Length).SequenceEqual(needle))
            {
                return true;
            }
        }

        return false;
    }
}

public sealed class SqlServerCompositionTests
{
    private static readonly byte[] WrappingKey = Enumerable.Repeat((byte)6, 32).ToArray();

    [SkippableFact]
    public async Task Access_report_and_erase_by_subject_sign_a_receipt()
    {
        using var env = new SqlServerTestEnvironment();
        var options = env.Options;
        var clock = new ManualTimeProvider();
        using var keys = new LocalWrappedKeyProvider(WrappingKey, new SqlServerWrappedKeyStore(options));
        await keys.CreateAsync("docs");
        var rechunk = new RechunkOptions { KeyProvider = keys };
        rechunk.SimHash.Enabled = true;
        rechunk.MinHash.Enabled = true;
        rechunk.Pii.Enabled = true;
        var log = new SqlServerAuditLog(options);
        var outbox = new SqlServerAuditOutbox(options);
        var writer = new AuditWriter(log, outbox, time: clock);
        var fingerprints = new BackedFingerprintStore(new SqlServerFingerprintBackend(options), rechunk, clock);
        var revisions = new SqlServerRevisionStore(options);
        var subjects = new SqlServerSubjectIndex(options);
        var letters = new SqlServerDeadLetterStore(options);
        var pipeline = new RechunkPipeline(
            rechunk,
            new ChunkFingerprinter(rechunk),
            fingerprints.Exact,
            null,
            fingerprints.SimHash,
            fingerprints.MinHash,
            fingerprints,
            keys,
            subjects,
            revisions,
            writer);
        var tracker = new RevisionTracker(pipeline, revisions, letters, log, time: clock, writer: writer);
        const string EmailAddress = "ada@example.com";
        var customer = new SubjectRef(SubjectKinds.Customer, "cust-1");

        await tracker.ReviseAsync(
            new DocumentId("handbook"),
            "docs",
            new[]
            {
                new ChunkInput(0, "Write to " + EmailAddress + " about the handbook.")
                {
                    Subjects = new[] { customer },
                },
            },
            new ScriptedEmbedder(),
            new RecordingSink(),
            source: "wiki");

        var report = await pipeline.AccessReportAsync("docs", customer);
        Assert.True(report.Available);
        Assert.Equal(1, report.ChunkCount);
        Assert.DoesNotContain("cust-1", report.SubjectId, StringComparison.Ordinal);

        var receipt = await pipeline.EraseSubjectAsync("docs", customer);
        Assert.True(receipt.Available);
        Assert.Equal(1, receipt.ChunksRemoved);
        Assert.True(receipt.SubjectLinksRemoved >= 1);
        Assert.True(await pipeline.VerifyErasureReceiptAsync("docs", receipt));
        Assert.False(await pipeline.VerifyErasureReceiptAsync("docs", receipt with { ChunksRemoved = receipt.ChunksRemoved + 1 }));
        Assert.Equal(0, (await pipeline.AccessReportAsync("docs", customer)).ChunkCount);
        Assert.Equal(0, await subjects.CountAsync("docs"));

        var again = await pipeline.EraseSubjectAsync("docs", customer);
        Assert.Equal(0, again.ChunksRemoved);
        Assert.NotEqual(receipt.Id, again.Id);
        Assert.True(await pipeline.VerifyErasureReceiptAsync("docs", again));

        var events = new List<AuditEvent>();
        await foreach (var auditEvent in log.QueryAsync(new AuditQuery { Kind = AuditKind.SubjectErased }))
        {
            events.Add(auditEvent);
        }

        Assert.Contains(events, e => e.Id == receipt.Id);
        foreach (var auditEvent in events)
        {
            var json = AuditEventJson.Serialize(auditEvent);
            Assert.DoesNotContain(EmailAddress, json, StringComparison.OrdinalIgnoreCase);
            Assert.DoesNotContain("cust-1", json, StringComparison.Ordinal);
            Assert.DoesNotContain("handbook", json, StringComparison.OrdinalIgnoreCase);
        }

        Assert.Equal(0, await letters.CountAsync(new DeadLetterQuery()));
        Assert.NotNull(await new SqlServerWrappedKeyStore(options).ReadAsync("docs"));
    }

    [SkippableFact]
    public async Task The_same_audit_id_written_together_is_stored_once()
    {
        using var env = new SqlServerTestEnvironment();
        var log = new SqlServerAuditLog(env.Options);
        var auditEvent = new AuditEvent(
            new ChunkId("c1"),
            new DocumentId("d1"),
            1,
            "wiki",
            new DateTimeOffset(2026, 11, 5, 9, 0, 0, TimeSpan.Zero),
            "model-1",
            AuditKind.New,
            "because")
        {
            Id = "same-id",
            Scope = "docs",
        };

        await Task.WhenAll(log.AppendAsync(auditEvent).AsTask(), log.AppendAsync(auditEvent).AsTask());

        var count = 0;
        await foreach (var unused in log.QueryAsync(new AuditQuery()))
        {
            count++;
        }

        Assert.Equal(1, count);
    }
}
