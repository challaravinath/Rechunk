using System.Globalization;
using Rechunk.Core.Tests.Store;
using Rechunk.Storage.Sqlite;

namespace Rechunk.Core.Tests;

public class KeyRotationTests
{
    private static readonly byte[] Wrapping = Enumerable.Repeat((byte)4, 32).ToArray();

    [Fact]
    public async Task A_receipt_signed_with_v1_verifies_after_the_scope_key_rotates_to_v2()
    {
        await CheckAsync(new InMemoryWrappedKeyStore(), null);
    }

    [Fact]
    public async Task A_rotated_sqlite_key_still_verifies_the_old_receipt_after_a_restart()
    {
        using var file = new TempSqlite();
        var store = new SqliteWrappedKeyStore(file.ConnectionString);
        await CheckAsync(store, () => new LocalWrappedKeyProvider(Wrapping, new SqliteWrappedKeyStore(file.ConnectionString)));
    }

    private static async Task CheckAsync(IWrappedKeyStore store, Func<LocalWrappedKeyProvider>? restart)
    {
        const string scope = "docs";
        using var keys = new LocalWrappedKeyProvider(Wrapping, store);
        var v1 = await keys.CreateAsync(scope);
        var first = Signed(v1, scope, 2);
        var v2 = await keys.RotateAsync(scope);

        Assert.Equal(1, v1.Version);
        Assert.Equal(2, v2.Version);
        Assert.False(v1.Material.Span.SequenceEqual(v2.Material.Span));
        Assert.Equal(2, (await keys.GetRequiredAsync(scope)).Version);
        var loadedV1 = await keys.GetVersionAsync(scope, 1);
        Assert.True(loadedV1.HasValue);
        Assert.True(v1.Material.Span.SequenceEqual(loadedV1.Value.Material.Span));
        Assert.Null(await keys.GetVersionAsync(scope, 3));

        Assert.True(await ErasureReceipts.VerifyAsync(keys, first, CancellationToken.None));
        Assert.False(await ErasureReceipts.VerifyAsync(keys, first with { ChunksRemoved = first.ChunksRemoved + 1 }, CancellationToken.None));
        Assert.False(await ErasureReceipts.VerifyAsync(keys, first with { Signature = new string('0', 64) }, CancellationToken.None));

        var second = Signed(v2, scope, 0);
        Assert.True(await ErasureReceipts.VerifyAsync(keys, second, CancellationToken.None));
        Assert.False(await ErasureReceipts.VerifyAsync(keys, second with { ChunksRemoved = 4 }, CancellationToken.None));
        Assert.True(await ErasureReceipts.VerifyAsync(keys, first, CancellationToken.None));

        var pipeline = RechunkPipeline.CreateBuilder().UseKeyProvider(keys).Build();
        Assert.True(await pipeline.VerifyErasureReceiptAsync(scope, first));
        Assert.True(await pipeline.VerifyErasureReceiptAsync(scope, second));
        Assert.False(await pipeline.VerifyErasureReceiptAsync(scope, first with { ChunkIds = new[] { "k2." + new string('c', 64) } }));

        if (restart is null)
        {
            return;
        }

        keys.Dispose();
        using var again = restart();
        Assert.Equal(2, (await again.GetRequiredAsync(scope)).Version);
        Assert.True(await ErasureReceipts.VerifyAsync(again, first, CancellationToken.None));
        Assert.True(await ErasureReceipts.VerifyAsync(again, second, CancellationToken.None));
        Assert.False(await ErasureReceipts.VerifyAsync(again, first with { ChunksRemoved = first.ChunksRemoved + 1 }, CancellationToken.None));
    }

    private static ErasureReceipt Signed(ScopeKey key, string scope, int chunks)
    {
        var receipt = new ErasureReceipt
        {
            Available = true,
            Id = "receipt-v" + key.Version.ToString(CultureInfo.InvariantCulture),
            Scope = scope,
            SubjectId = "s1." + new string('a', 64),
            Timestamp = new DateTimeOffset(2026, 6, 1, 0, 0, 0, TimeSpan.Zero),
            ChunksRemoved = chunks,
            ReferencesRemoved = 1,
            RevisionsAffected = 1,
            SubjectLinksRemoved = chunks,
            ChunkIds = new[] { "k2." + new string('b', 64) },
            KeyVersion = key.Version,
        };
        return receipt with { Signature = ErasureReceipts.Sign(key, receipt) };
    }
}
