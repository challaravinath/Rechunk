using System.Data;
using System.Security.Cryptography;
using System.Text;
using Microsoft.Data.SqlClient;

namespace Rechunk.Storage.SqlServer;

/// <summary>
/// Subject links in SQL Server. The table holds the scope, the chunk id, the kind, and the keyed subject id.
/// The value the id was made from is not stored.
/// Link, add and remove take one exclusive application lock on the chunk, so a replace cannot interleave with an add
/// and leave a mix of both lists. Other chunks are not locked.
/// </summary>
public sealed class SqlServerSubjectIndex : ISubjectIndex
{
    private readonly SqlServerDatabase _db;

    public SqlServerSubjectIndex(SqlServerStorageOptions options)
    {
        ArgumentNullException.ThrowIfNull(options);
        _db = new SqlServerDatabase(options);
    }

    public SqlServerSubjectIndex(string connectionString)
        : this(new SqlServerStorageOptions { ConnectionString = connectionString })
    {
    }

    public ValueTask LinkAsync(string scope, ChunkId chunk, IReadOnlyList<SubjectKey> subjects, CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        Require(scope, chunk);
        return new ValueTask(MutateAsync(scope, chunk.Value, subjects, replace: true, ct));
    }

    public ValueTask AddAsync(string scope, ChunkId chunk, IReadOnlyList<SubjectKey> subjects, CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        Require(scope, chunk);
        if (subjects is null || subjects.Count == 0)
        {
            return ValueTask.CompletedTask;
        }

        return new ValueTask(MutateAsync(scope, chunk.Value, subjects, replace: false, ct));
    }

    public ValueTask RemoveAsync(string scope, ChunkId chunk, CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        Require(scope, chunk);
        return new ValueTask(MutateAsync(scope, chunk.Value, Array.Empty<SubjectKey>(), replace: true, ct));
    }

    public async ValueTask<int> CountLinksAsync(string scope, ChunkId chunk, CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        Require(scope, chunk);
        await using var connection = await _db.OpenAsync(ct).ConfigureAwait(false);
        await using var command = SqlServerDatabase.Command(connection, null,
            "SELECT COUNT(*) FROM " + _db.Names.Subject + " WHERE scope = @s AND chunk_key = HASHBYTES('SHA2_256', @c) AND chunk = @c");
        command.Parameters.AddWithValue("@s", scope);
        command.Parameters.AddWithValue("@c", chunk.Value);
        return Convert.ToInt32(await command.ExecuteScalarAsync(ct).ConfigureAwait(false));
    }

    public async ValueTask<IReadOnlyList<ChunkId>> ListChunksAsync(string scope, SubjectKey subject, CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        RequireScope(scope);
        await using var connection = await _db.OpenAsync(ct).ConfigureAwait(false);
        await using var command = SqlServerDatabase.Command(connection, null,
            "SELECT chunk FROM " + _db.Names.Subject +
            " WHERE scope = @s AND kind = @k AND subject_key = HASHBYTES('SHA2_256', @id) AND subject = @id ORDER BY chunk");
        command.Parameters.AddWithValue("@s", scope);
        command.Parameters.AddWithValue("@k", subject.Kind);
        command.Parameters.AddWithValue("@id", subject.Id);
        var list = new List<ChunkId>();
        await using var reader = await command.ExecuteReaderAsync(ct).ConfigureAwait(false);
        while (await reader.ReadAsync(ct).ConfigureAwait(false))
        {
            list.Add(new ChunkId(reader.GetString(0)));
        }

        return list;
    }

    public async ValueTask<int> CountAsync(string scope, CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        RequireScope(scope);
        await using var connection = await _db.OpenAsync(ct).ConfigureAwait(false);
        await using var command = SqlServerDatabase.Command(connection, null,
            "SELECT COUNT(*) FROM " + _db.Names.Subject + " WHERE scope = @s");
        command.Parameters.AddWithValue("@s", scope);
        return Convert.ToInt32(await command.ExecuteScalarAsync(ct).ConfigureAwait(false));
    }

    public async ValueTask<int> CountAsync(string scope, SubjectKey subject, CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        RequireScope(scope);
        await using var connection = await _db.OpenAsync(ct).ConfigureAwait(false);
        await using var command = SqlServerDatabase.Command(connection, null,
            "SELECT COUNT(*) FROM " + _db.Names.Subject +
            " WHERE scope = @s AND kind = @k AND subject_key = HASHBYTES('SHA2_256', @id) AND subject = @id");
        command.Parameters.AddWithValue("@s", scope);
        command.Parameters.AddWithValue("@k", subject.Kind);
        command.Parameters.AddWithValue("@id", subject.Id);
        return Convert.ToInt32(await command.ExecuteScalarAsync(ct).ConfigureAwait(false));
    }

    private Task MutateAsync(string scope, string chunk, IReadOnlyList<SubjectKey>? subjects, bool replace, CancellationToken ct) =>
        _db.InTransactionAsync(async (connection, transaction, token) =>
        {
            await LockChunkAsync(connection, transaction, scope, chunk, token).ConfigureAwait(false);
            if (replace)
            {
                await using var delete = SqlServerDatabase.Command(connection, transaction,
                    "DELETE FROM " + _db.Names.Subject + " WHERE scope = @s AND chunk_key = HASHBYTES('SHA2_256', @c) AND chunk = @c");
                delete.Parameters.AddWithValue("@s", scope);
                delete.Parameters.AddWithValue("@c", chunk);
                await delete.ExecuteNonQueryAsync(token).ConfigureAwait(false);
            }

            await InsertAsync(connection, transaction, scope, chunk, subjects, token).ConfigureAwait(false);
            return true;
        }, IsolationLevel.ReadCommitted, ct);

    private async Task InsertAsync(SqlConnection connection, SqlTransaction transaction, string scope, string chunk, IReadOnlyList<SubjectKey>? subjects, CancellationToken ct)
    {
        if (subjects is null || subjects.Count == 0)
        {
            return;
        }

        var seen = new HashSet<string>(StringComparer.Ordinal);
        foreach (var subject in subjects)
        {
            if (string.IsNullOrEmpty(subject.Id) || !seen.Add(subject.Id))
            {
                continue;
            }

            await using var command = SqlServerDatabase.Command(connection, transaction,
                "IF NOT EXISTS (SELECT 1 FROM " + _db.Names.Subject +
                " WHERE scope = @s AND chunk_key = HASHBYTES('SHA2_256', @c) AND chunk = @c AND subject_key = HASHBYTES('SHA2_256', @id) AND subject = @id) " +
                "INSERT INTO " + _db.Names.Subject + " (scope, chunk, kind, subject) VALUES (@s, @c, @k, @id);");
            command.Parameters.AddWithValue("@s", scope);
            command.Parameters.AddWithValue("@c", chunk);
            command.Parameters.AddWithValue("@k", subject.Kind);
            command.Parameters.AddWithValue("@id", subject.Id);
            await command.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
        }
    }

    private async Task LockChunkAsync(SqlConnection connection, SqlTransaction transaction, string scope, string chunk, CancellationToken ct)
    {
        var resource = "rechunk/" + _db.Names.Subject + "/" + scope + "/" + chunk;
        if (resource.Length > 255)
        {
            resource = "rechunk/" + Convert.ToHexString(SHA256.HashData(Encoding.UTF8.GetBytes(resource)));
        }

        await using var command = SqlServerDatabase.Command(connection, transaction, """
            DECLARE @result int;
            EXEC @result = sp_getapplock @Resource = @resource, @LockMode = N'Exclusive', @LockOwner = N'Transaction', @LockTimeout = 15000;
            IF @result < 0 THROW 50001, N'Could not lock the chunk.', 1;
            """);
        command.Parameters.AddWithValue("@resource", resource);
        await command.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
    }

    private static void Require(string scope, ChunkId chunk)
    {
        RequireScope(scope);
        if (string.IsNullOrEmpty(chunk.Value))
        {
            throw new ArgumentException("Chunk id cannot be empty.", nameof(chunk));
        }
    }

    private static void RequireScope(string scope)
    {
        if (string.IsNullOrWhiteSpace(scope))
        {
            throw new ArgumentException("Scope cannot be empty.", nameof(scope));
        }
    }
}
