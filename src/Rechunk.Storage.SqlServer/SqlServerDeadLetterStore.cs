using System.Data;
using System.Text;
using Microsoft.Data.SqlClient;

namespace Rechunk.Storage.SqlServer;

/// <summary>
/// Dead letters in SQL Server. Saving an id that is already there replaces that letter.
/// List returns the oldest first, by the failure time and then by id.
/// The write locks that one id. Writers of different ids do not take a range lock over the whole table.
/// </summary>
public sealed class SqlServerDeadLetterStore : IDeadLetterStore
{
    private readonly SqlServerDatabase _db;

    public SqlServerDeadLetterStore(SqlServerStorageOptions options)
    {
        ArgumentNullException.ThrowIfNull(options);
        _db = new SqlServerDatabase(options);
    }

    public SqlServerDeadLetterStore(string connectionString)
        : this(new SqlServerStorageOptions { ConnectionString = connectionString })
    {
    }

    public ValueTask AddAsync(DeadLetter deadLetter, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(deadLetter);
        ct.ThrowIfCancellationRequested();
        return new ValueTask(_db.InTransactionAsync(async (connection, transaction, token) =>
        {
            await using var command = SqlServerDatabase.Command(connection, transaction,
                "MERGE " + _db.Names.DeadLetter + " WITH (HOLDLOCK) AS t " +
                "USING (SELECT HASHBYTES('SHA2_256', @id) AS id_key, @id AS id) AS s " +
                "ON t.id_key = s.id_key AND t.id = s.id " +
                "WHEN MATCHED THEN UPDATE SET scope = @scope, chunk = @chunk, document = @document, ordinal = @ordinal, stage = @stage, reason = @reason, attempts = @attempts, failed_at = @failed, body = @body, language = @language " +
                "WHEN NOT MATCHED THEN INSERT (id, scope, chunk, document, ordinal, stage, reason, attempts, failed_at, body, language) " +
                "VALUES (@id, @scope, @chunk, @document, @ordinal, @stage, @reason, @attempts, @failed, @body, @language);");
            Bind(command, deadLetter);
            await command.ExecuteNonQueryAsync(token).ConfigureAwait(false);
            return true;
        }, IsolationLevel.ReadCommitted, ct));
    }

    public async ValueTask<DeadLetter?> GetAsync(string id, CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        await using var connection = await _db.OpenAsync(ct).ConfigureAwait(false);
        await using var command = SqlServerDatabase.Command(connection, null, Select + " WHERE id_key = HASHBYTES('SHA2_256', @id) AND id = @id");
        command.Parameters.AddWithValue("@id", id);
        await using var reader = await command.ExecuteReaderAsync(ct).ConfigureAwait(false);
        return await reader.ReadAsync(ct).ConfigureAwait(false) ? Map(reader) : null;
    }

    public async ValueTask<IReadOnlyList<DeadLetter>> ListAsync(DeadLetterQuery query, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(query);
        ct.ThrowIfCancellationRequested();
        if (query.Take <= 0)
        {
            return Array.Empty<DeadLetter>();
        }

        await using var connection = await _db.OpenAsync(ct).ConfigureAwait(false);
        await using var command = SqlServerDatabase.Command(connection, null, string.Empty);
        var where = Where(command, query);
        command.CommandText = Select + where + " ORDER BY failed_at, id OFFSET @skip ROWS FETCH NEXT @take ROWS ONLY";
        command.Parameters.AddWithValue("@skip", Math.Max(0, query.Skip));
        command.Parameters.AddWithValue("@take", Math.Max(0, query.Take));
        var list = new List<DeadLetter>();
        await using var reader = await command.ExecuteReaderAsync(ct).ConfigureAwait(false);
        while (await reader.ReadAsync(ct).ConfigureAwait(false))
        {
            list.Add(Map(reader));
        }

        return list;
    }

    public async ValueTask<long> CountAsync(DeadLetterQuery query, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(query);
        ct.ThrowIfCancellationRequested();
        await using var connection = await _db.OpenAsync(ct).ConfigureAwait(false);
        await using var command = SqlServerDatabase.Command(connection, null, string.Empty);
        command.CommandText = "SELECT COUNT_BIG(*) FROM " + _db.Names.DeadLetter + Where(command, query);
        return Convert.ToInt64(await command.ExecuteScalarAsync(ct).ConfigureAwait(false));
    }

    public async ValueTask<bool> RemoveAsync(string id, CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        await using var connection = await _db.OpenAsync(ct).ConfigureAwait(false);
        await using var command = SqlServerDatabase.Command(connection, null,
            "DELETE FROM " + _db.Names.DeadLetter + " WHERE id_key = HASHBYTES('SHA2_256', @id) AND id = @id");
        command.Parameters.AddWithValue("@id", id);
        return await command.ExecuteNonQueryAsync(ct).ConfigureAwait(false) > 0;
    }

    private string Select =>
        "SELECT id, scope, chunk, document, ordinal, stage, reason, attempts, failed_at, body, language FROM " + _db.Names.DeadLetter;

    private static void Bind(SqlCommand command, DeadLetter deadLetter)
    {
        command.Parameters.AddWithValue("@id", deadLetter.Id);
        command.Parameters.AddWithValue("@scope", deadLetter.Scope);
        command.Parameters.AddWithValue("@chunk", deadLetter.Chunk.Value);
        command.Parameters.AddWithValue("@document", (object?)deadLetter.Document?.Value ?? DBNull.Value);
        command.Parameters.AddWithValue("@ordinal", deadLetter.Ordinal);
        command.Parameters.AddWithValue("@stage", (int)deadLetter.Stage);
        command.Parameters.AddWithValue("@reason", deadLetter.Reason);
        command.Parameters.AddWithValue("@attempts", deadLetter.Attempts);
        command.Parameters.AddWithValue("@failed", deadLetter.FailedAt.UtcTicks);
        command.Parameters.AddWithValue("@body", (object?)deadLetter.Text ?? DBNull.Value);
        command.Parameters.AddWithValue("@language", (object?)deadLetter.Language ?? DBNull.Value);
    }

    private static string Where(SqlCommand command, DeadLetterQuery query)
    {
        var parts = new List<string>();
        if (query.Scope is not null)
        {
            parts.Add("scope = @fScope");
            command.Parameters.AddWithValue("@fScope", query.Scope);
        }

        if (query.Stage is not null)
        {
            parts.Add("stage = @fStage");
            command.Parameters.AddWithValue("@fStage", (int)query.Stage.Value);
        }

        if (query.Chunk is not null)
        {
            parts.Add("chunk_key = HASHBYTES('SHA2_256', @fChunk) AND chunk = @fChunk");
            command.Parameters.AddWithValue("@fChunk", query.Chunk.Value.Value);
        }

        if (query.Document is not null)
        {
            parts.Add("document_key = HASHBYTES('SHA2_256', @fDocument) AND document = @fDocument");
            command.Parameters.AddWithValue("@fDocument", query.Document.Value.Value);
        }

        if (parts.Count == 0)
        {
            return string.Empty;
        }

        var sql = new StringBuilder(" WHERE ");
        sql.Append(string.Join(" AND ", parts));
        return sql.ToString();
    }

    private static DeadLetter Map(SqlDataReader reader) => new(
        reader.GetString(0),
        reader.GetString(1),
        new ChunkId(reader.GetString(2)),
        reader.IsDBNull(3) ? null : new DocumentId(reader.GetString(3)),
        reader.GetInt32(4),
        (DeadLetterStage)reader.GetInt32(5),
        reader.GetString(6),
        reader.GetInt32(7),
        new DateTimeOffset(reader.GetInt64(8), TimeSpan.Zero),
        reader.IsDBNull(9) ? null : reader.GetString(9),
        reader.IsDBNull(10) ? null : reader.GetString(10));
}
