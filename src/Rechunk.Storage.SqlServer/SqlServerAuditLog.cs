using System.Data;
using System.Runtime.CompilerServices;
using System.Text;
using Microsoft.Data.SqlClient;

namespace Rechunk.Storage.SqlServer;

/// <summary>
/// The audit log in SQL Server. An append is one transaction and ignores an event id it has seen, so writing the same
/// event twice stores it once. The table holds the id, time, scope, document, chunk, source and kind as columns for
/// queries, and the event as JSON. There is no column for chunk text.
/// The insert locks that event id. Writers of different ids do not take a range lock over the whole table.
/// </summary>
public sealed class SqlServerAuditLog : IAuditLog
{
    private readonly SqlServerDatabase _db;

    public SqlServerAuditLog(SqlServerStorageOptions options)
    {
        ArgumentNullException.ThrowIfNull(options);
        _db = new SqlServerDatabase(options);
    }

    public SqlServerAuditLog(string connectionString)
        : this(new SqlServerStorageOptions { ConnectionString = connectionString })
    {
    }

    public ValueTask AppendAsync(AuditEvent auditEvent, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(auditEvent);
        return AppendManyAsync(new[] { auditEvent }, ct);
    }

    public ValueTask AppendManyAsync(IReadOnlyList<AuditEvent> events, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(events);
        ct.ThrowIfCancellationRequested();
        if (events.Count == 0)
        {
            return ValueTask.CompletedTask;
        }

        return new ValueTask(_db.InTransactionAsync(async (connection, transaction, token) =>
        {
            foreach (var auditEvent in events)
            {
                if (await InsertEventAsync(connection, transaction, auditEvent, token).ConfigureAwait(false))
                {
                    await InsertFindingsAsync(connection, transaction, auditEvent, token).ConfigureAwait(false);
                }
            }

            return 0;
        }, IsolationLevel.ReadCommitted, ct));
    }

    public async IAsyncEnumerable<AuditEvent> QueryAsync(
        AuditQuery query, [EnumeratorCancellation] CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(query);
        var found = await ReadPageAsync(query, ct).ConfigureAwait(false);
        foreach (var auditEvent in found)
        {
            ct.ThrowIfCancellationRequested();
            yield return auditEvent;
        }
    }

    private async Task<bool> InsertEventAsync(SqlConnection connection, SqlTransaction transaction, AuditEvent auditEvent, CancellationToken ct)
    {
        try
        {
            await using var command = SqlServerDatabase.Command(connection, transaction,
                "MERGE " + _db.Names.Audit + " WITH (HOLDLOCK) AS t " +
                "USING (SELECT HASHBYTES('SHA2_256', @id) AS id_key, @id AS id) AS s " +
                "ON t.id_key = s.id_key AND t.id = s.id " +
                "WHEN NOT MATCHED THEN INSERT (id, at_ms, scope, document, chunk, source, kind, body) " +
                "VALUES (@id, @at, @scope, @doc, @chunk, @source, @kind, @body) " +
                "OUTPUT inserted.id;");
            command.Parameters.AddWithValue("@id", auditEvent.Id);
            command.Parameters.AddWithValue("@at", AuditQuery.Ms(auditEvent.At));
            command.Parameters.AddWithValue("@scope", auditEvent.Scope);
            command.Parameters.AddWithValue("@doc", auditEvent.Document.Value ?? string.Empty);
            command.Parameters.AddWithValue("@chunk", auditEvent.Chunk.Value ?? string.Empty);
            command.Parameters.AddWithValue("@source", auditEvent.Source);
            command.Parameters.AddWithValue("@kind", (int)auditEvent.Kind);
            command.Parameters.AddWithValue("@body", AuditEventJson.Serialize(auditEvent));
            await using var reader = await command.ExecuteReaderAsync(ct).ConfigureAwait(false);
            return await reader.ReadAsync(ct).ConfigureAwait(false);
        }
        catch (SqlException ex) when (SqlServerDatabase.IsDuplicateKey(ex))
        {
            return false;
        }
    }

    private async Task InsertFindingsAsync(SqlConnection connection, SqlTransaction transaction, AuditEvent auditEvent, CancellationToken ct)
    {
        foreach (var type in auditEvent.Findings.Select(f => f.Type.Name).Distinct(StringComparer.Ordinal))
        {
            await using var command = SqlServerDatabase.Command(connection, transaction,
                "IF NOT EXISTS (SELECT 1 FROM " + _db.Names.AuditFinding + " WHERE type = @t AND event_key = HASHBYTES('SHA2_256', @id) AND event_id = @id) " +
                "INSERT INTO " + _db.Names.AuditFinding + " (type, event_id) VALUES (@t, @id);");
            command.Parameters.AddWithValue("@t", type);
            command.Parameters.AddWithValue("@id", auditEvent.Id);
            await command.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
        }
    }

    private async Task<List<AuditEvent>> ReadPageAsync(AuditQuery query, CancellationToken ct)
    {
        ct.ThrowIfCancellationRequested();
        var found = new List<AuditEvent>();
        await using var connection = await _db.OpenAsync(ct).ConfigureAwait(false);
        await using var command = SqlServerDatabase.Command(connection, null, string.Empty);
        var sql = new StringBuilder("SELECT a.body FROM ");
        sql.Append(_db.Names.Audit);
        sql.Append(" a WHERE 1 = 1");
        if (query.Document is { } document)
        {
            sql.Append(" AND a.document_key = HASHBYTES('SHA2_256', @document) AND a.document = @document");
            command.Parameters.AddWithValue("@document", document.Value ?? string.Empty);
        }

        if (query.Chunk is { } chunk)
        {
            sql.Append(" AND a.chunk_key = HASHBYTES('SHA2_256', @chunk) AND a.chunk = @chunk");
            command.Parameters.AddWithValue("@chunk", chunk.Value ?? string.Empty);
        }

        if (query.From is { } from)
        {
            sql.Append(" AND a.at_ms >= @from");
            command.Parameters.AddWithValue("@from", AuditQuery.Ms(from));
        }

        if (query.To is { } to)
        {
            sql.Append(" AND a.at_ms <= @to");
            command.Parameters.AddWithValue("@to", AuditQuery.Ms(to));
        }

        if (query.Source is not null)
        {
            sql.Append(" AND a.source_key = HASHBYTES('SHA2_256', @source) AND a.source = @source");
            command.Parameters.AddWithValue("@source", query.Source);
        }

        if (query.Scope is not null)
        {
            sql.Append(" AND a.scope = @scope");
            command.Parameters.AddWithValue("@scope", query.Scope);
        }

        if (query.Kind is { } kind)
        {
            sql.Append(" AND a.kind = @kind");
            command.Parameters.AddWithValue("@kind", (int)kind);
        }

        if (query.FindingType is { } type)
        {
            sql.Append(" AND EXISTS (SELECT 1 FROM ");
            sql.Append(_db.Names.AuditFinding);
            sql.Append(" f WHERE f.type = @type AND f.event_key = a.id_key AND f.event_id = a.id)");
            command.Parameters.AddWithValue("@type", type.Name);
        }

        var take = query.Take ?? int.MaxValue;
        if (take <= 0)
        {
            return found;
        }

        sql.Append(" ORDER BY a.at_ms, a.id OFFSET @skip ROWS");
        command.Parameters.AddWithValue("@skip", Math.Max(0, query.Skip));
        if (query.Take is not null)
        {
            sql.Append(" FETCH NEXT @take ROWS ONLY");
            command.Parameters.AddWithValue("@take", take);
        }

        command.CommandText = sql.ToString();
        await using var reader = await command.ExecuteReaderAsync(ct).ConfigureAwait(false);
        while (await reader.ReadAsync(ct).ConfigureAwait(false))
        {
            found.Add(AuditEventJson.Deserialize(reader.GetString(0)));
        }

        return found;
    }
}

/// <summary>The audit outbox in the same SQL Server database, so events that could not be written survive a restart.</summary>
public sealed class SqlServerAuditOutbox : IAuditOutbox
{
    private readonly SqlServerDatabase _db;

    public SqlServerAuditOutbox(SqlServerStorageOptions options)
    {
        ArgumentNullException.ThrowIfNull(options);
        _db = new SqlServerDatabase(options);
    }

    public SqlServerAuditOutbox(string connectionString)
        : this(new SqlServerStorageOptions { ConnectionString = connectionString })
    {
    }

    public ValueTask EnqueueAsync(IReadOnlyList<AuditEvent> events, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(events);
        ct.ThrowIfCancellationRequested();
        if (events.Count == 0)
        {
            return ValueTask.CompletedTask;
        }

        return new ValueTask(_db.InTransactionAsync(async (connection, transaction, token) =>
        {
            foreach (var auditEvent in events)
            {
                try
                {
                    await using var command = SqlServerDatabase.Command(connection, transaction,
                        "MERGE " + _db.Names.AuditOutbox + " WITH (HOLDLOCK) AS t " +
                        "USING (SELECT HASHBYTES('SHA2_256', @id) AS id_key, @id AS id) AS s " +
                        "ON t.id_key = s.id_key AND t.id = s.id " +
                        "WHEN NOT MATCHED THEN INSERT (id, body) VALUES (@id, @body);");
                    command.Parameters.AddWithValue("@id", auditEvent.Id);
                    command.Parameters.AddWithValue("@body", AuditEventJson.Serialize(auditEvent));
                    await command.ExecuteNonQueryAsync(token).ConfigureAwait(false);
                }
                catch (SqlException ex) when (SqlServerDatabase.IsDuplicateKey(ex))
                {
                    // another writer queued this id first
                }
            }

            return 0;
        }, IsolationLevel.ReadCommitted, ct));
    }

    public async ValueTask<IReadOnlyList<AuditEvent>> PeekAsync(int max, CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        if (max <= 0)
        {
            return Array.Empty<AuditEvent>();
        }

        await using var connection = await _db.OpenAsync(ct).ConfigureAwait(false);
        await using var command = SqlServerDatabase.Command(connection, null,
            "SELECT TOP (@max) body FROM " + _db.Names.AuditOutbox + " ORDER BY seq");
        command.Parameters.AddWithValue("@max", max);
        var list = new List<AuditEvent>();
        await using var reader = await command.ExecuteReaderAsync(ct).ConfigureAwait(false);
        while (await reader.ReadAsync(ct).ConfigureAwait(false))
        {
            list.Add(AuditEventJson.Deserialize(reader.GetString(0)));
        }

        return list;
    }

    public ValueTask RemoveAsync(IReadOnlyList<string> ids, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(ids);
        ct.ThrowIfCancellationRequested();
        if (ids.Count == 0)
        {
            return ValueTask.CompletedTask;
        }

        return new ValueTask(_db.InTransactionAsync(async (connection, transaction, token) =>
        {
            foreach (var id in ids)
            {
                await using var command = SqlServerDatabase.Command(connection, transaction,
                    "DELETE FROM " + _db.Names.AuditOutbox + " WHERE id_key = HASHBYTES('SHA2_256', @id) AND id = @id");
                command.Parameters.AddWithValue("@id", id);
                await command.ExecuteNonQueryAsync(token).ConfigureAwait(false);
            }

            return 0;
        }, IsolationLevel.ReadCommitted, ct));
    }

    public async ValueTask<int> CountAsync(CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        await using var connection = await _db.OpenAsync(ct).ConfigureAwait(false);
        await using var command = SqlServerDatabase.Command(connection, null, "SELECT COUNT(*) FROM " + _db.Names.AuditOutbox);
        return Convert.ToInt32(await command.ExecuteScalarAsync(ct).ConfigureAwait(false));
    }
}
