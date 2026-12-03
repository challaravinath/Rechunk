using Microsoft.Data.SqlClient;

namespace Rechunk.Storage.SqlServer;

/// <summary>
/// Erasure plans in SQL Server or Azure SQL. An older database gains the plan tables the next time it is opened,
/// or when docs/sqlserver-schema.sql is run again. The value a subject id was made from is not stored.
/// </summary>
public sealed class SqlServerErasurePlanStore : IErasurePlanStore
{
    private readonly SqlServerDatabase _db;

    public SqlServerErasurePlanStore(SqlServerStorageOptions options)
    {
        ArgumentNullException.ThrowIfNull(options);
        _db = new SqlServerDatabase(options);
    }

    public SqlServerErasurePlanStore(string connectionString)
        : this(new SqlServerStorageOptions { ConnectionString = connectionString })
    {
    }

    public async ValueTask<ErasurePlan> CreateAsync(ErasurePlan plan, CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        try
        {
            await _db.InTransactionAsync(async (connection, transaction, token) =>
            {
                await InsertAsync(connection, transaction, plan, token).ConfigureAwait(false);
                return true;
            }, ct).ConfigureAwait(false);
        }
        catch (SqlException ex) when (SqlServerDatabase.IsDuplicateKey(ex))
        {
            var existing = await FindAsync(plan.Scope, plan.Selector, ct).ConfigureAwait(false);
            if (existing is not null)
            {
                return existing;
            }

            throw;
        }

        return plan;
    }

    public async ValueTask SaveAsync(ErasurePlan plan, CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        await _db.InTransactionAsync(async (connection, transaction, token) =>
        {
            await DeleteChildrenAsync(connection, transaction, plan.Scope, plan.Id, token).ConfigureAwait(false);
            await using var update = SqlServerDatabase.Command(connection, transaction,
                "UPDATE " + _db.Names.ErasurePlan + @" SET
                    kind = @kind, selector = @selector, document = @document, source = @source,
                    subject_kind = @subjectKind, subject_id = @subjectId, reason = @reason, requested_by = @actor,
                    status = @status, created_at = @created, updated_at = @updated, batch_size = @batch,
                    manifests_done = @manifests, letters_done = @letters, vectors_deleted = @vectors, state_rows = @rows,
                    documents = @documents, refs_removed = @refs, revisions = @revisions, subject_links = @links,
                    linked_chunks = @linked, extra_rows = @extra, receipt_ready = @ready, receipt_available = @available,
                    receipt_id = @receiptId, receipt_at = @receiptAt, key_version = @keyVersion, signature = @signature,
                    audit_receipt_id = @auditId
                WHERE scope = @scope AND id = @id");
            Bind(update, plan);
            var changed = await update.ExecuteNonQueryAsync(token).ConfigureAwait(false);
            if (changed == 0)
            {
                await InsertAsync(connection, transaction, plan, token).ConfigureAwait(false);
            }
            else
            {
                await InsertChildrenAsync(connection, transaction, plan, token).ConfigureAwait(false);
            }

            return true;
        }, ct).ConfigureAwait(false);
    }

    public async ValueTask<ErasurePlan?> GetAsync(string scope, string planId, CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        await using var connection = await _db.OpenAsync(ct).ConfigureAwait(false);
        return await ReadAsync(connection, null, scope, planId, ct).ConfigureAwait(false);
    }

    public ValueTask<ErasurePlan?> FindIncompleteAsync(string scope, string selector, CancellationToken ct = default) =>
        new(FindAsync(scope, selector, ct));

    public async ValueTask<IReadOnlyList<ErasurePlan>> ListIncompleteAsync(string? scope, CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        await using var connection = await _db.OpenAsync(ct).ConfigureAwait(false);
        var sql = scope is null
            ? "SELECT scope, id FROM " + _db.Names.ErasurePlan + " WHERE status <> 2 ORDER BY created_at, id"
            : "SELECT scope, id FROM " + _db.Names.ErasurePlan + " WHERE scope = @scope AND status <> 2 ORDER BY created_at, id";
        await using var command = SqlServerDatabase.Command(connection, null, sql);
        if (scope is not null)
        {
            command.Parameters.AddWithValue("@scope", scope);
        }

        var keys = new List<(string Scope, string Id)>();
        await using (var reader = await command.ExecuteReaderAsync(ct).ConfigureAwait(false))
        {
            while (await reader.ReadAsync(ct).ConfigureAwait(false))
            {
                keys.Add((reader.GetString(0), reader.GetString(1)));
            }
        }

        var list = new List<ErasurePlan>(keys.Count);
        foreach (var key in keys)
        {
            var plan = await ReadAsync(connection, null, key.Scope, key.Id, ct).ConfigureAwait(false);
            if (plan is not null)
            {
                list.Add(plan);
            }
        }

        return list;
    }

    public ValueTask<bool> IsChunkFrozenAsync(string scope, string chunkId, CancellationToken ct = default) =>
        new(ExistsAsync(
            "SELECT 1 FROM " + _db.Names.ErasureChunk + " c INNER JOIN " + _db.Names.ErasurePlan +
            " p ON p.scope = c.scope AND p.id = c.plan_id WHERE c.scope = @scope AND c.chunk_key = HASHBYTES('SHA2_256', @chunk) AND c.chunk = @chunk AND p.status <> 2",
            scope, ("@chunk", chunkId), ct));

    public ValueTask<bool> IsDocumentFrozenAsync(string scope, string documentId, CancellationToken ct = default) =>
        new(ExistsAsync(
            "SELECT 1 FROM " + _db.Names.ErasureDoc + " d INNER JOIN " + _db.Names.ErasurePlan +
            " p ON p.scope = d.scope AND p.id = d.plan_id WHERE d.scope = @scope AND d.document_key = HASHBYTES('SHA2_256', @document) AND d.document = @document AND p.status <> 2",
            scope, ("@document", documentId), ct));

    public ValueTask<bool> IsSubjectFrozenAsync(string scope, string subjectId, CancellationToken ct = default)
    {
        if (string.IsNullOrEmpty(subjectId))
        {
            return ValueTask.FromResult(false);
        }

        return new ValueTask<bool>(ExistsAsync(
            "SELECT 1 FROM " + _db.Names.ErasurePlan + " WHERE scope = @scope AND subject_id = @subject AND status <> 2",
            scope,
            ("@subject", subjectId),
            ct));
    }

    private async Task<bool> ExistsAsync(string sql, string scope, (string Name, string Value) extra, CancellationToken ct)
    {
        ct.ThrowIfCancellationRequested();
        await using var connection = await _db.OpenAsync(ct).ConfigureAwait(false);
        await using var command = SqlServerDatabase.Command(connection, null, sql);
        command.Parameters.AddWithValue("@scope", scope);
        command.Parameters.AddWithValue(extra.Name, extra.Value);
        return await command.ExecuteScalarAsync(ct).ConfigureAwait(false) is not null;
    }

    private async Task<ErasurePlan?> FindAsync(string scope, string selector, CancellationToken ct)
    {
        await using var connection = await _db.OpenAsync(ct).ConfigureAwait(false);
        await using var command = SqlServerDatabase.Command(connection, null,
            "SELECT id FROM " + _db.Names.ErasurePlan + " WHERE scope = @scope AND selector_key = HASHBYTES('SHA2_256', @selector) AND selector = @selector AND status <> 2");
        command.Parameters.AddWithValue("@scope", scope);
        command.Parameters.AddWithValue("@selector", selector);
        var id = await command.ExecuteScalarAsync(ct).ConfigureAwait(false) as string;
        return id is null ? null : await ReadAsync(connection, null, scope, id, ct).ConfigureAwait(false);
    }

    private async Task InsertAsync(SqlConnection connection, SqlTransaction transaction, ErasurePlan plan, CancellationToken ct)
    {
        await using var command = SqlServerDatabase.Command(connection, transaction,
            "INSERT INTO " + _db.Names.ErasurePlan + @" (
                scope, id, kind, selector, document, source, subject_kind, subject_id, reason, requested_by,
                status, created_at, updated_at, batch_size, manifests_done, letters_done, vectors_deleted, state_rows,
                documents, refs_removed, revisions, subject_links, linked_chunks, extra_rows, receipt_ready,
                receipt_available, receipt_id, receipt_at, key_version, signature, audit_receipt_id)
            VALUES (
                @scope, @id, @kind, @selector, @document, @source, @subjectKind, @subjectId, @reason, @actor,
                @status, @created, @updated, @batch, @manifests, @letters, @vectors, @rows,
                @documents, @refs, @revisions, @links, @linked, @extra, @ready,
                @available, @receiptId, @receiptAt, @keyVersion, @signature, @auditId)");
        Bind(command, plan);
        await command.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
        await InsertChildrenAsync(connection, transaction, plan, ct).ConfigureAwait(false);
    }

    private async Task InsertChildrenAsync(SqlConnection connection, SqlTransaction transaction, ErasurePlan plan, CancellationToken ct)
    {
        foreach (var chunk in plan.Chunks)
        {
            await using var command = SqlServerDatabase.Command(connection, transaction,
                "INSERT INTO " + _db.Names.ErasureChunk + " (scope, plan_id, chunk, role, done, document, source) VALUES (@scope, @id, @chunk, @role, @done, @document, @source)");
            command.Parameters.AddWithValue("@scope", plan.Scope);
            command.Parameters.AddWithValue("@id", plan.Id);
            command.Parameters.AddWithValue("@chunk", chunk.Id);
            command.Parameters.AddWithValue("@role", (int)chunk.Role);
            command.Parameters.AddWithValue("@done", chunk.Done);
            command.Parameters.AddWithValue("@document", (object?)chunk.DocumentId ?? DBNull.Value);
            command.Parameters.AddWithValue("@source", (object?)chunk.Source ?? DBNull.Value);
            await command.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
        }

        foreach (var document in plan.DocumentsToClear)
        {
            await using var command = SqlServerDatabase.Command(connection, transaction,
                "INSERT INTO " + _db.Names.ErasureDoc + " (scope, plan_id, document, cleared) VALUES (@scope, @id, @document, @cleared)");
            command.Parameters.AddWithValue("@scope", plan.Scope);
            command.Parameters.AddWithValue("@id", plan.Id);
            command.Parameters.AddWithValue("@document", document.Id);
            command.Parameters.AddWithValue("@cleared", document.Cleared);
            await command.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
        }
    }

    private async Task DeleteChildrenAsync(SqlConnection connection, SqlTransaction transaction, string scope, string planId, CancellationToken ct)
    {
        await using var chunks = SqlServerDatabase.Command(connection, transaction, "DELETE FROM " + _db.Names.ErasureChunk + " WHERE scope = @scope AND plan_id = @id");
        chunks.Parameters.AddWithValue("@scope", scope);
        chunks.Parameters.AddWithValue("@id", planId);
        await chunks.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
        await using var docs = SqlServerDatabase.Command(connection, transaction, "DELETE FROM " + _db.Names.ErasureDoc + " WHERE scope = @scope AND plan_id = @id");
        docs.Parameters.AddWithValue("@scope", scope);
        docs.Parameters.AddWithValue("@id", planId);
        await docs.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
    }

    private static void Bind(SqlCommand command, ErasurePlan plan)
    {
        command.Parameters.AddWithValue("@scope", plan.Scope);
        command.Parameters.AddWithValue("@id", plan.Id);
        command.Parameters.AddWithValue("@kind", (int)plan.Kind);
        command.Parameters.AddWithValue("@selector", plan.Selector);
        command.Parameters.AddWithValue("@document", (object?)plan.DocumentId ?? DBNull.Value);
        command.Parameters.AddWithValue("@source", (object?)plan.Source ?? DBNull.Value);
        command.Parameters.AddWithValue("@subjectKind", (object?)plan.SubjectKind ?? DBNull.Value);
        command.Parameters.AddWithValue("@subjectId", (object?)plan.SubjectId ?? DBNull.Value);
        command.Parameters.AddWithValue("@reason", plan.Reason);
        command.Parameters.AddWithValue("@actor", plan.RequestedBy);
        command.Parameters.AddWithValue("@status", (int)plan.Status);
        command.Parameters.AddWithValue("@created", plan.CreatedAt.UtcTicks);
        command.Parameters.AddWithValue("@updated", plan.UpdatedAt.UtcTicks);
        command.Parameters.AddWithValue("@batch", plan.BatchSize);
        command.Parameters.AddWithValue("@manifests", plan.ManifestsDone);
        command.Parameters.AddWithValue("@letters", plan.LettersDone);
        command.Parameters.AddWithValue("@vectors", plan.VectorsDeleted);
        command.Parameters.AddWithValue("@rows", plan.StateRowsDeleted);
        command.Parameters.AddWithValue("@documents", plan.Documents);
        command.Parameters.AddWithValue("@refs", plan.ReferencesRemoved);
        command.Parameters.AddWithValue("@revisions", plan.RevisionsAffected);
        command.Parameters.AddWithValue("@links", plan.SubjectLinksRemoved);
        command.Parameters.AddWithValue("@linked", plan.LinkedChunks);
        command.Parameters.AddWithValue("@extra", plan.ExtraStateRows);
        command.Parameters.AddWithValue("@ready", plan.ReceiptReady);
        command.Parameters.AddWithValue("@available", plan.ReceiptAvailable);
        command.Parameters.AddWithValue("@receiptId", (object?)plan.ReceiptId ?? DBNull.Value);
        command.Parameters.AddWithValue("@receiptAt", plan.ReceiptAt is { } at ? at.UtcTicks : DBNull.Value);
        command.Parameters.AddWithValue("@keyVersion", plan.KeyVersion is { } version ? version : DBNull.Value);
        command.Parameters.AddWithValue("@signature", (object?)plan.Signature ?? DBNull.Value);
        command.Parameters.AddWithValue("@auditId", (object?)plan.AuditReceiptId ?? DBNull.Value);
    }

    private async Task<ErasurePlan?> ReadAsync(SqlConnection connection, SqlTransaction? transaction, string scope, string planId, CancellationToken ct)
    {
        await using var command = SqlServerDatabase.Command(connection, transaction, "SELECT * FROM " + _db.Names.ErasurePlan + " WHERE scope = @scope AND id = @id");
        command.Parameters.AddWithValue("@scope", scope);
        command.Parameters.AddWithValue("@id", planId);
        await using var reader = await command.ExecuteReaderAsync(ct).ConfigureAwait(false);
        if (!await reader.ReadAsync(ct).ConfigureAwait(false))
        {
            return null;
        }

        var plan = new ErasurePlan
        {
            Id = reader.GetString(reader.GetOrdinal("id")),
            Scope = reader.GetString(reader.GetOrdinal("scope")),
            Kind = (ErasureTargetKind)reader.GetInt32(reader.GetOrdinal("kind")),
            Selector = reader.GetString(reader.GetOrdinal("selector")),
            DocumentId = Text(reader, "document"),
            Source = Text(reader, "source"),
            SubjectKind = Text(reader, "subject_kind"),
            SubjectId = Text(reader, "subject_id"),
            Reason = reader.GetString(reader.GetOrdinal("reason")),
            RequestedBy = reader.GetString(reader.GetOrdinal("requested_by")),
            Status = (ErasurePlanStatus)reader.GetInt32(reader.GetOrdinal("status")),
            CreatedAt = new DateTimeOffset(reader.GetInt64(reader.GetOrdinal("created_at")), TimeSpan.Zero),
            UpdatedAt = new DateTimeOffset(reader.GetInt64(reader.GetOrdinal("updated_at")), TimeSpan.Zero),
            BatchSize = reader.GetInt32(reader.GetOrdinal("batch_size")),
            ManifestsDone = reader.GetBoolean(reader.GetOrdinal("manifests_done")),
            LettersDone = reader.GetBoolean(reader.GetOrdinal("letters_done")),
            VectorsDeleted = reader.GetInt32(reader.GetOrdinal("vectors_deleted")),
            StateRowsDeleted = reader.GetInt32(reader.GetOrdinal("state_rows")),
            Documents = reader.GetInt32(reader.GetOrdinal("documents")),
            ReferencesRemoved = reader.GetInt32(reader.GetOrdinal("refs_removed")),
            RevisionsAffected = reader.GetInt32(reader.GetOrdinal("revisions")),
            SubjectLinksRemoved = reader.GetInt32(reader.GetOrdinal("subject_links")),
            LinkedChunks = reader.GetInt32(reader.GetOrdinal("linked_chunks")),
            ExtraStateRows = reader.GetInt32(reader.GetOrdinal("extra_rows")),
            ReceiptReady = reader.GetBoolean(reader.GetOrdinal("receipt_ready")),
            ReceiptAvailable = reader.GetBoolean(reader.GetOrdinal("receipt_available")),
            ReceiptId = Text(reader, "receipt_id"),
            ReceiptAt = reader.IsDBNull(reader.GetOrdinal("receipt_at"))
                ? null
                : new DateTimeOffset(reader.GetInt64(reader.GetOrdinal("receipt_at")), TimeSpan.Zero),
            KeyVersion = reader.IsDBNull(reader.GetOrdinal("key_version")) ? null : reader.GetInt32(reader.GetOrdinal("key_version")),
            Signature = Text(reader, "signature"),
            AuditReceiptId = Text(reader, "audit_receipt_id"),
        };
        await reader.DisposeAsync().ConfigureAwait(false);
        return plan with
        {
            Chunks = await ReadChunksAsync(connection, transaction, scope, planId, ct).ConfigureAwait(false),
            DocumentsToClear = await ReadDocsAsync(connection, transaction, scope, planId, ct).ConfigureAwait(false),
        };
    }

    private async Task<List<ErasurePlanChunk>> ReadChunksAsync(SqlConnection connection, SqlTransaction? transaction, string scope, string planId, CancellationToken ct)
    {
        await using var command = SqlServerDatabase.Command(connection, transaction,
            "SELECT chunk, role, done, document, source FROM " + _db.Names.ErasureChunk + " WHERE scope = @scope AND plan_id = @id ORDER BY chunk");
        command.Parameters.AddWithValue("@scope", scope);
        command.Parameters.AddWithValue("@id", planId);
        var list = new List<ErasurePlanChunk>();
        await using var reader = await command.ExecuteReaderAsync(ct).ConfigureAwait(false);
        while (await reader.ReadAsync(ct).ConfigureAwait(false))
        {
            list.Add(new ErasurePlanChunk(
                reader.GetString(0),
                (ErasureChunkRole)reader.GetInt32(1),
                reader.GetBoolean(2),
                reader.IsDBNull(3) ? null : reader.GetString(3),
                reader.IsDBNull(4) ? null : reader.GetString(4)));
        }

        return list;
    }

    private async Task<List<ErasurePlanDocument>> ReadDocsAsync(SqlConnection connection, SqlTransaction? transaction, string scope, string planId, CancellationToken ct)
    {
        await using var command = SqlServerDatabase.Command(connection, transaction,
            "SELECT document, cleared FROM " + _db.Names.ErasureDoc + " WHERE scope = @scope AND plan_id = @id ORDER BY document");
        command.Parameters.AddWithValue("@scope", scope);
        command.Parameters.AddWithValue("@id", planId);
        var list = new List<ErasurePlanDocument>();
        await using var reader = await command.ExecuteReaderAsync(ct).ConfigureAwait(false);
        while (await reader.ReadAsync(ct).ConfigureAwait(false))
        {
            list.Add(new ErasurePlanDocument(reader.GetString(0), reader.GetBoolean(1)));
        }

        return list;
    }

    private static string? Text(SqlDataReader reader, string column)
    {
        var ordinal = reader.GetOrdinal(column);
        return reader.IsDBNull(ordinal) ? null : reader.GetString(ordinal);
    }
}
