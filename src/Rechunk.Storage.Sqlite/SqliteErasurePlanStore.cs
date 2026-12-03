using Microsoft.Data.Sqlite;

namespace Rechunk.Storage.Sqlite;

/// <summary>
/// Erasure plans in the Rechunk SQLite file. An older file gains the plan tables the next time it is opened.
/// The value a subject id was made from is not stored.
/// </summary>
public sealed class SqliteErasurePlanStore : IErasurePlanStore
{
    private readonly SqliteDatabase _db;

    public SqliteErasurePlanStore(string connectionString)
    {
        _db = new SqliteDatabase(connectionString);
    }

    public SqliteErasurePlanStore(SqliteStorageOptions options)
    {
        ArgumentNullException.ThrowIfNull(options);
        _db = new SqliteDatabase(options.ConnectionString);
    }

    public ValueTask<ErasurePlan> CreateAsync(ErasurePlan plan, CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        try
        {
            _db.InTransaction(connection =>
            {
                Insert(connection, plan);
                return true;
            });
        }
        catch (SqliteException ex) when (ex.SqliteErrorCode == 19)
        {
            var existing = Find(plan.Scope, plan.Selector);
            if (existing is not null)
            {
                return ValueTask.FromResult(existing);
            }

            throw;
        }

        return ValueTask.FromResult(plan);
    }

    public ValueTask SaveAsync(ErasurePlan plan, CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        _db.InTransaction(connection =>
        {
            DeleteChildren(connection, plan.Scope, plan.Id);
            using var update = connection.CreateCommand();
            update.CommandText = """
                UPDATE rechunk_erasure_plan SET
                    kind = $kind, selector = $selector, document = $document, source = $source,
                    subject_kind = $subjectKind, subject_id = $subjectId, reason = $reason, requested_by = $actor,
                    status = $status, created_at = $created, updated_at = $updated, batch_size = $batch,
                    manifests_done = $manifests, letters_done = $letters, vectors_deleted = $vectors, state_rows = $rows,
                    documents = $documents, refs_removed = $refs, revisions = $revisions, subject_links = $links,
                    linked_chunks = $linked, extra_rows = $extra, receipt_ready = $ready, receipt_available = $available,
                    receipt_id = $receiptId, receipt_at = $receiptAt, key_version = $keyVersion, signature = $signature,
                    audit_receipt_id = $auditId
                WHERE scope = $scope AND id = $id
                """;
            Bind(update, plan);
            if (update.ExecuteNonQuery() == 0)
            {
                Insert(connection, plan);
            }
            else
            {
                InsertChildren(connection, plan);
            }

            return true;
        });
        return ValueTask.CompletedTask;
    }

    public ValueTask<ErasurePlan?> GetAsync(string scope, string planId, CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        using var connection = _db.Open();
        return ValueTask.FromResult(Read(connection, scope, planId));
    }

    public ValueTask<ErasurePlan?> FindIncompleteAsync(string scope, string selector, CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        return ValueTask.FromResult(Find(scope, selector));
    }

    public ValueTask<IReadOnlyList<ErasurePlan>> ListIncompleteAsync(string? scope, CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        using var connection = _db.Open();
        using var command = connection.CreateCommand();
        command.CommandText = scope is null
            ? "SELECT scope, id FROM rechunk_erasure_plan WHERE status <> 2 ORDER BY created_at, id"
            : "SELECT scope, id FROM rechunk_erasure_plan WHERE scope = $scope AND status <> 2 ORDER BY created_at, id";
        if (scope is not null)
        {
            command.Parameters.AddWithValue("$scope", scope);
        }

        var keys = new List<(string Scope, string Id)>();
        using (var reader = command.ExecuteReader())
        {
            while (reader.Read())
            {
                keys.Add((reader.GetString(0), reader.GetString(1)));
            }
        }

        var list = new List<ErasurePlan>(keys.Count);
        foreach (var key in keys)
        {
            var plan = Read(connection, key.Scope, key.Id);
            if (plan is not null)
            {
                list.Add(plan);
            }
        }

        return ValueTask.FromResult<IReadOnlyList<ErasurePlan>>(list);
    }

    public ValueTask<bool> IsChunkFrozenAsync(string scope, string chunkId, CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        using var connection = _db.Open();
        using var command = connection.CreateCommand();
        command.CommandText = """
            SELECT 1 FROM rechunk_erasure_chunk c
            INNER JOIN rechunk_erasure_plan p ON p.scope = c.scope AND p.id = c.plan_id
            WHERE c.scope = $scope AND c.chunk = $chunk AND p.status <> 2
            LIMIT 1
            """;
        command.Parameters.AddWithValue("$scope", scope);
        command.Parameters.AddWithValue("$chunk", chunkId);
        return ValueTask.FromResult(command.ExecuteScalar() is not null);
    }

    public ValueTask<bool> IsDocumentFrozenAsync(string scope, string documentId, CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        using var connection = _db.Open();
        using var command = connection.CreateCommand();
        command.CommandText = """
            SELECT 1 FROM rechunk_erasure_doc d
            INNER JOIN rechunk_erasure_plan p ON p.scope = d.scope AND p.id = d.plan_id
            WHERE d.scope = $scope AND d.document = $document AND p.status <> 2
            LIMIT 1
            """;
        command.Parameters.AddWithValue("$scope", scope);
        command.Parameters.AddWithValue("$document", documentId);
        return ValueTask.FromResult(command.ExecuteScalar() is not null);
    }

    public ValueTask<bool> IsSubjectFrozenAsync(string scope, string subjectId, CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        if (string.IsNullOrEmpty(subjectId))
        {
            return ValueTask.FromResult(false);
        }

        using var connection = _db.Open();
        using var command = connection.CreateCommand();
        command.CommandText = """
            SELECT 1 FROM rechunk_erasure_plan
            WHERE scope = $scope AND subject_id = $subject AND status <> 2
            LIMIT 1
            """;
        command.Parameters.AddWithValue("$scope", scope);
        command.Parameters.AddWithValue("$subject", subjectId);
        return ValueTask.FromResult(command.ExecuteScalar() is not null);
    }

    private ErasurePlan? Find(string scope, string selector)
    {
        using var connection = _db.Open();
        using var command = connection.CreateCommand();
        command.CommandText = """
            SELECT id FROM rechunk_erasure_plan
            WHERE scope = $scope AND selector = $selector AND status <> 2
            LIMIT 1
            """;
        command.Parameters.AddWithValue("$scope", scope);
        command.Parameters.AddWithValue("$selector", selector);
        var id = command.ExecuteScalar() as string;
        return id is null ? null : Read(connection, scope, id);
    }

    private static void Insert(SqliteConnection connection, ErasurePlan plan)
    {
        using var command = connection.CreateCommand();
        command.CommandText = """
            INSERT INTO rechunk_erasure_plan (
                scope, id, kind, selector, document, source, subject_kind, subject_id, reason, requested_by,
                status, created_at, updated_at, batch_size, manifests_done, letters_done, vectors_deleted, state_rows,
                documents, refs_removed, revisions, subject_links, linked_chunks, extra_rows, receipt_ready,
                receipt_available, receipt_id, receipt_at, key_version, signature, audit_receipt_id)
            VALUES (
                $scope, $id, $kind, $selector, $document, $source, $subjectKind, $subjectId, $reason, $actor,
                $status, $created, $updated, $batch, $manifests, $letters, $vectors, $rows,
                $documents, $refs, $revisions, $links, $linked, $extra, $ready,
                $available, $receiptId, $receiptAt, $keyVersion, $signature, $auditId)
            """;
        Bind(command, plan);
        command.ExecuteNonQuery();
        InsertChildren(connection, plan);
    }

    private static void InsertChildren(SqliteConnection connection, ErasurePlan plan)
    {
        foreach (var chunk in plan.Chunks)
        {
            using var command = connection.CreateCommand();
            command.CommandText = """
                INSERT INTO rechunk_erasure_chunk (scope, plan_id, chunk, role, done, document, source)
                VALUES ($scope, $id, $chunk, $role, $done, $document, $source)
                """;
            command.Parameters.AddWithValue("$scope", plan.Scope);
            command.Parameters.AddWithValue("$id", plan.Id);
            command.Parameters.AddWithValue("$chunk", chunk.Id);
            command.Parameters.AddWithValue("$role", (int)chunk.Role);
            command.Parameters.AddWithValue("$done", chunk.Done ? 1 : 0);
            command.Parameters.AddWithValue("$document", (object?)chunk.DocumentId ?? DBNull.Value);
            command.Parameters.AddWithValue("$source", (object?)chunk.Source ?? DBNull.Value);
            command.ExecuteNonQuery();
        }

        foreach (var document in plan.DocumentsToClear)
        {
            using var command = connection.CreateCommand();
            command.CommandText = """
                INSERT INTO rechunk_erasure_doc (scope, plan_id, document, cleared)
                VALUES ($scope, $id, $document, $cleared)
                """;
            command.Parameters.AddWithValue("$scope", plan.Scope);
            command.Parameters.AddWithValue("$id", plan.Id);
            command.Parameters.AddWithValue("$document", document.Id);
            command.Parameters.AddWithValue("$cleared", document.Cleared ? 1 : 0);
            command.ExecuteNonQuery();
        }
    }

    private static void DeleteChildren(SqliteConnection connection, string scope, string planId)
    {
        using var chunks = connection.CreateCommand();
        chunks.CommandText = "DELETE FROM rechunk_erasure_chunk WHERE scope = $scope AND plan_id = $id";
        chunks.Parameters.AddWithValue("$scope", scope);
        chunks.Parameters.AddWithValue("$id", planId);
        chunks.ExecuteNonQuery();
        using var docs = connection.CreateCommand();
        docs.CommandText = "DELETE FROM rechunk_erasure_doc WHERE scope = $scope AND plan_id = $id";
        docs.Parameters.AddWithValue("$scope", scope);
        docs.Parameters.AddWithValue("$id", planId);
        docs.ExecuteNonQuery();
    }

    private static void Bind(SqliteCommand command, ErasurePlan plan)
    {
        command.Parameters.AddWithValue("$scope", plan.Scope);
        command.Parameters.AddWithValue("$id", plan.Id);
        command.Parameters.AddWithValue("$kind", (int)plan.Kind);
        command.Parameters.AddWithValue("$selector", plan.Selector);
        command.Parameters.AddWithValue("$document", (object?)plan.DocumentId ?? DBNull.Value);
        command.Parameters.AddWithValue("$source", (object?)plan.Source ?? DBNull.Value);
        command.Parameters.AddWithValue("$subjectKind", (object?)plan.SubjectKind ?? DBNull.Value);
        command.Parameters.AddWithValue("$subjectId", (object?)plan.SubjectId ?? DBNull.Value);
        command.Parameters.AddWithValue("$reason", plan.Reason);
        command.Parameters.AddWithValue("$actor", plan.RequestedBy);
        command.Parameters.AddWithValue("$status", (int)plan.Status);
        command.Parameters.AddWithValue("$created", plan.CreatedAt.UtcTicks);
        command.Parameters.AddWithValue("$updated", plan.UpdatedAt.UtcTicks);
        command.Parameters.AddWithValue("$batch", plan.BatchSize);
        command.Parameters.AddWithValue("$manifests", plan.ManifestsDone ? 1 : 0);
        command.Parameters.AddWithValue("$letters", plan.LettersDone ? 1 : 0);
        command.Parameters.AddWithValue("$vectors", plan.VectorsDeleted);
        command.Parameters.AddWithValue("$rows", plan.StateRowsDeleted);
        command.Parameters.AddWithValue("$documents", plan.Documents);
        command.Parameters.AddWithValue("$refs", plan.ReferencesRemoved);
        command.Parameters.AddWithValue("$revisions", plan.RevisionsAffected);
        command.Parameters.AddWithValue("$links", plan.SubjectLinksRemoved);
        command.Parameters.AddWithValue("$linked", plan.LinkedChunks);
        command.Parameters.AddWithValue("$extra", plan.ExtraStateRows);
        command.Parameters.AddWithValue("$ready", plan.ReceiptReady ? 1 : 0);
        command.Parameters.AddWithValue("$available", plan.ReceiptAvailable ? 1 : 0);
        command.Parameters.AddWithValue("$receiptId", (object?)plan.ReceiptId ?? DBNull.Value);
        command.Parameters.AddWithValue("$receiptAt", plan.ReceiptAt is { } at ? at.UtcTicks : DBNull.Value);
        command.Parameters.AddWithValue("$keyVersion", plan.KeyVersion is { } version ? version : DBNull.Value);
        command.Parameters.AddWithValue("$signature", (object?)plan.Signature ?? DBNull.Value);
        command.Parameters.AddWithValue("$auditId", (object?)plan.AuditReceiptId ?? DBNull.Value);
    }

    private static ErasurePlan? Read(SqliteConnection connection, string scope, string planId)
    {
        using var command = connection.CreateCommand();
        command.CommandText = "SELECT * FROM rechunk_erasure_plan WHERE scope = $scope AND id = $id";
        command.Parameters.AddWithValue("$scope", scope);
        command.Parameters.AddWithValue("$id", planId);
        using var reader = command.ExecuteReader();
        if (!reader.Read())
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
            ManifestsDone = reader.GetInt32(reader.GetOrdinal("manifests_done")) != 0,
            LettersDone = reader.GetInt32(reader.GetOrdinal("letters_done")) != 0,
            VectorsDeleted = reader.GetInt32(reader.GetOrdinal("vectors_deleted")),
            StateRowsDeleted = reader.GetInt32(reader.GetOrdinal("state_rows")),
            Documents = reader.GetInt32(reader.GetOrdinal("documents")),
            ReferencesRemoved = reader.GetInt32(reader.GetOrdinal("refs_removed")),
            RevisionsAffected = reader.GetInt32(reader.GetOrdinal("revisions")),
            SubjectLinksRemoved = reader.GetInt32(reader.GetOrdinal("subject_links")),
            LinkedChunks = reader.GetInt32(reader.GetOrdinal("linked_chunks")),
            ExtraStateRows = reader.GetInt32(reader.GetOrdinal("extra_rows")),
            ReceiptReady = reader.GetInt32(reader.GetOrdinal("receipt_ready")) != 0,
            ReceiptAvailable = reader.GetInt32(reader.GetOrdinal("receipt_available")) != 0,
            ReceiptId = Text(reader, "receipt_id"),
            ReceiptAt = reader.IsDBNull(reader.GetOrdinal("receipt_at"))
                ? null
                : new DateTimeOffset(reader.GetInt64(reader.GetOrdinal("receipt_at")), TimeSpan.Zero),
            KeyVersion = reader.IsDBNull(reader.GetOrdinal("key_version")) ? null : reader.GetInt32(reader.GetOrdinal("key_version")),
            Signature = Text(reader, "signature"),
            AuditReceiptId = Text(reader, "audit_receipt_id"),
        };
        reader.Dispose();
        return plan with { Chunks = ReadChunks(connection, scope, planId), DocumentsToClear = ReadDocs(connection, scope, planId) };
    }

    private static List<ErasurePlanChunk> ReadChunks(SqliteConnection connection, string scope, string planId)
    {
        using var command = connection.CreateCommand();
        command.CommandText = """
            SELECT chunk, role, done, document, source FROM rechunk_erasure_chunk
            WHERE scope = $scope AND plan_id = $id ORDER BY chunk
            """;
        command.Parameters.AddWithValue("$scope", scope);
        command.Parameters.AddWithValue("$id", planId);
        var list = new List<ErasurePlanChunk>();
        using var reader = command.ExecuteReader();
        while (reader.Read())
        {
            list.Add(new ErasurePlanChunk(
                reader.GetString(0),
                (ErasureChunkRole)reader.GetInt32(1),
                reader.GetInt32(2) != 0,
                reader.IsDBNull(3) ? null : reader.GetString(3),
                reader.IsDBNull(4) ? null : reader.GetString(4)));
        }

        return list;
    }

    private static List<ErasurePlanDocument> ReadDocs(SqliteConnection connection, string scope, string planId)
    {
        using var command = connection.CreateCommand();
        command.CommandText = """
            SELECT document, cleared FROM rechunk_erasure_doc
            WHERE scope = $scope AND plan_id = $id ORDER BY document
            """;
        command.Parameters.AddWithValue("$scope", scope);
        command.Parameters.AddWithValue("$id", planId);
        var list = new List<ErasurePlanDocument>();
        using var reader = command.ExecuteReader();
        while (reader.Read())
        {
            list.Add(new ErasurePlanDocument(reader.GetString(0), reader.GetInt32(1) != 0));
        }

        return list;
    }

    private static string? Text(SqliteDataReader reader, string column)
    {
        var ordinal = reader.GetOrdinal(column);
        return reader.IsDBNull(ordinal) ? null : reader.GetString(ordinal);
    }
}
