using Microsoft.Data.Sqlite;

namespace Rechunk.Storage.Sqlite;

/// <summary>Opens connections and makes sure the tables are there. Shared by the backend and the dead letter store.</summary>
internal sealed class SqliteDatabase
{
    private static readonly object Gate = new();
    private static readonly HashSet<string> Ready = new(StringComparer.Ordinal);

    private readonly string _connectionString;

    public SqliteDatabase(string connectionString)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(connectionString);
        _connectionString = connectionString;
    }

    public const string Schema = """
        CREATE TABLE IF NOT EXISTS rechunk_exact (
            scope        TEXT    NOT NULL,
            hash         BLOB    NOT NULL,
            chunk        TEXT    NOT NULL,
            committed    INTEGER NOT NULL,
            holder       TEXT    NOT NULL,
            lease_until  INTEGER NOT NULL,
            hash_version INTEGER NOT NULL DEFAULT 1,
            key_version  INTEGER NOT NULL DEFAULT 0,
            text_id      TEXT    NOT NULL DEFAULT '',
            lease_token  TEXT    NOT NULL DEFAULT '',
            PRIMARY KEY (scope, hash)
        ) WITHOUT ROWID;

        CREATE INDEX IF NOT EXISTS ix_rechunk_exact_chunk ON rechunk_exact (scope, chunk);
        CREATE INDEX IF NOT EXISTS ix_rechunk_exact_text ON rechunk_exact (scope, text_id);
        CREATE INDEX IF NOT EXISTS ix_rechunk_exact_expired ON rechunk_exact (scope, lease_until) WHERE committed = 0;

        CREATE TABLE IF NOT EXISTS rechunk_scope_hash (
            scope        TEXT    NOT NULL PRIMARY KEY,
            hash_version INTEGER NOT NULL,
            key_version  INTEGER NOT NULL,
            migrating    INTEGER NOT NULL DEFAULT 0
        ) WITHOUT ROWID;

        CREATE TABLE IF NOT EXISTS rechunk_id_map (
            scope   TEXT NOT NULL,
            old_id  TEXT NOT NULL,
            new_id  TEXT NOT NULL,
            PRIMARY KEY (scope, old_id)
        ) WITHOUT ROWID;

        CREATE TABLE IF NOT EXISTS rechunk_band_entry (
            scope    TEXT    NOT NULL,
            kind     INTEGER NOT NULL,
            id       TEXT    NOT NULL,
            payload  BLOB    NOT NULL,
            PRIMARY KEY (scope, kind, id)
        ) WITHOUT ROWID;

        CREATE TABLE IF NOT EXISTS rechunk_band_key (
            scope  TEXT    NOT NULL,
            kind   INTEGER NOT NULL,
            band   INTEGER NOT NULL,
            key    INTEGER NOT NULL,
            id     TEXT    NOT NULL,
            PRIMARY KEY (scope, kind, band, key, id)
        ) WITHOUT ROWID;

        CREATE TABLE IF NOT EXISTS rechunk_dead_letter (
            id        TEXT    NOT NULL PRIMARY KEY,
            scope     TEXT    NOT NULL,
            chunk     TEXT    NOT NULL,
            document  TEXT,
            ordinal   INTEGER NOT NULL,
            stage     INTEGER NOT NULL,
            reason    TEXT    NOT NULL,
            attempts  INTEGER NOT NULL,
            failed_at INTEGER NOT NULL,
            body      TEXT,
            language  TEXT
        );

        CREATE INDEX IF NOT EXISTS ix_rechunk_dead_letter_scope ON rechunk_dead_letter (scope, failed_at);

        CREATE TABLE IF NOT EXISTS rechunk_doc (
            scope       TEXT    NOT NULL,
            document    TEXT    NOT NULL,
            revision    INTEGER NOT NULL,
            updated_at  INTEGER NOT NULL,
            source      TEXT,
            PRIMARY KEY (scope, document)
        ) WITHOUT ROWID;

        CREATE TABLE IF NOT EXISTS rechunk_doc_chunk (
            scope           TEXT    NOT NULL,
            document        TEXT    NOT NULL,
            seq             INTEGER NOT NULL,
            ordinal         INTEGER NOT NULL,
            id              TEXT    NOT NULL,
            target          TEXT    NOT NULL,
            language        TEXT,
            first_revision  INTEGER NOT NULL,
            previous_ordinal INTEGER,
            replaces        TEXT,
            PRIMARY KEY (scope, document, seq)
        ) WITHOUT ROWID;

        CREATE TABLE IF NOT EXISTS rechunk_ref (
            scope        TEXT    NOT NULL,
            chunk        TEXT    NOT NULL,
            count        INTEGER NOT NULL,
            state        INTEGER NOT NULL,
            holder       TEXT    NOT NULL,
            lease_until  INTEGER NOT NULL,
            PRIMARY KEY (scope, chunk)
        ) WITHOUT ROWID;

        CREATE TABLE IF NOT EXISTS rechunk_alias (
            scope   TEXT NOT NULL,
            target  TEXT NOT NULL,
            alias   TEXT NOT NULL,
            PRIMARY KEY (scope, target, alias)
        ) WITHOUT ROWID;

        CREATE TABLE IF NOT EXISTS rechunk_audit (
            id        TEXT    NOT NULL PRIMARY KEY,
            at_ms     INTEGER NOT NULL,
            scope     TEXT    NOT NULL,
            document  TEXT    NOT NULL,
            chunk     TEXT    NOT NULL,
            source    TEXT    NOT NULL,
            kind      INTEGER NOT NULL,
            body      TEXT    NOT NULL
        ) WITHOUT ROWID;

        CREATE INDEX IF NOT EXISTS ix_rechunk_audit_time ON rechunk_audit (at_ms, id);
        CREATE INDEX IF NOT EXISTS ix_rechunk_audit_document ON rechunk_audit (document, at_ms);
        CREATE INDEX IF NOT EXISTS ix_rechunk_audit_chunk ON rechunk_audit (chunk, at_ms);
        CREATE INDEX IF NOT EXISTS ix_rechunk_audit_source ON rechunk_audit (source, at_ms);

        CREATE TABLE IF NOT EXISTS rechunk_audit_finding (
            type      TEXT NOT NULL,
            event_id  TEXT NOT NULL,
            PRIMARY KEY (type, event_id)
        ) WITHOUT ROWID;

        CREATE TABLE IF NOT EXISTS rechunk_audit_outbox (
            seq   INTEGER PRIMARY KEY AUTOINCREMENT,
            id    TEXT    NOT NULL UNIQUE,
            body  TEXT    NOT NULL
        );

        CREATE TABLE IF NOT EXISTS rechunk_wrapped_key (
            scope              TEXT    NOT NULL PRIMARY KEY,
            version            INTEGER NOT NULL,
            nonce              BLOB    NOT NULL,
            tag                BLOB    NOT NULL,
            ciphertext         BLOB    NOT NULL,
            protector_id       TEXT,
            protector_version  TEXT,
            wrap_algorithm     TEXT
        ) WITHOUT ROWID;

        CREATE TABLE IF NOT EXISTS rechunk_wrapped_key_history (
            scope              TEXT    NOT NULL,
            version            INTEGER NOT NULL,
            nonce              BLOB    NOT NULL,
            tag                BLOB    NOT NULL,
            ciphertext         BLOB    NOT NULL,
            protector_id       TEXT,
            protector_version  TEXT,
            wrap_algorithm     TEXT,
            PRIMARY KEY (scope, version)
        ) WITHOUT ROWID;

        CREATE TABLE IF NOT EXISTS rechunk_subject (
            scope    TEXT NOT NULL,
            chunk    TEXT NOT NULL,
            kind     TEXT NOT NULL,
            subject  TEXT NOT NULL,
            PRIMARY KEY (scope, chunk, subject)
        ) WITHOUT ROWID;

        CREATE TABLE IF NOT EXISTS rechunk_erasure_plan (
            scope              TEXT    NOT NULL,
            id                 TEXT    NOT NULL,
            kind               INTEGER NOT NULL,
            selector           TEXT    NOT NULL,
            document           TEXT,
            source             TEXT,
            subject_kind       TEXT,
            subject_id         TEXT,
            reason             TEXT    NOT NULL,
            requested_by       TEXT    NOT NULL,
            status             INTEGER NOT NULL,
            created_at         INTEGER NOT NULL,
            updated_at         INTEGER NOT NULL,
            batch_size         INTEGER NOT NULL,
            manifests_done     INTEGER NOT NULL,
            letters_done       INTEGER NOT NULL,
            vectors_deleted    INTEGER NOT NULL,
            state_rows         INTEGER NOT NULL,
            documents          INTEGER NOT NULL,
            refs_removed       INTEGER NOT NULL,
            revisions          INTEGER NOT NULL,
            subject_links      INTEGER NOT NULL,
            linked_chunks      INTEGER NOT NULL,
            extra_rows         INTEGER NOT NULL,
            receipt_ready      INTEGER NOT NULL,
            receipt_available  INTEGER NOT NULL,
            receipt_id         TEXT,
            receipt_at         INTEGER,
            key_version        INTEGER,
            signature          TEXT,
            audit_receipt_id   TEXT,
            PRIMARY KEY (scope, id)
        ) WITHOUT ROWID;

        CREATE TABLE IF NOT EXISTS rechunk_erasure_chunk (
            scope      TEXT    NOT NULL,
            plan_id    TEXT    NOT NULL,
            chunk      TEXT    NOT NULL,
            role       INTEGER NOT NULL,
            done       INTEGER NOT NULL,
            document   TEXT,
            source     TEXT,
            PRIMARY KEY (scope, plan_id, chunk)
        ) WITHOUT ROWID;

        CREATE TABLE IF NOT EXISTS rechunk_erasure_doc (
            scope     TEXT    NOT NULL,
            plan_id   TEXT    NOT NULL,
            document  TEXT    NOT NULL,
            cleared   INTEGER NOT NULL,
            PRIMARY KEY (scope, plan_id, document)
        ) WITHOUT ROWID;

        CREATE INDEX IF NOT EXISTS ix_rechunk_erasure_open ON rechunk_erasure_plan (scope, status, created_at);
        CREATE INDEX IF NOT EXISTS ix_rechunk_erasure_chunk ON rechunk_erasure_chunk (scope, chunk);
        CREATE INDEX IF NOT EXISTS ix_rechunk_erasure_doc ON rechunk_erasure_doc (scope, document);
        CREATE INDEX IF NOT EXISTS ix_rechunk_erasure_subject ON rechunk_erasure_plan (scope, subject_id);
        CREATE UNIQUE INDEX IF NOT EXISTS ux_rechunk_erasure_selector ON rechunk_erasure_plan (scope, selector) WHERE status <> 2;
        """;

    // Changes for databases that an older version created. CREATE TABLE IF NOT EXISTS does not touch an existing table.
    private static void Migrate(SqliteConnection connection)
    {
        if (!HasColumn(connection, "rechunk_doc", "source"))
        {
            try
            {
                Execute(connection, "ALTER TABLE rechunk_doc ADD COLUMN source TEXT;");
            }
            catch (SqliteException) when (HasColumn(connection, "rechunk_doc", "source"))
            {
                // another process added it between our check and our change
            }
        }

        Execute(connection, "CREATE INDEX IF NOT EXISTS ix_rechunk_doc_source ON rechunk_doc (scope, source, document);");
        Execute(connection, "CREATE INDEX IF NOT EXISTS ix_rechunk_doc_chunk_target ON rechunk_doc_chunk (scope, target);");
        Execute(connection, "CREATE INDEX IF NOT EXISTS ix_rechunk_doc_chunk_id ON rechunk_doc_chunk (scope, id);");

        if (!HasColumn(connection, "rechunk_dead_letter", "language"))
        {
            try
            {
                Execute(connection, "ALTER TABLE rechunk_dead_letter ADD COLUMN language TEXT;");
            }
            catch (SqliteException) when (HasColumn(connection, "rechunk_dead_letter", "language"))
            {
                // another process added it between our check and our change
            }
        }

        AddColumn(connection, "rechunk_exact", "hash_version", "ALTER TABLE rechunk_exact ADD COLUMN hash_version INTEGER NOT NULL DEFAULT 1;");
        AddColumn(connection, "rechunk_exact", "key_version", "ALTER TABLE rechunk_exact ADD COLUMN key_version INTEGER NOT NULL DEFAULT 0;");
        AddColumn(connection, "rechunk_exact", "text_id", "ALTER TABLE rechunk_exact ADD COLUMN text_id TEXT NOT NULL DEFAULT '';");
        AddColumn(connection, "rechunk_exact", "lease_token", "ALTER TABLE rechunk_exact ADD COLUMN lease_token TEXT NOT NULL DEFAULT '';");
        AddColumn(connection, "rechunk_scope_hash", "migrating", "ALTER TABLE rechunk_scope_hash ADD COLUMN migrating INTEGER NOT NULL DEFAULT 0;");
        AddColumn(connection, "rechunk_wrapped_key", "protector_id", "ALTER TABLE rechunk_wrapped_key ADD COLUMN protector_id TEXT;");
        AddColumn(connection, "rechunk_wrapped_key", "protector_version", "ALTER TABLE rechunk_wrapped_key ADD COLUMN protector_version TEXT;");
        AddColumn(connection, "rechunk_wrapped_key", "wrap_algorithm", "ALTER TABLE rechunk_wrapped_key ADD COLUMN wrap_algorithm TEXT;");
        Execute(connection, "CREATE INDEX IF NOT EXISTS ix_rechunk_exact_expired ON rechunk_exact (scope, lease_until) WHERE committed = 0;");
        Execute(connection, """
            CREATE TABLE IF NOT EXISTS rechunk_wrapped_key_history (
                scope              TEXT    NOT NULL,
                version            INTEGER NOT NULL,
                nonce              BLOB    NOT NULL,
                tag                BLOB    NOT NULL,
                ciphertext         BLOB    NOT NULL,
                protector_id       TEXT,
                protector_version  TEXT,
                wrap_algorithm     TEXT,
                PRIMARY KEY (scope, version)
            ) WITHOUT ROWID;
            """);
        Execute(connection, """
            CREATE TABLE IF NOT EXISTS rechunk_subject (
                scope    TEXT NOT NULL,
                chunk    TEXT NOT NULL,
                kind     TEXT NOT NULL,
                subject  TEXT NOT NULL,
                PRIMARY KEY (scope, chunk, subject)
            ) WITHOUT ROWID;
            """);
        Execute(connection, "CREATE INDEX IF NOT EXISTS ix_rechunk_subject_lookup ON rechunk_subject (scope, kind, subject);");
        Execute(connection, """
            CREATE TABLE IF NOT EXISTS rechunk_erasure_plan (
                scope              TEXT    NOT NULL,
                id                 TEXT    NOT NULL,
                kind               INTEGER NOT NULL,
                selector           TEXT    NOT NULL,
                document           TEXT,
                source             TEXT,
                subject_kind       TEXT,
                subject_id         TEXT,
                reason             TEXT    NOT NULL,
                requested_by       TEXT    NOT NULL,
                status             INTEGER NOT NULL,
                created_at         INTEGER NOT NULL,
                updated_at         INTEGER NOT NULL,
                batch_size         INTEGER NOT NULL,
                manifests_done     INTEGER NOT NULL,
                letters_done       INTEGER NOT NULL,
                vectors_deleted    INTEGER NOT NULL,
                state_rows         INTEGER NOT NULL,
                documents          INTEGER NOT NULL,
                refs_removed       INTEGER NOT NULL,
                revisions          INTEGER NOT NULL,
                subject_links      INTEGER NOT NULL,
                linked_chunks      INTEGER NOT NULL,
                extra_rows         INTEGER NOT NULL,
                receipt_ready      INTEGER NOT NULL,
                receipt_available  INTEGER NOT NULL,
                receipt_id         TEXT,
                receipt_at         INTEGER,
                key_version        INTEGER,
                signature          TEXT,
                audit_receipt_id   TEXT,
                PRIMARY KEY (scope, id)
            ) WITHOUT ROWID;
            """);
        Execute(connection, """
            CREATE TABLE IF NOT EXISTS rechunk_erasure_chunk (
                scope      TEXT    NOT NULL,
                plan_id    TEXT    NOT NULL,
                chunk      TEXT    NOT NULL,
                role       INTEGER NOT NULL,
                done       INTEGER NOT NULL,
                document   TEXT,
                source     TEXT,
                PRIMARY KEY (scope, plan_id, chunk)
            ) WITHOUT ROWID;
            """);
        Execute(connection, """
            CREATE TABLE IF NOT EXISTS rechunk_erasure_doc (
                scope     TEXT    NOT NULL,
                plan_id   TEXT    NOT NULL,
                document  TEXT    NOT NULL,
                cleared   INTEGER NOT NULL,
                PRIMARY KEY (scope, plan_id, document)
            ) WITHOUT ROWID;
            """);
        Execute(connection, "CREATE INDEX IF NOT EXISTS ix_rechunk_erasure_open ON rechunk_erasure_plan (scope, status, created_at);");
        Execute(connection, "CREATE INDEX IF NOT EXISTS ix_rechunk_erasure_chunk ON rechunk_erasure_chunk (scope, chunk);");
        Execute(connection, "CREATE INDEX IF NOT EXISTS ix_rechunk_erasure_doc ON rechunk_erasure_doc (scope, document);");
        Execute(connection, "CREATE INDEX IF NOT EXISTS ix_rechunk_erasure_subject ON rechunk_erasure_plan (scope, subject_id);");
        Execute(connection, "CREATE UNIQUE INDEX IF NOT EXISTS ux_rechunk_erasure_selector ON rechunk_erasure_plan (scope, selector) WHERE status <> 2;");
        Execute(connection, "CREATE INDEX IF NOT EXISTS ix_rechunk_exact_chunk ON rechunk_exact (scope, chunk);");
        Execute(connection, "CREATE INDEX IF NOT EXISTS ix_rechunk_exact_text ON rechunk_exact (scope, text_id);");
    }

    private static void AddColumn(SqliteConnection connection, string table, string column, string sql)
    {
        if (HasColumn(connection, table, column))
        {
            return;
        }

        try
        {
            Execute(connection, sql);
        }
        catch (SqliteException) when (HasColumn(connection, table, column))
        {
            // another process added it between our check and our change
        }
    }

    private static bool HasColumn(SqliteConnection connection, string table, string column)
    {
        using var command = connection.CreateCommand();
        command.CommandText = $"PRAGMA table_info({table});";
        using var reader = command.ExecuteReader();
        while (reader.Read())
        {
            if (string.Equals(reader.GetString(1), column, StringComparison.OrdinalIgnoreCase))
            {
                return true;
            }
        }

        return false;
    }

    public SqliteConnection Open()
    {
        // The counting connection is only for a test that is measuring statements. Callers otherwise get the normal one.
        SqliteConnection connection = SqliteCommandCounter.IsActive
            ? new CountingSqliteConnection(_connectionString)
            : new SqliteConnection(_connectionString);
        connection.Open();

        // the first caller creates the tables and everybody else waits for that before they use the database
        lock (Gate)
        {
            if (!Ready.Contains(_connectionString))
            {
                try
                {
                    Execute(connection, "PRAGMA journal_mode = WAL;");
                    Execute(connection, Schema);
                    Migrate(connection);
                    Ready.Add(_connectionString);
                }
                catch
                {
                    connection.Dispose();
                    throw;
                }
            }
        }

        return connection;
    }

    /// <summary>Runs the work in one write transaction. BEGIN IMMEDIATE takes the write lock up front, so two workers never read the same row and both write it.</summary>
    public T InTransaction<T>(Func<SqliteConnection, T> work)
    {
        using var connection = Open();
        Execute(connection, "BEGIN IMMEDIATE;");
        try
        {
            var result = work(connection);
            Execute(connection, "COMMIT;");
            return result;
        }
        catch
        {
            try
            {
                Execute(connection, "ROLLBACK;");
            }
            catch (SqliteException)
            {
                // the original error is the one worth seeing
            }

            throw;
        }
    }

    public static void Execute(SqliteConnection connection, string sql)
    {
        using var command = connection.CreateCommand();
        command.CommandText = sql;
        command.ExecuteNonQuery();
    }
}
