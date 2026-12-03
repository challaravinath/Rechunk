using Microsoft.Data.Sqlite;

namespace Rechunk.Storage.Sqlite;

/// <summary>
/// Wrapped scope keys in the Rechunk SQLite file. The table holds the nonce, tag, and ciphertext.
/// A Key Vault row also stores the vault key id, the vault key version, and the wrap algorithm.
/// The wrapping key is not stored, and it is not written to a log by this class.
///
/// A new process that opens the same file with the same wrapping key gets the same scope key.
/// A wrong wrapping key, or a record whose scope or version was changed, fails to unwrap.
/// That failure does not delete or replace the row. Create does not invent a new key over an
/// existing one that cannot be read.
///
/// The file is not a secure erase. A backup or a copy of the file still has the wrapped keys.
/// The caller has to keep the wrapping key. Losing it means the scope keys in this file cannot be opened.
/// Existing fingerprint rows are not changed when this table is added.
/// </summary>
public sealed class SqliteWrappedKeyStore : IWrappedKeyStore
{
    private readonly SqliteDatabase _db;

    public SqliteWrappedKeyStore(string connectionString)
    {
        _db = new SqliteDatabase(connectionString);
    }

    public SqliteWrappedKeyStore(SqliteStorageOptions options)
    {
        ArgumentNullException.ThrowIfNull(options);
        _db = new SqliteDatabase(options.ConnectionString);
    }

    public ValueTask<WrappedKeyRecord?> ReadAsync(string scope, CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        using var connection = _db.Open();
        using var command = connection.CreateCommand();
        command.CommandText = """
            SELECT version, nonce, tag, ciphertext, protector_id, protector_version, wrap_algorithm
            FROM rechunk_wrapped_key
            WHERE scope = $scope
            """;
        command.Parameters.AddWithValue("$scope", scope);
        using var reader = command.ExecuteReader();
        if (!reader.Read())
        {
            return ValueTask.FromResult<WrappedKeyRecord?>(null);
        }

        return ValueTask.FromResult<WrappedKeyRecord?>(new WrappedKeyRecord(
            scope,
            reader.IsDBNull(0) ? 0 : reader.GetInt32(0),
            Blob(reader, 1),
            Blob(reader, 2),
            Blob(reader, 3))
        {
            ProtectorId = reader.IsDBNull(4) ? null : reader.GetString(4),
            ProtectorVersion = reader.IsDBNull(5) ? null : reader.GetString(5),
            WrapAlgorithm = reader.IsDBNull(6) ? null : reader.GetString(6),
        });
    }

    public ValueTask<bool> TryAddAsync(WrappedKeyRecord record, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(record);
        ct.ThrowIfCancellationRequested();
        if (string.IsNullOrWhiteSpace(record.Scope))
        {
            throw new ArgumentException("Scope cannot be empty.", nameof(record));
        }

        if (record.Version < 1 || record.Nonce is null || record.Tag is null || record.Ciphertext is null || record.Ciphertext.Length == 0)
        {
            throw new ArgumentException("The wrapped record is not a scope key this version can store.", nameof(record));
        }

        var vault = !string.IsNullOrEmpty(record.ProtectorId);
        if (vault)
        {
            if (string.IsNullOrEmpty(record.ProtectorVersion) || string.IsNullOrEmpty(record.WrapAlgorithm))
            {
                throw new ArgumentException("A vault wrapped record needs the key version and the algorithm.", nameof(record));
            }
        }
        else if (record.Nonce.Length != 12 || record.Tag.Length != 16 || record.Ciphertext.Length != ScopeKey.MaterialLength)
        {
            throw new ArgumentException("The wrapped record is not a scope key this version can store.", nameof(record));
        }

        try
        {
            _db.InTransaction(connection =>
            {
                using var command = connection.CreateCommand();
                command.CommandText = """
                    INSERT INTO rechunk_wrapped_key
                        (scope, version, nonce, tag, ciphertext, protector_id, protector_version, wrap_algorithm)
                    VALUES ($scope, $version, $nonce, $tag, $ciphertext, $protector, $protectorVersion, $algorithm)
                    """;
                command.Parameters.AddWithValue("$scope", record.Scope);
                command.Parameters.AddWithValue("$version", record.Version);
                command.Parameters.AddWithValue("$nonce", record.Nonce);
                command.Parameters.AddWithValue("$tag", record.Tag);
                command.Parameters.AddWithValue("$ciphertext", record.Ciphertext);
                command.Parameters.AddWithValue("$protector", (object?)record.ProtectorId ?? DBNull.Value);
                command.Parameters.AddWithValue("$protectorVersion", (object?)record.ProtectorVersion ?? DBNull.Value);
                command.Parameters.AddWithValue("$algorithm", (object?)record.WrapAlgorithm ?? DBNull.Value);
                command.ExecuteNonQuery();
                return true;
            });
            return ValueTask.FromResult(true);
        }
        catch (SqliteException ex) when (ex.SqliteErrorCode == 19 && ex.SqliteExtendedErrorCode == 1555)
        {
            // another caller inserted this scope first
            return ValueTask.FromResult(false);
        }
    }

    public ValueTask<WrappedKeyRecord?> ReadVersionAsync(string scope, int version, CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        using var connection = _db.Open();
        var current = Read(connection, "rechunk_wrapped_key", scope, version);
        if (current is not null)
        {
            return ValueTask.FromResult<WrappedKeyRecord?>(current);
        }

        return ValueTask.FromResult(Read(connection, "rechunk_wrapped_key_history", scope, version));
    }

    public ValueTask<bool> TryRotateAsync(WrappedKeyRecord next, int expectedVersion, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(next);
        ct.ThrowIfCancellationRequested();
        CheckRecord(next);
        if (next.Version != expectedVersion + 1)
        {
            throw new ArgumentException("The next key has to be the following version.", nameof(next));
        }

        var rotated = _db.InTransaction(connection =>
        {
            using var read = connection.CreateCommand();
            read.CommandText = """
                SELECT version, nonce, tag, ciphertext, protector_id, protector_version, wrap_algorithm
                FROM rechunk_wrapped_key
                WHERE scope = $scope
                """;
            read.Parameters.AddWithValue("$scope", next.Scope);
            using var reader = read.ExecuteReader();
            if (!reader.Read())
            {
                return false;
            }

            var version = reader.GetInt32(0);
            if (version != expectedVersion)
            {
                return false;
            }

            var previous = new WrappedKeyRecord(next.Scope, version, Blob(reader, 1), Blob(reader, 2), Blob(reader, 3))
            {
                ProtectorId = reader.IsDBNull(4) ? null : reader.GetString(4),
                ProtectorVersion = reader.IsDBNull(5) ? null : reader.GetString(5),
                WrapAlgorithm = reader.IsDBNull(6) ? null : reader.GetString(6),
            };
            reader.Close();

            using (var history = connection.CreateCommand())
            {
                history.CommandText = """
                    INSERT OR IGNORE INTO rechunk_wrapped_key_history
                        (scope, version, nonce, tag, ciphertext, protector_id, protector_version, wrap_algorithm)
                    VALUES ($scope, $version, $nonce, $tag, $ciphertext, $protector, $protectorVersion, $algorithm)
                    """;
                Bind(history, previous);
                history.ExecuteNonQuery();
            }

            using var update = connection.CreateCommand();
            update.CommandText = """
                UPDATE rechunk_wrapped_key
                SET version = $version, nonce = $nonce, tag = $tag, ciphertext = $ciphertext,
                    protector_id = $protector, protector_version = $protectorVersion, wrap_algorithm = $algorithm
                WHERE scope = $scope AND version = $expected
                """;
            Bind(update, next);
            update.Parameters.AddWithValue("$expected", expectedVersion);
            return update.ExecuteNonQuery() == 1;
        });
        return ValueTask.FromResult(rotated);
    }

    private static WrappedKeyRecord? Read(SqliteConnection connection, string table, string scope, int version)
    {
        using var command = connection.CreateCommand();
        command.CommandText =
            "SELECT version, nonce, tag, ciphertext, protector_id, protector_version, wrap_algorithm FROM " + table + " WHERE scope = $scope AND version = $version";
        command.Parameters.AddWithValue("$scope", scope);
        command.Parameters.AddWithValue("$version", version);
        using var reader = command.ExecuteReader();
        if (!reader.Read())
        {
            return null;
        }

        return new WrappedKeyRecord(scope, reader.GetInt32(0), Blob(reader, 1), Blob(reader, 2), Blob(reader, 3))
        {
            ProtectorId = reader.IsDBNull(4) ? null : reader.GetString(4),
            ProtectorVersion = reader.IsDBNull(5) ? null : reader.GetString(5),
            WrapAlgorithm = reader.IsDBNull(6) ? null : reader.GetString(6),
        };
    }

    private static void CheckRecord(WrappedKeyRecord record)
    {
        if (string.IsNullOrWhiteSpace(record.Scope))
        {
            throw new ArgumentException("Scope cannot be empty.", nameof(record));
        }

        if (record.Version < 1 || record.Nonce is null || record.Tag is null || record.Ciphertext is null || record.Ciphertext.Length == 0)
        {
            throw new ArgumentException("The wrapped record is not a scope key this version can store.", nameof(record));
        }
    }

    private static void Bind(SqliteCommand command, WrappedKeyRecord record)
    {
        command.Parameters.AddWithValue("$scope", record.Scope);
        command.Parameters.AddWithValue("$version", record.Version);
        command.Parameters.AddWithValue("$nonce", record.Nonce);
        command.Parameters.AddWithValue("$tag", record.Tag);
        command.Parameters.AddWithValue("$ciphertext", record.Ciphertext);
        command.Parameters.AddWithValue("$protector", (object?)record.ProtectorId ?? DBNull.Value);
        command.Parameters.AddWithValue("$protectorVersion", (object?)record.ProtectorVersion ?? DBNull.Value);
        command.Parameters.AddWithValue("$algorithm", (object?)record.WrapAlgorithm ?? DBNull.Value);
    }

    private static byte[] Blob(SqliteDataReader reader, int ordinal) =>
        reader.IsDBNull(ordinal) ? Array.Empty<byte>() : (byte[])reader.GetValue(ordinal);
}
