using System.Data;
using Microsoft.Data.SqlClient;

namespace Rechunk.Storage.SqlServer;

/// <summary>
/// Wrapped scope keys in SQL Server. The table holds the nonce, tag, and ciphertext.
/// A Key Vault row also stores the vault key id, the vault key version, and the wrap algorithm.
/// The wrapping key is not stored, and it is not written to a log by this class.
///
/// A new process that opens the same database with the same wrapping key gets the same scope key.
/// A wrong wrapping key, or a record whose scope or version was changed, fails to unwrap.
/// That failure does not delete or replace the row. Create does not invent a new key over an
/// existing one that cannot be read.
///
/// The database is not a secure erase. A backup or a copy of the database still has the wrapped keys.
/// The caller has to keep the wrapping key. Losing it means the scope keys in this database cannot be opened.
/// </summary>
public sealed class SqlServerWrappedKeyStore : IWrappedKeyStore
{
    private readonly SqlServerDatabase _db;

    public SqlServerWrappedKeyStore(SqlServerStorageOptions options)
    {
        ArgumentNullException.ThrowIfNull(options);
        _db = new SqlServerDatabase(options);
    }

    public SqlServerWrappedKeyStore(string connectionString)
        : this(new SqlServerStorageOptions { ConnectionString = connectionString })
    {
    }

    public async ValueTask<WrappedKeyRecord?> ReadAsync(string scope, CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        await using var connection = await _db.OpenAsync(ct).ConfigureAwait(false);
        await using var command = SqlServerDatabase.Command(connection, null,
            "SELECT version, nonce, tag, ciphertext, protector_id, protector_version, wrap_algorithm FROM " + _db.Names.WrappedKey + " WHERE scope = @s");
        command.Parameters.AddWithValue("@s", scope);
        await using var reader = await command.ExecuteReaderAsync(ct).ConfigureAwait(false);
        if (!await reader.ReadAsync(ct).ConfigureAwait(false))
        {
            return null;
        }

        return new WrappedKeyRecord(scope, reader.IsDBNull(0) ? 0 : reader.GetInt32(0), Blob(reader, 1), Blob(reader, 2), Blob(reader, 3))
        {
            ProtectorId = reader.IsDBNull(4) ? null : reader.GetString(4),
            ProtectorVersion = reader.IsDBNull(5) ? null : reader.GetString(5),
            WrapAlgorithm = reader.IsDBNull(6) ? null : reader.GetString(6),
        };
    }

    public async ValueTask<bool> TryAddAsync(WrappedKeyRecord record, CancellationToken ct = default)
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

        var nonce = (byte[])record.Nonce.Clone();
        var tag = (byte[])record.Tag.Clone();
        var ciphertext = (byte[])record.Ciphertext.Clone();
        try
        {
            return await _db.InTransactionAsync(async (connection, transaction, token) =>
            {
                await using var command = SqlServerDatabase.Command(connection, transaction,
                    "INSERT INTO " + _db.Names.WrappedKey +
                    " (scope, version, nonce, tag, ciphertext, protector_id, protector_version, wrap_algorithm) " +
                    "VALUES (@s, @v, @n, @t, @c, @p, @pv, @a)");
                command.Parameters.AddWithValue("@s", record.Scope);
                command.Parameters.AddWithValue("@v", record.Version);
                command.Parameters.Add("@n", SqlDbType.VarBinary, -1).Value = nonce;
                command.Parameters.Add("@t", SqlDbType.VarBinary, -1).Value = tag;
                command.Parameters.Add("@c", SqlDbType.VarBinary, -1).Value = ciphertext;
                command.Parameters.AddWithValue("@p", (object?)record.ProtectorId ?? DBNull.Value);
                command.Parameters.AddWithValue("@pv", (object?)record.ProtectorVersion ?? DBNull.Value);
                command.Parameters.AddWithValue("@a", (object?)record.WrapAlgorithm ?? DBNull.Value);
                await command.ExecuteNonQueryAsync(token).ConfigureAwait(false);
                return true;
            }, IsolationLevel.ReadCommitted, ct).ConfigureAwait(false);
        }
        catch (SqlException ex) when (SqlServerDatabase.IsDuplicateKey(ex))
        {
            return false;
        }
    }

    public async ValueTask<WrappedKeyRecord?> ReadVersionAsync(string scope, int version, CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        await using var connection = await _db.OpenAsync(ct).ConfigureAwait(false);
        var current = await ReadAsync(connection, _db.Names.WrappedKey, scope, version, ct).ConfigureAwait(false);
        if (current is not null)
        {
            return current;
        }

        return await ReadAsync(connection, _db.Names.WrappedKeyHistory, scope, version, ct).ConfigureAwait(false);
    }

    public async ValueTask<bool> TryRotateAsync(WrappedKeyRecord next, int expectedVersion, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(next);
        ct.ThrowIfCancellationRequested();
        CheckRecord(next);
        if (next.Version != expectedVersion + 1)
        {
            throw new ArgumentException("The next key has to be the following version.", nameof(next));
        }

        try
        {
            return await _db.InTransactionAsync(async (connection, transaction, token) =>
            {
                await using var read = SqlServerDatabase.Command(connection, transaction,
                    "SELECT version, nonce, tag, ciphertext, protector_id, protector_version, wrap_algorithm FROM " + _db.Names.WrappedKey +
                    " WITH (UPDLOCK, HOLDLOCK) WHERE scope = @s");
                read.Parameters.AddWithValue("@s", next.Scope);
                await using var reader = await read.ExecuteReaderAsync(token).ConfigureAwait(false);
                if (!await reader.ReadAsync(token).ConfigureAwait(false))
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
                await reader.CloseAsync().ConfigureAwait(false);

                await using (var history = SqlServerDatabase.Command(connection, transaction,
                    "INSERT INTO " + _db.Names.WrappedKeyHistory +
                    " (scope, version, nonce, tag, ciphertext, protector_id, protector_version, wrap_algorithm) " +
                    "SELECT @s, @v, @n, @t, @c, @p, @pv, @a WHERE NOT EXISTS (SELECT 1 FROM " + _db.Names.WrappedKeyHistory +
                    " WHERE scope = @s AND version = @v)"))
                {
                    Bind(history, previous);
                    await history.ExecuteNonQueryAsync(token).ConfigureAwait(false);
                }

                await using var update = SqlServerDatabase.Command(connection, transaction,
                    "UPDATE " + _db.Names.WrappedKey +
                    " SET version = @v, nonce = @n, tag = @t, ciphertext = @c, protector_id = @p, protector_version = @pv, wrap_algorithm = @a " +
                    "WHERE scope = @s AND version = @expected");
                Bind(update, next);
                update.Parameters.AddWithValue("@expected", expectedVersion);
                return await update.ExecuteNonQueryAsync(token).ConfigureAwait(false) == 1;
            }, IsolationLevel.ReadCommitted, ct).ConfigureAwait(false);
        }
        catch (SqlException ex) when (SqlServerDatabase.IsDuplicateKey(ex))
        {
            return false;
        }
    }

    private static async Task<WrappedKeyRecord?> ReadAsync(SqlConnection connection, string table, string scope, int version, CancellationToken ct)
    {
        await using var command = SqlServerDatabase.Command(connection, null,
            "SELECT version, nonce, tag, ciphertext, protector_id, protector_version, wrap_algorithm FROM " + table + " WHERE scope = @s AND version = @v");
        command.Parameters.AddWithValue("@s", scope);
        command.Parameters.AddWithValue("@v", version);
        await using var reader = await command.ExecuteReaderAsync(ct).ConfigureAwait(false);
        if (!await reader.ReadAsync(ct).ConfigureAwait(false))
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

    private static void Bind(SqlCommand command, WrappedKeyRecord record)
    {
        command.Parameters.AddWithValue("@s", record.Scope);
        command.Parameters.AddWithValue("@v", record.Version);
        command.Parameters.Add("@n", SqlDbType.VarBinary, -1).Value = record.Nonce;
        command.Parameters.Add("@t", SqlDbType.VarBinary, -1).Value = record.Tag;
        command.Parameters.Add("@c", SqlDbType.VarBinary, -1).Value = record.Ciphertext;
        command.Parameters.AddWithValue("@p", (object?)record.ProtectorId ?? DBNull.Value);
        command.Parameters.AddWithValue("@pv", (object?)record.ProtectorVersion ?? DBNull.Value);
        command.Parameters.AddWithValue("@a", (object?)record.WrapAlgorithm ?? DBNull.Value);
    }

    private static byte[] Blob(SqlDataReader reader, int ordinal)
    {
        if (reader.IsDBNull(ordinal))
        {
            return Array.Empty<byte>();
        }

        return (byte[])((byte[])reader.GetValue(ordinal)).Clone();
    }
}
