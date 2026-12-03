using Microsoft.Data.Sqlite;

namespace Rechunk.Storage.Sqlite;

/// <summary>
/// The fingerprint backend on a SQLite file. Claims, commits and releases each run in one write transaction, so
/// several processes that open the same file get the same exactly-one-winner behavior as the other backends.
/// Use a file path in the connection string. A plain in memory database is private to one connection and can not be shared.
/// SQLite lets one writer in at a time, which is fine for a single machine or a modest worker pool and is not meant
/// for a large fleet (use the Redis backend or your own SQL one for that).
/// </summary>
public sealed class SqliteFingerprintBackend : IFingerprintBackend, IMigratableFingerprints
{
    private readonly SqliteDatabase _db;
    private readonly SqliteKeyedMigration _migration;

    public SqliteFingerprintBackend(SqliteStorageOptions options)
    {
        ArgumentNullException.ThrowIfNull(options);
        _db = new SqliteDatabase(options.ConnectionString);
        _migration = new SqliteKeyedMigration(_db);
    }

    public SqliteFingerprintBackend(string connectionString)
        : this(new SqliteStorageOptions { ConnectionString = connectionString })
    {
    }

    /// <summary>The CREATE TABLE statements, in case you would rather run them with your own migrations.</summary>
    public static string SchemaSql => SqliteDatabase.Schema;

    public ValueTask<ClaimResult> ClaimAsync(ClaimRequest request, DateTimeOffset now, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(request);
        ct.ThrowIfCancellationRequested();
        request.CheckVersions();
        var until = now + request.Lease;
        var freshToken = LeaseTokens.New();

        var result = _db.InTransaction(connection =>
        {
            SqliteKeyedMigration.ThrowIfBusy(connection, request.Scope);
            EnsureScope(connection, request);
            var row = ReadRow(connection, request.Scope, request.ExactHash.Span);
            if (row is null)
            {
                Write(connection, "INSERT", request.Scope, request.ExactHash.Span, request.Id.Value, false, request.Holder, until, request.HashVersion, request.KeyVersion, request.Id.Value, freshToken);
                return new ClaimResult(ClaimStatus.Claimed, request.Id, until, freshToken);
            }

            var current = row.Value;
            if (current.HashVersion != request.HashVersion || current.KeyVersion != request.KeyVersion)
            {
                throw new MixedHashVersionException(request.Scope, current.HashVersion, current.KeyVersion, request.HashVersion, request.KeyVersion);
            }

            if (current.Committed)
            {
                return new ClaimResult(ClaimStatus.AlreadyCommitted, new ChunkId(current.Chunk));
            }

            if (current.Holder == request.Holder && current.Chunk == request.Id.Value)
            {
                var token = string.IsNullOrEmpty(current.LeaseToken) ? freshToken : current.LeaseToken;
                Write(connection, "UPDATE", request.Scope, request.ExactHash.Span, request.Id.Value, false, request.Holder, until, request.HashVersion, request.KeyVersion, request.Id.Value, token);
                return new ClaimResult(ClaimStatus.Renewed, request.Id, until, token);
            }

            if (current.LeaseUntil <= now.UtcTicks)
            {
                Write(connection, "UPDATE", request.Scope, request.ExactHash.Span, request.Id.Value, false, request.Holder, until, request.HashVersion, request.KeyVersion, request.Id.Value, freshToken);
                return new ClaimResult(ClaimStatus.TakenOver, request.Id, until, freshToken);
            }

            return new ClaimResult(ClaimStatus.InFlight, new ChunkId(current.Chunk), new DateTimeOffset(current.LeaseUntil, TimeSpan.Zero));
        });

        return ValueTask.FromResult(result);
    }

    public ValueTask<CommitStatus> CommitAsync(CommitRequest request, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(request);
        ct.ThrowIfCancellationRequested();
        var owner = (request.AliasOf ?? request.Id).Value;

        var result = _db.InTransaction(connection =>
        {
            SqliteKeyedMigration.ThrowIfBusy(connection, request.Scope);
            var row = ReadRow(connection, request.Scope, request.ExactHash.Span);
            if (row is null)
            {
                return CommitStatus.NotHeld;
            }

            var current = row.Value;
            if (current.Committed)
            {
                return current.Chunk == owner ? CommitStatus.AlreadyCommitted : CommitStatus.NotHeld;
            }

            if (current.Holder == request.Holder && current.Chunk == request.Id.Value && LeaseTokens.Matches(current.LeaseToken, request.LeaseToken))
            {
                Write(connection, "UPDATE", request.Scope, request.ExactHash.Span, owner, true, string.Empty, default, current.HashVersion, current.KeyVersion, current.TextId, string.Empty);
                return CommitStatus.Committed;
            }

            return CommitStatus.NotHeld;
        });

        return ValueTask.FromResult(result);
    }

    public ValueTask<CommitResult> CommitExclusiveAsync(
        CommitRequest request,
        Func<CancellationToken, ValueTask<NearDuplicateMatch?>> decide,
        BandWrite? simHash,
        BandWrite? minHash,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(request);
        ArgumentNullException.ThrowIfNull(decide);
        ct.ThrowIfCancellationRequested();
        var owner = (request.AliasOf ?? request.Id).Value;

        // BEGIN IMMEDIATE keeps every other writer out until this returns, including the read inside decide.
        // That read opens its own connection. In WAL mode a reader can see the last commit while this write lock is held.
        var result = _db.InTransaction(connection =>
        {
            SqliteKeyedMigration.ThrowIfBusy(connection, request.Scope);
            var row = ReadRow(connection, request.Scope, request.ExactHash.Span);
            if (row is null)
            {
                return new CommitResult(CommitStatus.NotHeld);
            }

            var current = row.Value;
            if (current.Committed)
            {
                if (current.Chunk != owner)
                {
                    return new CommitResult(CommitStatus.NotHeld);
                }

                WriteBands(connection, request.Scope, simHash, minHash);
                return new CommitResult(CommitStatus.AlreadyCommitted);
            }

            if (current.Holder != request.Holder || current.Chunk != request.Id.Value || !LeaseTokens.Matches(current.LeaseToken, request.LeaseToken))
            {
                return new CommitResult(CommitStatus.NotHeld);
            }

            var winner = decide(CancellationToken.None).AsTask().GetAwaiter().GetResult();
            if (winner is not null && winner.Existing != request.Id)
            {
                if (!DeletePending(connection, request))
                {
                    return new CommitResult(CommitStatus.NotHeld);
                }

                return new CommitResult(CommitStatus.NearDuplicate, winner.Existing, winner.Stage);
            }

            Write(connection, "UPDATE", request.Scope, request.ExactHash.Span, owner, true, string.Empty, default, current.HashVersion, current.KeyVersion, current.TextId, string.Empty);
            WriteBands(connection, request.Scope, simHash, minHash);
            return new CommitResult(CommitStatus.Committed);
        });

        return ValueTask.FromResult(result);
    }

    public ValueTask<bool> TryRenewLeaseAsync(RenewLeaseRequest request, DateTimeOffset now, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(request);
        ct.ThrowIfCancellationRequested();
        if (string.IsNullOrEmpty(request.LeaseToken) || request.Lease <= TimeSpan.Zero)
        {
            return ValueTask.FromResult(false);
        }

        var until = now + request.Lease;
        var updated = _db.InTransaction(connection =>
        {
            SqliteKeyedMigration.ThrowIfBusy(connection, request.Scope);
            using var command = connection.CreateCommand();
            command.CommandText = """
                UPDATE rechunk_exact
                SET lease_until = $lease
                WHERE scope = $scope AND hash = $hash AND committed = 0 AND holder = $holder AND chunk = $chunk AND lease_token = $token
                """;
            command.Parameters.AddWithValue("$lease", until.UtcTicks);
            command.Parameters.AddWithValue("$scope", request.Scope);
            command.Parameters.AddWithValue("$hash", request.ExactHash.ToArray());
            command.Parameters.AddWithValue("$holder", request.Holder);
            command.Parameters.AddWithValue("$chunk", request.Id.Value);
            command.Parameters.AddWithValue("$token", request.LeaseToken);
            return command.ExecuteNonQuery() > 0;
        });
        return ValueTask.FromResult(updated);
    }

    public ValueTask<bool> ReleaseAsync(ReleaseRequest request, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(request);
        ct.ThrowIfCancellationRequested();

        // one statement is atomic on its own
        using var connection = _db.Open();
        SqliteKeyedMigration.ThrowIfBusy(connection, request.Scope);
        using var command = connection.CreateCommand();
        command.CommandText =
            "DELETE FROM rechunk_exact WHERE scope = $scope AND hash = $hash AND committed = 0 AND holder = $holder AND chunk = $chunk AND ($token = '' OR lease_token = $token)";
        command.Parameters.AddWithValue("$scope", request.Scope);
        command.Parameters.AddWithValue("$hash", request.ExactHash.ToArray());
        command.Parameters.AddWithValue("$holder", request.Holder);
        command.Parameters.AddWithValue("$chunk", request.Id.Value);
        command.Parameters.AddWithValue("$token", request.LeaseToken ?? string.Empty);
        return ValueTask.FromResult(command.ExecuteNonQuery() > 0);
    }

    public ValueTask<ChunkId?> FindCommittedAsync(string scope, ReadOnlyMemory<byte> exactHash, CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        using var connection = _db.Open();
        using var command = connection.CreateCommand();
        command.CommandText = "SELECT chunk FROM rechunk_exact WHERE scope = $scope AND hash = $hash AND committed = 1";
        command.Parameters.AddWithValue("$scope", scope);
        command.Parameters.AddWithValue("$hash", exactHash.ToArray());
        ChunkId? found = command.ExecuteScalar() is string chunk ? new ChunkId(chunk) : null;
        return ValueTask.FromResult(found);
    }

    public ValueTask<bool> RemoveAsync(string scope, ReadOnlyMemory<byte> exactHash, CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        using var connection = _db.Open();
        SqliteKeyedMigration.ThrowIfBusy(connection, scope);
        using var command = connection.CreateCommand();
        command.CommandText = "DELETE FROM rechunk_exact WHERE scope = $scope AND hash = $hash";
        command.Parameters.AddWithValue("$scope", scope);
        command.Parameters.AddWithValue("$hash", exactHash.ToArray());
        return ValueTask.FromResult(command.ExecuteNonQuery() > 0);
    }

    public ValueTask<bool> RemoveOwnedAsync(string scope, ReadOnlyMemory<byte> exactHash, ChunkId owner, CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        using var connection = _db.Open();
        SqliteKeyedMigration.ThrowIfBusy(connection, scope);
        using var command = connection.CreateCommand();
        command.CommandText = "DELETE FROM rechunk_exact WHERE scope = $scope AND hash = $hash AND committed = 1 AND chunk = $chunk";
        command.Parameters.AddWithValue("$scope", scope);
        command.Parameters.AddWithValue("$hash", exactHash.ToArray());
        command.Parameters.AddWithValue("$chunk", owner.Value);
        return ValueTask.FromResult(command.ExecuteNonQuery() > 0);
    }

    public ValueTask<IReadOnlyList<byte[]>> ListOwnedHashesAsync(string scope, ChunkId owner, CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        using var connection = _db.Open();
        using var command = connection.CreateCommand();
        command.CommandText = "SELECT hash FROM rechunk_exact WHERE scope = $scope AND chunk = $chunk AND committed = 1";
        command.Parameters.AddWithValue("$scope", scope);
        command.Parameters.AddWithValue("$chunk", owner.Value);
        var hashes = new List<byte[]>();
        using var reader = command.ExecuteReader();
        while (reader.Read())
        {
            hashes.Add((byte[])reader[0]);
        }

        return ValueTask.FromResult<IReadOnlyList<byte[]>>(hashes);
    }

    public ValueTask<byte[]?> FindHashByTextIdAsync(string scope, ChunkId textId, CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        using var connection = _db.Open();
        using var command = connection.CreateCommand();
        command.CommandText = "SELECT hash FROM rechunk_exact WHERE scope = $scope AND text_id = $text AND text_id <> ''";
        command.Parameters.AddWithValue("$scope", scope);
        command.Parameters.AddWithValue("$text", textId.Value);
        return ValueTask.FromResult(command.ExecuteScalar() as byte[]);
    }

    public ValueTask<IReadOnlyList<ExpiredClaim>> ListExpiredClaimsAsync(
        string? scope, DateTimeOffset now, int take, CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        if (take < 1)
        {
            throw new ArgumentOutOfRangeException(nameof(take), "Take has to be at least 1.");
        }

        if (scope is not null && string.IsNullOrWhiteSpace(scope))
        {
            throw new ArgumentException("Scope cannot be empty.", nameof(scope));
        }

        using var connection = _db.Open();
        if (scope is not null)
        {
            SqliteKeyedMigration.ThrowIfBusy(connection, scope);
        }

        using var command = connection.CreateCommand();
        command.CommandText = scope is null
            ? """
              SELECT scope, hash, chunk, holder, lease_until, lease_token
              FROM rechunk_exact
              WHERE committed = 0 AND lease_until <= $now
              ORDER BY scope, chunk
              LIMIT $take
              """
            : """
              SELECT scope, hash, chunk, holder, lease_until, lease_token
              FROM rechunk_exact
              WHERE committed = 0 AND lease_until <= $now AND scope = $scope
              ORDER BY scope, chunk
              LIMIT $take
              """;
        command.Parameters.AddWithValue("$now", now.UtcTicks);
        command.Parameters.AddWithValue("$take", take);
        if (scope is not null)
        {
            command.Parameters.AddWithValue("$scope", scope);
        }

        var found = new List<ExpiredClaim>();
        using var reader = command.ExecuteReader();
        while (reader.Read())
        {
            var ticks = reader.GetInt64(4);
            found.Add(new ExpiredClaim(
                reader.GetString(0),
                new ChunkId(reader.GetString(2)),
                (byte[])reader.GetValue(1),
                reader.GetString(3),
                reader.IsDBNull(5) ? string.Empty : reader.GetString(5),
                ticks == 0 ? default : new DateTimeOffset(ticks, TimeSpan.Zero)));
        }

        return ValueTask.FromResult<IReadOnlyList<ExpiredClaim>>(found);
    }

    public ValueTask<bool> RemoveExpiredClaimAsync(ExpiredClaim claim, DateTimeOffset now, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(claim);
        ct.ThrowIfCancellationRequested();
        using var connection = _db.Open();
        SqliteKeyedMigration.ThrowIfBusy(connection, claim.Scope);
        using var command = connection.CreateCommand();
        command.CommandText = """
            DELETE FROM rechunk_exact
            WHERE scope = $scope AND hash = $hash AND committed = 0 AND holder = $holder AND chunk = $chunk
              AND lease_token = $token AND lease_until <= $now
            """;
        command.Parameters.AddWithValue("$scope", claim.Scope);
        command.Parameters.AddWithValue("$hash", claim.ExactHash);
        command.Parameters.AddWithValue("$holder", claim.Holder);
        command.Parameters.AddWithValue("$chunk", claim.Id.Value);
        command.Parameters.AddWithValue("$token", claim.LeaseToken ?? string.Empty);
        command.Parameters.AddWithValue("$now", now.UtcTicks);
        return ValueTask.FromResult(command.ExecuteNonQuery() > 0);
    }

    public ValueTask PutAsync(
        string scope, BandKind kind, string id, byte[] payload, IReadOnlyList<BandKey> keys, CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        _db.InTransaction(connection =>
        {
            SqliteKeyedMigration.ThrowIfBusy(connection, scope);
            PutBands(connection, scope, kind, id, payload, keys);
            return true;
        });

        return ValueTask.CompletedTask;
    }

    public ValueTask<bool> DeleteAsync(
        string scope, BandKind kind, string id, IReadOnlyList<BandKey> keys, CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        var removed = _db.InTransaction(connection =>
        {
            SqliteKeyedMigration.ThrowIfBusy(connection, scope);
            using var key = connection.CreateCommand();
            key.CommandText = "DELETE FROM rechunk_band_key WHERE scope = $scope AND kind = $kind AND band = $band AND key = $key AND id = $id";
            var band = key.Parameters.Add("$band", SqliteType.Integer);
            var value = key.Parameters.Add("$key", SqliteType.Integer);
            key.Parameters.AddWithValue("$scope", scope);
            key.Parameters.AddWithValue("$kind", (int)kind);
            key.Parameters.AddWithValue("$id", id);
            foreach (var k in keys)
            {
                band.Value = k.Band;
                value.Value = unchecked((long)k.Key);
                key.ExecuteNonQuery();
            }

            using var entry = connection.CreateCommand();
            entry.CommandText = "DELETE FROM rechunk_band_entry WHERE scope = $scope AND kind = $kind AND id = $id";
            entry.Parameters.AddWithValue("$scope", scope);
            entry.Parameters.AddWithValue("$kind", (int)kind);
            entry.Parameters.AddWithValue("$id", id);
            return entry.ExecuteNonQuery() > 0;
        });

        return ValueTask.FromResult(removed);
    }

    public ValueTask<byte[]?> GetAsync(string scope, BandKind kind, string id, CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        using var connection = _db.Open();
        using var command = connection.CreateCommand();
        command.CommandText = "SELECT payload FROM rechunk_band_entry WHERE scope = $scope AND kind = $kind AND id = $id";
        command.Parameters.AddWithValue("$scope", scope);
        command.Parameters.AddWithValue("$kind", (int)kind);
        command.Parameters.AddWithValue("$id", id);
        return ValueTask.FromResult(command.ExecuteScalar() as byte[]);
    }

    public ValueTask<IReadOnlyList<BandEntry>> QueryAsync(
        string scope, BandKind kind, IReadOnlyList<BandKey> keys, CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        var found = new Dictionary<string, byte[]>(StringComparer.Ordinal);

        using var connection = _db.Open();
        using var command = connection.CreateCommand();
        command.CommandText = """
            SELECT e.id, e.payload
            FROM rechunk_band_key k
            JOIN rechunk_band_entry e ON e.scope = k.scope AND e.kind = k.kind AND e.id = k.id
            WHERE k.scope = $scope AND k.kind = $kind AND k.band = $band AND k.key = $key
            """;
        var band = command.Parameters.Add("$band", SqliteType.Integer);
        var value = command.Parameters.Add("$key", SqliteType.Integer);
        command.Parameters.AddWithValue("$scope", scope);
        command.Parameters.AddWithValue("$kind", (int)kind);

        foreach (var k in keys)
        {
            band.Value = k.Band;
            value.Value = unchecked((long)k.Key);
            using var reader = command.ExecuteReader();
            while (reader.Read())
            {
                var id = reader.GetString(0);
                if (!found.ContainsKey(id))
                {
                    found[id] = (byte[])reader["payload"];
                }
            }
        }

        IReadOnlyList<BandEntry> entries = found.Select(p => new BandEntry(p.Key, p.Value)).ToList();
        return ValueTask.FromResult(entries);
    }

    public ValueTask<MigrationPreview> PreviewAsync(string userScope, ScopeKey key, RechunkOptions options, CancellationToken ct = default) =>
        _migration.PreviewAsync(userScope, key, options, ct);

    public ValueTask BeginAsync(string userScope, CancellationToken ct = default) => _migration.BeginAsync(userScope, ct);

    public ValueTask<FingerprintMove> MoveNextAsync(string userScope, ScopeKey key, RechunkOptions options, CancellationToken ct = default) =>
        _migration.MoveNextAsync(userScope, key, options, ct);

    public ValueTask<IReadOnlyDictionary<string, string>> ReadMapAsync(string userScope, CancellationToken ct = default) =>
        _migration.ReadMapAsync(userScope, ct);

    public ValueTask CompleteAsync(string userScope, int keyVersion, CancellationToken ct = default) =>
        _migration.CompleteAsync(userScope, keyVersion, ct);

    private readonly record struct Row(string Chunk, bool Committed, string Holder, long LeaseUntil, int HashVersion, int KeyVersion, string TextId, string LeaseToken);

    private static void EnsureScope(SqliteConnection connection, ClaimRequest request)
    {
        using var read = connection.CreateCommand();
        read.CommandText = "SELECT hash_version, key_version FROM rechunk_scope_hash WHERE scope = $scope";
        read.Parameters.AddWithValue("$scope", request.Scope);
        using (var reader = read.ExecuteReader())
        {
            if (reader.Read())
            {
                var hashVersion = reader.GetInt32(0);
                var keyVersion = reader.GetInt32(1);
                if (hashVersion != request.HashVersion || keyVersion != request.KeyVersion)
                {
                    throw new MixedHashVersionException(request.Scope, hashVersion, keyVersion, request.HashVersion, request.KeyVersion);
                }

                return;
            }
        }

        using var any = connection.CreateCommand();
        any.CommandText = "SELECT hash_version, key_version FROM rechunk_exact WHERE scope = $scope LIMIT 1";
        any.Parameters.AddWithValue("$scope", request.Scope);
        using (var reader = any.ExecuteReader())
        {
            if (reader.Read())
            {
                var hashVersion = reader.GetInt32(0);
                var keyVersion = reader.GetInt32(1);
                if (hashVersion != request.HashVersion || keyVersion != request.KeyVersion)
                {
                    throw new MixedHashVersionException(request.Scope, hashVersion, keyVersion, request.HashVersion, request.KeyVersion);
                }

                InsertScope(connection, request.Scope, hashVersion, keyVersion);
                return;
            }
        }

        InsertScope(connection, request.Scope, request.HashVersion, request.KeyVersion);
    }

    private static void InsertScope(SqliteConnection connection, string scope, int hashVersion, int keyVersion)
    {
        using var command = connection.CreateCommand();
        command.CommandText = "INSERT INTO rechunk_scope_hash (scope, hash_version, key_version) VALUES ($scope, $hash, $key)";
        command.Parameters.AddWithValue("$scope", scope);
        command.Parameters.AddWithValue("$hash", hashVersion);
        command.Parameters.AddWithValue("$key", keyVersion);
        command.ExecuteNonQuery();
    }

    private static bool DeletePending(SqliteConnection connection, CommitRequest request)
    {
        using var command = connection.CreateCommand();
        command.CommandText =
            "DELETE FROM rechunk_exact WHERE scope = $scope AND hash = $hash AND committed = 0 AND holder = $holder AND chunk = $chunk AND ($token = '' OR lease_token = $token)";
        command.Parameters.AddWithValue("$scope", request.Scope);
        command.Parameters.AddWithValue("$hash", request.ExactHash.ToArray());
        command.Parameters.AddWithValue("$holder", request.Holder);
        command.Parameters.AddWithValue("$chunk", request.Id.Value);
        command.Parameters.AddWithValue("$token", request.LeaseToken ?? string.Empty);
        return command.ExecuteNonQuery() > 0;
    }

    private static void WriteBands(SqliteConnection connection, string scope, BandWrite? simHash, BandWrite? minHash)
    {
        if (simHash is { } sim)
        {
            PutBands(connection, scope, BandKind.SimHash, sim.Id, sim.Payload, sim.Keys);
        }

        if (minHash is { } min)
        {
            PutBands(connection, scope, BandKind.MinHash, min.Id, min.Payload, min.Keys);
        }
    }

    private static void PutBands(SqliteConnection connection, string scope, BandKind kind, string id, byte[] payload, IReadOnlyList<BandKey> keys)
    {
        using (var entry = connection.CreateCommand())
        {
            entry.CommandText = "INSERT OR REPLACE INTO rechunk_band_entry (scope, kind, id, payload) VALUES ($scope, $kind, $id, $payload)";
            entry.Parameters.AddWithValue("$scope", scope);
            entry.Parameters.AddWithValue("$kind", (int)kind);
            entry.Parameters.AddWithValue("$id", id);
            entry.Parameters.AddWithValue("$payload", payload);
            entry.ExecuteNonQuery();
        }

        using var key = connection.CreateCommand();
        key.CommandText = "INSERT OR IGNORE INTO rechunk_band_key (scope, kind, band, key, id) VALUES ($scope, $kind, $band, $key, $id)";
        var band = key.Parameters.Add("$band", SqliteType.Integer);
        var value = key.Parameters.Add("$key", SqliteType.Integer);
        key.Parameters.AddWithValue("$scope", scope);
        key.Parameters.AddWithValue("$kind", (int)kind);
        key.Parameters.AddWithValue("$id", id);
        foreach (var k in keys)
        {
            band.Value = k.Band;
            value.Value = unchecked((long)k.Key);
            key.ExecuteNonQuery();
        }
    }

    private static Row? ReadRow(SqliteConnection connection, string scope, ReadOnlySpan<byte> hash)
    {
        using var command = connection.CreateCommand();
        command.CommandText = """
            SELECT chunk, committed, holder, lease_until, hash_version, key_version, text_id, lease_token
            FROM rechunk_exact WHERE scope = $scope AND hash = $hash
            """;
        command.Parameters.AddWithValue("$scope", scope);
        command.Parameters.AddWithValue("$hash", hash.ToArray());
        using var reader = command.ExecuteReader();
        return reader.Read()
            ? new Row(
                reader.GetString(0),
                reader.GetInt64(1) != 0,
                reader.GetString(2),
                reader.GetInt64(3),
                reader.GetInt32(4),
                reader.GetInt32(5),
                reader.IsDBNull(6) ? string.Empty : reader.GetString(6),
                reader.IsDBNull(7) ? string.Empty : reader.GetString(7))
            : null;
    }

    private static void Write(
        SqliteConnection connection, string verb, string scope, ReadOnlySpan<byte> hash, string chunk, bool committed, string holder, DateTimeOffset until,
        int hashVersion, int keyVersion, string textId, string leaseToken)
    {
        using var command = connection.CreateCommand();
        command.CommandText = verb == "INSERT"
            ? """
              INSERT INTO rechunk_exact (scope, hash, chunk, committed, holder, lease_until, hash_version, key_version, text_id, lease_token)
              VALUES ($scope, $hash, $chunk, $committed, $holder, $lease, $hashVersion, $keyVersion, $text, $token)
              """
            : """
              UPDATE rechunk_exact
              SET chunk = $chunk, committed = $committed, holder = $holder, lease_until = $lease, text_id = $text, lease_token = $token
              WHERE scope = $scope AND hash = $hash
              """;
        command.Parameters.AddWithValue("$scope", scope);
        command.Parameters.AddWithValue("$hash", hash.ToArray());
        command.Parameters.AddWithValue("$chunk", chunk);
        command.Parameters.AddWithValue("$committed", committed ? 1 : 0);
        command.Parameters.AddWithValue("$holder", holder);
        command.Parameters.AddWithValue("$lease", until == default ? 0L : until.UtcTicks);
        command.Parameters.AddWithValue("$hashVersion", hashVersion);
        command.Parameters.AddWithValue("$keyVersion", keyVersion);
        command.Parameters.AddWithValue("$text", textId);
        command.Parameters.AddWithValue("$token", leaseToken);
        command.ExecuteNonQuery();
    }
}
