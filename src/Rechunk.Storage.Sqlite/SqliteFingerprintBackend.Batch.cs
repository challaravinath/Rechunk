using System.Text;
using Microsoft.Data.Sqlite;

namespace Rechunk.Storage.Sqlite;

public sealed partial class SqliteFingerprintBackend
{
    // Tests throw from here once some rows are applied and before the transaction commits.
    internal Action<int>? StopBatchAfter { get; set; }

    // Older SQLite stops at 999 variables. This build allows more, and a statement that
    // large is slow to parse, so a chunk stays at or under both limits.
    private const int OlderVariableLimit = 999;

    private const int VariablesPerKey = 4;

    private int _keysPerChunk;

    internal int BandQueryKeysPerChunk
    {
        get
        {
            if (_keysPerChunk == 0)
            {
                using var connection = _db.Open();
                _keysPerChunk = KeysPerChunk(ReadVariableLimit(connection));
            }

            return _keysPerChunk;
        }
    }

    public ValueTask<IReadOnlyList<ClaimResult>> ClaimBatchAsync(
        IReadOnlyList<ClaimRequest> requests, DateTimeOffset now, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(requests);
        var results = RunBatch(requests.Count, (rows, index) => rows.Claim(requests[index], now), ct);
        return ValueTask.FromResult(results);
    }

    public ValueTask<IReadOnlyList<CommitStatus>> CommitBatchAsync(
        IReadOnlyList<CommitRequest> requests, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(requests);
        var results = RunBatch(requests.Count, (rows, index) => rows.Commit(requests[index]), ct);
        return ValueTask.FromResult(results);
    }

    public ValueTask<IReadOnlyList<IReadOnlyList<BandEntry>>> QueryBatchAsync(
        string scope, BandKind kind, IReadOnlyList<IReadOnlyList<BandKey>> keySets, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(scope);
        ArgumentNullException.ThrowIfNull(keySets);
        ct.ThrowIfCancellationRequested();

        var pages = new List<BandEntry>[keySets.Count];
        var flat = new List<(int Set, int Ord, int Band, long Key)>();
        for (var set = 0; set < keySets.Count; set++)
        {
            pages[set] = new List<BandEntry>();
            var keys = keySets[set] ?? throw new ArgumentNullException(nameof(keySets));
            for (var ord = 0; ord < keys.Count; ord++)
            {
                flat.Add((set, ord, keys[ord].Band, unchecked((long)keys[ord].Key)));
            }
        }

        if (flat.Count == 0)
        {
            return ValueTask.FromResult<IReadOnlyList<IReadOnlyList<BandEntry>>>(pages);
        }

        using var connection = _db.Open();
        // QueryAsync walks each key in order and keeps the first payload it sees for an id.
        // The rows come back in that same key order, then by id, and each page drops ids it already kept.
        SqliteDatabase.Execute(connection, "DROP TABLE IF EXISTS rechunk_qbatch;");
        SqliteDatabase.Execute(connection, """
            CREATE TEMP TABLE rechunk_qbatch (
                set_index INTEGER NOT NULL,
                key_ord   INTEGER NOT NULL,
                band      INTEGER NOT NULL,
                key       INTEGER NOT NULL
            );
            """);
        try
        {
            var chunk = BandQueryKeysPerChunk;
            for (var offset = 0; offset < flat.Count; offset += chunk)
            {
                ct.ThrowIfCancellationRequested();
                InsertKeys(connection, flat, offset, Math.Min(chunk, flat.Count - offset));
            }

            using var command = connection.CreateCommand();
            command.CommandText = """
                SELECT b.set_index, e.id, e.payload
                FROM rechunk_qbatch b
                INNER JOIN rechunk_band_key k
                    ON k.scope = $scope AND k.kind = $kind AND k.band = b.band AND k.key = b.key
                INNER JOIN rechunk_band_entry e
                    ON e.scope = k.scope AND e.kind = k.kind AND e.id = k.id
                ORDER BY b.set_index, b.key_ord, e.id
                """;
            command.Parameters.AddWithValue("$scope", scope);
            command.Parameters.AddWithValue("$kind", (int)kind);
            var seen = new HashSet<string>[keySets.Count];
            for (var set = 0; set < seen.Length; set++)
            {
                seen[set] = new HashSet<string>(StringComparer.Ordinal);
            }

            using var reader = command.ExecuteReader();
            while (reader.Read())
            {
                var set = reader.GetInt32(0);
                var id = reader.GetString(1);
                if (!seen[set].Add(id))
                {
                    continue;
                }

                pages[set].Add(new BandEntry(id, (byte[])reader.GetValue(2)));
            }
        }
        finally
        {
            SqliteDatabase.Execute(connection, "DROP TABLE IF EXISTS rechunk_qbatch;");
        }

        return ValueTask.FromResult<IReadOnlyList<IReadOnlyList<BandEntry>>>(pages);
    }

    // One write transaction for the whole list. The read, insert and update statements are prepared
    // once and reused, so the file is locked once instead of once per row. The clock value is the
    // one the caller passed, so every lease in the list is measured from that same instant.
    //
    // Each row has its own savepoint. If a row throws, that savepoint is rolled back and none of
    // its writes remain. The rows that already finished stay in the transaction and are committed.
    // Rows after the failure are not started. The caller then gets BatchFailedException with those
    // finished results. That is the same shape as calling the single method in a loop: a claim that
    // landed can be cleared by the expired claim sweep, a commit that landed had a claim, and running
    // the list again ends on the same rows. A scope that is mid migration is refused by the same
    // check as a single write, and that refusal does not drop the rows before it.
    // If the transaction is already broken and cannot be committed, it is rolled back and the
    // finished list is empty, because nothing from it reached the file.
    private IReadOnlyList<T> RunBatch<T>(int count, Func<ExactRows, int, T> apply, CancellationToken ct)
    {
        if (count == 0)
        {
            return Array.Empty<T>();
        }

        ct.ThrowIfCancellationRequested();
        using var connection = _db.Open();
        SqliteDatabase.Execute(connection, "BEGIN IMMEDIATE;");
        var open = true;
        try
        {
            using var rows = new ExactRows(connection);
            var stop = ApplyRows(rows, count, apply, ct);
            if (stop.Broken)
            {
                TryRollback(connection);
                open = false;
                stop.Throw(empty: true);
                return Array.Empty<T>();
            }

            try
            {
                SqliteDatabase.Execute(connection, "COMMIT;");
                open = false;
            }
            catch (Exception ex)
            {
                TryRollback(connection);
                open = false;
                if (stop.Error is OperationCanceledException canceled)
                {
                    throw canceled;
                }

                throw new BatchFailedException<T>(Array.Empty<T>(), stop.Error ?? ex);
            }

            stop.Throw(empty: false);
            return stop.Completed;
        }
        catch (Exception ex) when (open && ex is not BatchFailedException<T>)
        {
            TryRollback(connection);
            throw;
        }
    }

    private BatchStop<T> ApplyRows<T>(ExactRows rows, int count, Func<ExactRows, int, T> apply, CancellationToken ct)
    {
        var completed = new List<T>(count);
        for (var i = 0; i < count; i++)
        {
            if (ct.IsCancellationRequested)
            {
                return BatchStop<T>.Stop(completed, new OperationCanceledException(ct));
            }

            try
            {
                StopBatchAfter?.Invoke(completed.Count);
            }
            catch (Exception ex)
            {
                return BatchStop<T>.Stop(completed, ex);
            }

            var marked = false;
            try
            {
                rows.Savepoint();
                marked = true;
                var result = apply(rows, i);
                rows.ReleaseSavepoint();
                completed.Add(result);
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                if (marked && !rows.TryUndoRow())
                {
                    return BatchStop<T>.BrokenTransaction(completed, ex);
                }

                return BatchStop<T>.Stop(completed, ex);
            }
        }

        return BatchStop<T>.Done(completed);
    }

    private static void TryRollback(SqliteConnection connection)
    {
        try
        {
            SqliteDatabase.Execute(connection, "ROLLBACK;");
        }
        catch (SqliteException)
        {
            // the original error is the one worth seeing
        }
    }

    private static void InsertKeys(
        SqliteConnection connection, List<(int Set, int Ord, int Band, long Key)> rows, int offset, int count)
    {
        using var command = connection.CreateCommand();
        var sql = new StringBuilder(count * 32);
        sql.Append("INSERT INTO rechunk_qbatch (set_index, key_ord, band, key) VALUES ");
        for (var i = 0; i < count; i++)
        {
            if (i > 0)
            {
                sql.Append(',');
            }

            sql.Append("($s").Append(i).Append(",$o").Append(i).Append(",$b").Append(i).Append(",$k").Append(i).Append(')');
            var row = rows[offset + i];
            command.Parameters.AddWithValue("$s" + i, row.Set);
            command.Parameters.AddWithValue("$o" + i, row.Ord);
            command.Parameters.AddWithValue("$b" + i, row.Band);
            command.Parameters.AddWithValue("$k" + i, row.Key);
        }

        command.CommandText = sql.ToString();
        command.ExecuteNonQuery();
    }

    private static int KeysPerChunk(int variableLimit)
    {
        var budget = Math.Min(variableLimit, OlderVariableLimit);
        return Math.Max(1, budget / VariablesPerKey);
    }

    private static int ReadVariableLimit(SqliteConnection connection)
    {
        using var command = connection.CreateCommand();
        command.CommandText = "PRAGMA compile_options;";
        using var reader = command.ExecuteReader();
        while (reader.Read())
        {
            var line = reader.GetString(0);
            const string prefix = "MAX_VARIABLE_NUMBER=";
            if (line.StartsWith(prefix, StringComparison.Ordinal)
                && int.TryParse(line.AsSpan(prefix.Length), out var limit)
                && limit > 0)
            {
                return limit;
            }
        }

        return OlderVariableLimit;
    }

    private readonly struct BatchStop<T>
    {
        private BatchStop(IReadOnlyList<T> completed, Exception? error, bool broken)
        {
            Completed = completed;
            Error = error;
            Broken = broken;
        }

        public IReadOnlyList<T> Completed { get; }

        public Exception? Error { get; }

        public bool Broken { get; }

        public static BatchStop<T> Done(List<T> completed) => new(completed, null, false);

        public static BatchStop<T> Stop(List<T> completed, Exception error) => new(completed, error, false);

        public static BatchStop<T> BrokenTransaction(List<T> completed, Exception error) => new(completed, error, true);

        public void Throw(bool empty)
        {
            if (Error is null)
            {
                return;
            }

            if (Error is OperationCanceledException canceled)
            {
                throw canceled;
            }

            var finished = empty ? Array.Empty<T>() : Completed.ToArray();
            throw new BatchFailedException<T>(finished, Error);
        }
    }

    /// <summary>The exact-row statements, prepared once per transaction and reused for every row in it.</summary>
    private sealed class ExactRows : IDisposable
    {
        private readonly SqliteCommand _read;
        private readonly SqliteParameter _readScope;
        private readonly SqliteParameter _readHash;
        private readonly SqliteCommand _insert;
        private readonly SqliteParameter _insertScope;
        private readonly SqliteParameter _insertHash;
        private readonly SqliteParameter _insertChunk;
        private readonly SqliteParameter _insertCommitted;
        private readonly SqliteParameter _insertHolder;
        private readonly SqliteParameter _insertLease;
        private readonly SqliteParameter _insertHashVersion;
        private readonly SqliteParameter _insertKeyVersion;
        private readonly SqliteParameter _insertText;
        private readonly SqliteParameter _insertToken;
        private readonly SqliteCommand _update;
        private readonly SqliteParameter _updateScope;
        private readonly SqliteParameter _updateHash;
        private readonly SqliteParameter _updateChunk;
        private readonly SqliteParameter _updateCommitted;
        private readonly SqliteParameter _updateHolder;
        private readonly SqliteParameter _updateLease;
        private readonly SqliteParameter _updateText;
        private readonly SqliteParameter _updateToken;
        private readonly SqliteCommand _scopeRead;
        private readonly SqliteParameter _scopeReadScope;
        private readonly SqliteCommand _anyRead;
        private readonly SqliteParameter _anyReadScope;
        private readonly SqliteCommand _scopeInsert;
        private readonly SqliteParameter _scopeInsertScope;
        private readonly SqliteParameter _scopeInsertHash;
        private readonly SqliteParameter _scopeInsertKey;
        private readonly SqliteCommand _busy;
        private readonly SqliteParameter _busyScope;
        private readonly SqliteCommand _savepoint;
        private readonly SqliteCommand _release;
        private readonly SqliteCommand _undo;
        private readonly SqliteCommand _undoRelease;

        internal ExactRows(SqliteConnection connection)
        {
            _read = connection.CreateCommand();
            _read.CommandText = """
                SELECT chunk, committed, holder, lease_until, hash_version, key_version, text_id, lease_token
                FROM rechunk_exact WHERE scope = $scope AND hash = $hash
                """;
            _readScope = _read.Parameters.Add("$scope", SqliteType.Text);
            _readHash = _read.Parameters.Add("$hash", SqliteType.Blob);

            _insert = connection.CreateCommand();
            _insert.CommandText = """
                INSERT INTO rechunk_exact (scope, hash, chunk, committed, holder, lease_until, hash_version, key_version, text_id, lease_token)
                VALUES ($scope, $hash, $chunk, $committed, $holder, $lease, $hashVersion, $keyVersion, $text, $token)
                """;
            _insertScope = _insert.Parameters.Add("$scope", SqliteType.Text);
            _insertHash = _insert.Parameters.Add("$hash", SqliteType.Blob);
            _insertChunk = _insert.Parameters.Add("$chunk", SqliteType.Text);
            _insertCommitted = _insert.Parameters.Add("$committed", SqliteType.Integer);
            _insertHolder = _insert.Parameters.Add("$holder", SqliteType.Text);
            _insertLease = _insert.Parameters.Add("$lease", SqliteType.Integer);
            _insertHashVersion = _insert.Parameters.Add("$hashVersion", SqliteType.Integer);
            _insertKeyVersion = _insert.Parameters.Add("$keyVersion", SqliteType.Integer);
            _insertText = _insert.Parameters.Add("$text", SqliteType.Text);
            _insertToken = _insert.Parameters.Add("$token", SqliteType.Text);

            _update = connection.CreateCommand();
            _update.CommandText = """
                UPDATE rechunk_exact
                SET chunk = $chunk, committed = $committed, holder = $holder, lease_until = $lease, text_id = $text, lease_token = $token
                WHERE scope = $scope AND hash = $hash
                """;
            _updateScope = _update.Parameters.Add("$scope", SqliteType.Text);
            _updateHash = _update.Parameters.Add("$hash", SqliteType.Blob);
            _updateChunk = _update.Parameters.Add("$chunk", SqliteType.Text);
            _updateCommitted = _update.Parameters.Add("$committed", SqliteType.Integer);
            _updateHolder = _update.Parameters.Add("$holder", SqliteType.Text);
            _updateLease = _update.Parameters.Add("$lease", SqliteType.Integer);
            _updateText = _update.Parameters.Add("$text", SqliteType.Text);
            _updateToken = _update.Parameters.Add("$token", SqliteType.Text);

            _scopeRead = connection.CreateCommand();
            _scopeRead.CommandText = "SELECT hash_version, key_version FROM rechunk_scope_hash WHERE scope = $scope";
            _scopeReadScope = _scopeRead.Parameters.Add("$scope", SqliteType.Text);

            _anyRead = connection.CreateCommand();
            _anyRead.CommandText = "SELECT hash_version, key_version FROM rechunk_exact WHERE scope = $scope LIMIT 1";
            _anyReadScope = _anyRead.Parameters.Add("$scope", SqliteType.Text);

            _scopeInsert = connection.CreateCommand();
            _scopeInsert.CommandText = "INSERT INTO rechunk_scope_hash (scope, hash_version, key_version) VALUES ($scope, $hash, $key)";
            _scopeInsertScope = _scopeInsert.Parameters.Add("$scope", SqliteType.Text);
            _scopeInsertHash = _scopeInsert.Parameters.Add("$hash", SqliteType.Integer);
            _scopeInsertKey = _scopeInsert.Parameters.Add("$key", SqliteType.Integer);

            _busy = connection.CreateCommand();
            _busy.CommandText = "SELECT migrating FROM rechunk_scope_hash WHERE scope = $scope";
            _busyScope = _busy.Parameters.Add("$scope", SqliteType.Text);

            _savepoint = connection.CreateCommand();
            _savepoint.CommandText = "SAVEPOINT batch_row;";
            _release = connection.CreateCommand();
            _release.CommandText = "RELEASE batch_row;";
            _undo = connection.CreateCommand();
            _undo.CommandText = "ROLLBACK TO batch_row;";
            _undoRelease = connection.CreateCommand();
            _undoRelease.CommandText = "RELEASE batch_row;";
        }

        internal ClaimResult Claim(ClaimRequest request, DateTimeOffset now)
        {
            request.CheckVersions();
            var until = now + request.Lease;
            var freshToken = LeaseTokens.New();
            ThrowIfBusy(request.Scope);
            EnsureScope(request);
            var row = Read(request.Scope, request.ExactHash.Span);
            if (row is null)
            {
                Insert(request.Scope, request.ExactHash.Span, request.Id.Value, false, request.Holder, until, request.HashVersion, request.KeyVersion, request.Id.Value, freshToken);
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
                Update(request.Scope, request.ExactHash.Span, request.Id.Value, false, request.Holder, until, request.Id.Value, token);
                return new ClaimResult(ClaimStatus.Renewed, request.Id, until, token);
            }

            if (current.LeaseUntil <= now.UtcTicks)
            {
                Update(request.Scope, request.ExactHash.Span, request.Id.Value, false, request.Holder, until, request.Id.Value, freshToken);
                return new ClaimResult(ClaimStatus.TakenOver, request.Id, until, freshToken);
            }

            return new ClaimResult(ClaimStatus.InFlight, new ChunkId(current.Chunk), new DateTimeOffset(current.LeaseUntil, TimeSpan.Zero));
        }

        internal CommitStatus Commit(CommitRequest request)
        {
            var owner = (request.AliasOf ?? request.Id).Value;
            ThrowIfBusy(request.Scope);
            var row = Read(request.Scope, request.ExactHash.Span);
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
                MarkCommitted(request.Scope, request.ExactHash.Span, owner, current.TextId);
                return CommitStatus.Committed;
            }

            return CommitStatus.NotHeld;
        }

        internal Row? Read(string scope, ReadOnlySpan<byte> hash)
        {
            _readScope.Value = scope;
            _readHash.Value = hash.ToArray();
            using var reader = _read.ExecuteReader();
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

        internal void MarkCommitted(string scope, ReadOnlySpan<byte> hash, string owner, string textId) =>
            Update(scope, hash, owner, true, string.Empty, default, textId, string.Empty);

        internal void Savepoint() => _savepoint.ExecuteNonQuery();

        internal void ReleaseSavepoint() => _release.ExecuteNonQuery();

        internal bool TryUndoRow()
        {
            try
            {
                _undo.ExecuteNonQuery();
                _undoRelease.ExecuteNonQuery();
                return true;
            }
            catch (SqliteException)
            {
                return false;
            }
        }

        public void Dispose()
        {
            _read.Dispose();
            _insert.Dispose();
            _update.Dispose();
            _scopeRead.Dispose();
            _anyRead.Dispose();
            _scopeInsert.Dispose();
            _busy.Dispose();
            _savepoint.Dispose();
            _release.Dispose();
            _undo.Dispose();
            _undoRelease.Dispose();
        }

        private void ThrowIfBusy(string scope)
        {
            _busyScope.Value = scope;
            if (_busy.ExecuteScalar() is long flag && flag != 0)
            {
                throw new MigrationInProgressException(scope);
            }
        }

        private void EnsureScope(ClaimRequest request)
        {
            if (TryReadVersions(_scopeRead, _scopeReadScope, request.Scope, out var hashVersion, out var keyVersion))
            {
                if (hashVersion != request.HashVersion || keyVersion != request.KeyVersion)
                {
                    throw new MixedHashVersionException(request.Scope, hashVersion, keyVersion, request.HashVersion, request.KeyVersion);
                }

                return;
            }

            if (TryReadVersions(_anyRead, _anyReadScope, request.Scope, out hashVersion, out keyVersion))
            {
                if (hashVersion != request.HashVersion || keyVersion != request.KeyVersion)
                {
                    throw new MixedHashVersionException(request.Scope, hashVersion, keyVersion, request.HashVersion, request.KeyVersion);
                }

                InsertScope(request.Scope, hashVersion, keyVersion);
                return;
            }

            InsertScope(request.Scope, request.HashVersion, request.KeyVersion);
        }

        private static bool TryReadVersions(SqliteCommand command, SqliteParameter scope, string scopeValue, out int hashVersion, out int keyVersion)
        {
            scope.Value = scopeValue;
            using var reader = command.ExecuteReader();
            if (!reader.Read())
            {
                hashVersion = 0;
                keyVersion = 0;
                return false;
            }

            hashVersion = reader.GetInt32(0);
            keyVersion = reader.GetInt32(1);
            return true;
        }

        private void InsertScope(string scope, int hashVersion, int keyVersion)
        {
            _scopeInsertScope.Value = scope;
            _scopeInsertHash.Value = hashVersion;
            _scopeInsertKey.Value = keyVersion;
            _scopeInsert.ExecuteNonQuery();
        }

        private void Insert(
            string scope, ReadOnlySpan<byte> hash, string chunk, bool committed, string holder, DateTimeOffset until,
            int hashVersion, int keyVersion, string textId, string leaseToken)
        {
            _insertScope.Value = scope;
            _insertHash.Value = hash.ToArray();
            _insertChunk.Value = chunk;
            _insertCommitted.Value = committed ? 1 : 0;
            _insertHolder.Value = holder;
            _insertLease.Value = until == default ? 0L : until.UtcTicks;
            _insertHashVersion.Value = hashVersion;
            _insertKeyVersion.Value = keyVersion;
            _insertText.Value = textId;
            _insertToken.Value = leaseToken;
            _insert.ExecuteNonQuery();
        }

        private void Update(
            string scope, ReadOnlySpan<byte> hash, string chunk, bool committed, string holder, DateTimeOffset until,
            string textId, string leaseToken)
        {
            _updateScope.Value = scope;
            _updateHash.Value = hash.ToArray();
            _updateChunk.Value = chunk;
            _updateCommitted.Value = committed ? 1 : 0;
            _updateHolder.Value = holder;
            _updateLease.Value = until == default ? 0L : until.UtcTicks;
            _updateText.Value = textId;
            _updateToken.Value = leaseToken;
            _update.ExecuteNonQuery();
        }
    }
}
