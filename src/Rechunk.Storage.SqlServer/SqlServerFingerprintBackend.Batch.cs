using System.Text;
using System.Text.Json;
using Microsoft.Data.SqlClient;

namespace Rechunk.Storage.SqlServer;

public sealed partial class SqlServerFingerprintBackend
{
    // One command stays small enough to lock and write together. A test can set a shorter chunk
    // so a failure lands between chunks. 32 rows is one round trip for the lock and one for the write.
    internal const int DefaultRowsPerChunk = 32;

    // A band lookup packs key lists until the next list would pass this. One list is never split,
    // so the rows for that list stay the rows a single lookup would return.
    internal const int DefaultBandKeysPerChunk = 512;

    internal int RowsPerChunk { get; set; } = DefaultRowsPerChunk;

    internal int BandKeysPerChunk { get; set; } = DefaultBandKeysPerChunk;

    // Tests throw from here once some rows are accepted and before the next row is sent.
    internal Action<int>? StopBatchAfter { get; set; }

    // One transaction per chunk. The chunk is two commands at most: one that locks every scope and
    // every hash the chunk will touch, then one that writes the rows this chunk accepted. The rows
    // travel as JSON, so each command stays at a few parameters. A statement that bound every column
    // of every row would run into SQL Server's limit of 2100 parameters. JSON does not.
    //
    // Lock order, before any write: scope_version by scope name, then exact by scope and hash.
    // Both use UPDLOCK and HOLDLOCK, the same hints as a single claim. A single claim locks its
    // scope and then its hash. A single commit locks only its hash, and it never holds that hash
    // while waiting for a scope. Two batch writers that take the scope locks first and then the
    // hash locks in this same order do not deadlock with each other.
    //
    // The clock value is the one the caller passed, so every lease in the list is measured from
    // that same instant. Decisions run in request order against the locked rows, and a duplicate
    // of an earlier row sees the row the earlier one just decided. That is the same result as
    // calling the single method again at that same time. The lease token is minted here, and a
    // renew keeps the token already stored, including an empty token being replaced once.
    //
    // If a row throws, that row is not written and later rows are not started. The rows that
    // already finished stay in the transaction and are committed. The caller gets
    // BatchFailedException with those finished results. A claim that landed can be cleared by
    // the expired claim sweep, a commit that landed had a claim, and running the list again
    // ends on the same rows. If the transaction cannot be committed, it is rolled back and
    // that chunk is not part of the finished list.
    //
    // SQL Server does not store a migrating flag. A single claim does not refuse a scope for
    // that reason, and a batch does not either. A hash version that does not match the scope
    // is refused by the same check as a single claim, and that refusal does not drop the rows
    // before it.
    public async ValueTask<IReadOnlyList<ClaimResult>> ClaimBatchAsync(
        IReadOnlyList<ClaimRequest> requests, DateTimeOffset now, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(requests);
        if (requests.Count == 0)
        {
            return Array.Empty<ClaimResult>();
        }

        var completed = new List<ClaimResult>(requests.Count);
        var index = 0;
        while (index < requests.Count)
        {
            ct.ThrowIfCancellationRequested();
            var stop = TakeSlice(requests.Count, index, completed.Count, position => PrepareClaim(requests, position), ct, out var count);
            if (count == 0)
            {
                ThrowStop<ClaimResult>(completed, stop);
            }

            Slice<ClaimResult> slice;
            try
            {
                slice = await ClaimSliceAsync(requests, index, count, now, ct).ConfigureAwait(false);
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                throw new BatchFailedException<ClaimResult>(completed.ToArray(), ex);
            }

            completed.AddRange(slice.Rows);
            if (slice.Error is not null)
            {
                throw new BatchFailedException<ClaimResult>(completed.ToArray(), slice.Error);
            }

            index += count;
            if (stop is not null)
            {
                ThrowStop<ClaimResult>(completed, stop);
            }
        }

        return completed;
    }

    public async ValueTask<IReadOnlyList<CommitStatus>> CommitBatchAsync(
        IReadOnlyList<CommitRequest> requests, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(requests);
        if (requests.Count == 0)
        {
            return Array.Empty<CommitStatus>();
        }

        var completed = new List<CommitStatus>(requests.Count);
        var index = 0;
        while (index < requests.Count)
        {
            ct.ThrowIfCancellationRequested();
            var stop = TakeSlice(requests.Count, index, completed.Count, position => PrepareCommit(requests, position), ct, out var count);
            if (count == 0)
            {
                ThrowStop<CommitStatus>(completed, stop);
            }

            Slice<CommitStatus> slice;
            try
            {
                slice = await CommitSliceAsync(requests, index, count, ct).ConfigureAwait(false);
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                throw new BatchFailedException<CommitStatus>(completed.ToArray(), ex);
            }

            completed.AddRange(slice.Rows);
            if (slice.Error is not null)
            {
                throw new BatchFailedException<CommitStatus>(completed.ToArray(), slice.Error);
            }

            index += count;
            if (stop is not null)
            {
                ThrowStop<CommitStatus>(completed, stop);
            }
        }

        return completed;
    }

    public async ValueTask<IReadOnlyList<IReadOnlyList<BandEntry>>> QueryBatchAsync(
        string scope, BandKind kind, IReadOnlyList<IReadOnlyList<BandKey>> keySets, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(scope);
        ArgumentNullException.ThrowIfNull(keySets);
        ct.ThrowIfCancellationRequested();

        var pages = new List<BandEntry>[keySets.Count];
        var pending = new List<int>();
        for (var i = 0; i < keySets.Count; i++)
        {
            var keys = keySets[i] ?? throw new ArgumentNullException(nameof(keySets));
            pages[i] = new List<BandEntry>();
            if (keys.Count > 0)
            {
                pending.Add(i);
            }
        }

        if (pending.Count == 0)
        {
            return pages;
        }

        var limit = ChunkSize(BandKeysPerChunk);
        await using var connection = await _db.OpenAsync(ct).ConfigureAwait(false);
        var cursor = 0;
        while (cursor < pending.Count)
        {
            ct.ThrowIfCancellationRequested();
            var sets = new List<int>();
            var keyCount = 0;
            while (cursor < pending.Count)
            {
                var set = pending[cursor];
                var count = keySets[set].Count;
                if (sets.Count > 0 && keyCount + count > limit)
                {
                    break;
                }

                sets.Add(set);
                keyCount += count;
                cursor++;
                if (keyCount >= limit)
                {
                    break;
                }
            }

            await ReadBandChunkAsync(connection, scope, kind, keySets, sets, pages, ct).ConfigureAwait(false);
        }

        return pages;
    }

    private async Task<Slice<ClaimResult>> ClaimSliceAsync(
        IReadOnlyList<ClaimRequest> requests, int start, int count, DateTimeOffset now, CancellationToken ct)
    {
        var pairs = new List<KeyPair>(count);
        for (var i = 0; i < count; i++)
        {
            var request = requests[start + i];
            pairs.Add(new KeyPair(request.Scope, request.ExactHash.ToArray()));
        }

        return await _db.InTransactionAsync(async (connection, transaction, token) =>
        {
            var locked = await LockAsync(connection, transaction, pairs, token).ConfigureAwait(false);
            var results = new List<ClaimResult>(count);
            Exception? error = null;
            for (var i = 0; i < count; i++)
            {
                try
                {
                    results.Add(DecideClaim(locked, requests[start + i], now, LeaseTokens.New()));
                }
                catch (MixedHashVersionException ex)
                {
                    error = ex;
                    break;
                }
            }

            await WriteAsync(connection, transaction, locked, token).ConfigureAwait(false);
            return new Slice<ClaimResult>(results, error);
        }, ct).ConfigureAwait(false);
    }

    private async Task<Slice<CommitStatus>> CommitSliceAsync(
        IReadOnlyList<CommitRequest> requests, int start, int count, CancellationToken ct)
    {
        var pairs = new List<KeyPair>(count);
        for (var i = 0; i < count; i++)
        {
            var request = requests[start + i];
            pairs.Add(new KeyPair(request.Scope, request.ExactHash.ToArray()));
        }

        return await _db.InTransactionAsync(async (connection, transaction, token) =>
        {
            var locked = await LockAsync(connection, transaction, pairs, token).ConfigureAwait(false);
            var results = new List<CommitStatus>(count);
            for (var i = 0; i < count; i++)
            {
                results.Add(DecideCommit(locked, requests[start + i]));
            }

            await WriteAsync(connection, transaction, locked, token).ConfigureAwait(false);
            return new Slice<CommitStatus>(results, null);
        }, ct).ConfigureAwait(false);
    }

    // The same order as a single claim: every scope, then every hash. Missing keys are locked too,
    // because UPDLOCK and HOLDLOCK on a seek that finds nothing holds the gap until this transaction ends.
    private async Task<LockedRows> LockAsync(
        SqlConnection connection, SqlTransaction transaction, List<KeyPair> pairs, CancellationToken ct)
    {
        var (scopes, hashes) = DistinctKeys(pairs);
        await using var command = SqlServerDatabase.Command(connection, transaction, LockSql());
        AddJson(command, "@scopeJson", JsonSerializer.Serialize(scopes));
        AddJson(command, "@hashJson", JsonSerializer.Serialize(hashes));
        var scopeImages = new Dictionary<string, ScopeImage>(scopes.Count, StringComparer.Ordinal);
        var rows = new Dictionary<ExactKey, RowImage>(hashes.Count);
        await using (var reader = await command.ExecuteReaderAsync(ct).ConfigureAwait(false))
        {
            while (await reader.ReadAsync(ct).ConfigureAwait(false))
            {
                var scope = reader.GetString(0);
                var present = reader.GetBoolean(3);
                scopeImages[scope] = new ScopeImage
                {
                    HashVersion = present ? reader.GetInt32(1) : 0,
                    KeyVersion = present ? reader.GetInt32(2) : 0,
                    Present = present,
                };
            }

            if (!await reader.NextResultAsync(ct).ConfigureAwait(false))
            {
                throw new InvalidOperationException("SQL Server did not return the locked hash rows.");
            }

            while (await reader.ReadAsync(ct).ConfigureAwait(false))
            {
                var scope = reader.GetString(0);
                var hash = (byte[])reader.GetValue(1);
                var present = reader.GetBoolean(10);
                var image = new RowImage
                {
                    Scope = scope,
                    Hash = hash,
                    Present = present,
                };
                if (present)
                {
                    image.Chunk = reader.GetString(2);
                    image.Committed = reader.GetBoolean(3);
                    image.Holder = reader.GetString(4);
                    image.LeaseUntil = reader.GetInt64(5);
                    image.HashVersion = reader.GetInt32(6);
                    image.KeyVersion = reader.GetInt32(7);
                    image.TextId = reader.IsDBNull(8) ? string.Empty : reader.GetString(8);
                    image.LeaseToken = reader.IsDBNull(9) ? string.Empty : reader.GetString(9);
                }

                rows[KeyOf(scope, hash)] = image;
            }
        }

        if (scopeImages.Count != scopes.Count || rows.Count != hashes.Count)
        {
            throw new InvalidOperationException("SQL Server did not return every locked row.");
        }

        return new LockedRows(scopeImages, rows);
    }

    private string LockSql() =>
        "SET NOCOUNT ON; " +
        "DECLARE @scopes TABLE (n int NOT NULL PRIMARY KEY, scope nvarchar(400) NOT NULL); " +
        "INSERT INTO @scopes (n, scope) " +
        "SELECT ROW_NUMBER() OVER (ORDER BY scope), scope " +
        "FROM OPENJSON(@scopeJson) WITH (scope nvarchar(400) '$.s'); " +
        "DECLARE @hashes TABLE (n int NOT NULL PRIMARY KEY, scope nvarchar(400) NOT NULL, hash varbinary(32) NOT NULL); " +
        "INSERT INTO @hashes (n, scope, hash) " +
        "SELECT ROW_NUMBER() OVER (ORDER BY scope, CONVERT(varbinary(32), hash_hex, 2)), scope, CONVERT(varbinary(32), hash_hex, 2) " +
        "FROM OPENJSON(@hashJson) WITH (scope nvarchar(400) '$.s', hash_hex nvarchar(max) '$.h'); " +
        "DECLARE @scope_out TABLE (scope nvarchar(400) NOT NULL, hash_version int NULL, key_version int NULL, present bit NOT NULL); " +
        "DECLARE @i int = 1, @n int, @scope nvarchar(400), @hv int, @kv int, @present bit; " +
        "SELECT @n = COUNT(*) FROM @scopes; " +
        "WHILE @i <= @n BEGIN " +
        "SELECT @scope = scope FROM @scopes WHERE n = @i; " +
        "SET @hv = NULL; SET @kv = NULL; SET @present = 0; " +
        "SELECT @hv = hash_version, @kv = key_version, @present = 1 FROM " + _db.Names.ScopeVersion + " WITH (UPDLOCK, HOLDLOCK) WHERE scope = @scope; " +
        "INSERT INTO @scope_out (scope, hash_version, key_version, present) VALUES (@scope, @hv, @kv, @present); " +
        "SET @i = @i + 1; END " +
        "DECLARE @exact_out TABLE (scope nvarchar(400) NOT NULL, hash varbinary(32) NOT NULL, chunk nvarchar(max) NULL, committed bit NULL, holder nvarchar(400) NULL, lease_until bigint NULL, hash_version int NULL, key_version int NULL, text_id nvarchar(max) NULL, lease_token nvarchar(64) NULL, present bit NOT NULL); " +
        "DECLARE @hash varbinary(32), @chunk nvarchar(max), @committed bit, @holder nvarchar(400), @lease bigint, @text nvarchar(max), @token nvarchar(64); " +
        "SET @i = 1; SELECT @n = COUNT(*) FROM @hashes; " +
        "WHILE @i <= @n BEGIN " +
        "SELECT @scope = scope, @hash = hash FROM @hashes WHERE n = @i; " +
        "SET @chunk = NULL; SET @committed = NULL; SET @holder = NULL; SET @lease = NULL; SET @hv = NULL; SET @kv = NULL; SET @text = NULL; SET @token = NULL; SET @present = 0; " +
        "SELECT @chunk = chunk, @committed = committed, @holder = holder, @lease = lease_until, @hv = hash_version, @kv = key_version, @text = text_id, @token = lease_token, @present = 1 " +
        "FROM " + _db.Names.Exact + " WITH (UPDLOCK, HOLDLOCK) WHERE scope = @scope AND hash = @hash; " +
        "INSERT INTO @exact_out (scope, hash, chunk, committed, holder, lease_until, hash_version, key_version, text_id, lease_token, present) " +
        "VALUES (@scope, @hash, @chunk, @committed, @holder, @lease, @hv, @kv, @text, @token, @present); " +
        "SET @i = @i + 1; END " +
        "SELECT scope, hash_version, key_version, present FROM @scope_out ORDER BY scope; " +
        "SELECT scope, hash, chunk, committed, holder, lease_until, hash_version, key_version, text_id, lease_token, present FROM @exact_out ORDER BY scope, hash;";

    private async Task WriteAsync(SqlConnection connection, SqlTransaction transaction, LockedRows locked, CancellationToken ct)
    {
        var scopeInserts = new List<ScopeInsertJson>();
        foreach (var pair in locked.Scopes)
        {
            if (pair.Value.Inserted)
            {
                scopeInserts.Add(new ScopeInsertJson(pair.Key, pair.Value.HashVersion, pair.Value.KeyVersion));
            }
        }

        var inserts = new List<ExactInsertJson>();
        var updates = new List<ExactUpdateJson>();
        foreach (var row in locked.Rows.Values)
        {
            if (!row.Dirty)
            {
                continue;
            }

            var hex = Convert.ToHexString(row.Hash);
            var committed = row.Committed ? 1 : 0;
            if (row.Inserted)
            {
                inserts.Add(new ExactInsertJson(row.Scope, hex, row.Chunk, committed, row.Holder, row.LeaseUntil, row.HashVersion, row.KeyVersion, row.TextId, row.LeaseToken));
            }
            else
            {
                updates.Add(new ExactUpdateJson(row.Scope, hex, row.Chunk, committed, row.Holder, row.LeaseUntil, row.TextId, row.LeaseToken));
            }
        }

        if (scopeInserts.Count == 0 && inserts.Count == 0 && updates.Count == 0)
        {
            return;
        }

        var sql = new StringBuilder("SET NOCOUNT ON; ");
        if (scopeInserts.Count > 0)
        {
            sql.Append("INSERT INTO ").Append(_db.Names.ScopeVersion).Append(" (scope, hash_version, key_version) ");
            sql.Append("SELECT scope, hv, kv FROM OPENJSON(@scopes) WITH (scope nvarchar(400) '$.s', hv int '$.hv', kv int '$.kv'); ");
        }

        if (inserts.Count > 0)
        {
            sql.Append("INSERT INTO ").Append(_db.Names.Exact);
            sql.Append(" (scope, hash, chunk, committed, holder, lease_until, hash_version, key_version, text_id, lease_token) ");
            sql.Append("SELECT scope, CONVERT(varbinary(32), hash_hex, 2), chunk, CAST(committed AS bit), holder, lease, hv, kv, text, token ");
            sql.Append("FROM OPENJSON(@inserts) WITH (scope nvarchar(400) '$.s', hash_hex nvarchar(max) '$.h', chunk nvarchar(max) '$.chunk', committed int '$.c', holder nvarchar(400) '$.holder', lease bigint '$.lease', hv int '$.hv', kv int '$.kv', text nvarchar(max) '$.text', token nvarchar(64) '$.token'); ");
        }

        if (updates.Count > 0)
        {
            sql.Append("UPDATE e SET chunk = j.chunk, committed = CAST(j.committed AS bit), holder = j.holder, lease_until = j.lease, text_id = j.text, lease_token = j.token FROM ");
            sql.Append(_db.Names.Exact);
            sql.Append(" e INNER JOIN OPENJSON(@updates) WITH (scope nvarchar(400) '$.s', hash_hex nvarchar(max) '$.h', chunk nvarchar(max) '$.chunk', committed int '$.c', holder nvarchar(400) '$.holder', lease bigint '$.lease', text nvarchar(max) '$.text', token nvarchar(64) '$.token') j ");
            sql.Append("ON e.scope = j.scope AND e.hash = CONVERT(varbinary(32), j.hash_hex, 2); ");
        }

        await using var command = SqlServerDatabase.Command(connection, transaction, sql.ToString());
        if (scopeInserts.Count > 0)
        {
            AddJson(command, "@scopes", JsonSerializer.Serialize(scopeInserts));
        }

        if (inserts.Count > 0)
        {
            AddJson(command, "@inserts", JsonSerializer.Serialize(inserts));
        }

        if (updates.Count > 0)
        {
            AddJson(command, "@updates", JsonSerializer.Serialize(updates));
        }

        await command.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
    }

    // Same rules as ClaimAsync. The scope row is inserted for the first request that needs it.
    // A later request in this chunk sees that version. The exact row is updated in memory so the
    // next request for the same hash sees this decision before anything is written.
    private static ClaimResult DecideClaim(LockedRows locked, ClaimRequest request, DateTimeOffset now, string freshToken)
    {
        var until = now + request.Lease;
        if (!locked.Scopes.TryGetValue(request.Scope, out var scope))
        {
            throw new InvalidOperationException("Scope '" + request.Scope + "' was not locked.");
        }

        if (!scope.Present)
        {
            scope.Present = true;
            scope.Inserted = true;
            scope.HashVersion = request.HashVersion;
            scope.KeyVersion = request.KeyVersion;
        }
        else if (scope.HashVersion != request.HashVersion || scope.KeyVersion != request.KeyVersion)
        {
            throw new MixedHashVersionException(request.Scope, scope.HashVersion, scope.KeyVersion, request.HashVersion, request.KeyVersion);
        }

        var key = KeyOf(request.Scope, request.ExactHash.Span);
        if (!locked.Rows.TryGetValue(key, out var row))
        {
            throw new InvalidOperationException("The exact hash was not locked.");
        }

        if (!row.Present)
        {
            row.Present = true;
            row.Inserted = true;
            row.Dirty = true;
            row.Chunk = request.Id.Value;
            row.Committed = false;
            row.Holder = request.Holder;
            row.LeaseUntil = until.UtcTicks;
            row.HashVersion = request.HashVersion;
            row.KeyVersion = request.KeyVersion;
            row.TextId = request.Id.Value;
            row.LeaseToken = freshToken;
            return new ClaimResult(ClaimStatus.Claimed, request.Id, until, freshToken);
        }

        if (row.HashVersion != request.HashVersion || row.KeyVersion != request.KeyVersion)
        {
            throw new MixedHashVersionException(request.Scope, row.HashVersion, row.KeyVersion, request.HashVersion, request.KeyVersion);
        }

        if (row.Committed)
        {
            return new ClaimResult(ClaimStatus.AlreadyCommitted, new ChunkId(row.Chunk));
        }

        if (row.Holder == request.Holder && row.Chunk == request.Id.Value)
        {
            var token = string.IsNullOrEmpty(row.LeaseToken) ? freshToken : row.LeaseToken;
            row.Dirty = true;
            row.Chunk = request.Id.Value;
            row.Committed = false;
            row.Holder = request.Holder;
            row.LeaseUntil = until.UtcTicks;
            row.TextId = request.Id.Value;
            row.LeaseToken = token;
            return new ClaimResult(ClaimStatus.Renewed, request.Id, until, token);
        }

        if (row.LeaseUntil <= now.UtcTicks)
        {
            row.Dirty = true;
            row.Chunk = request.Id.Value;
            row.Committed = false;
            row.Holder = request.Holder;
            row.LeaseUntil = until.UtcTicks;
            row.TextId = request.Id.Value;
            row.LeaseToken = freshToken;
            return new ClaimResult(ClaimStatus.TakenOver, request.Id, until, freshToken);
        }

        return new ClaimResult(ClaimStatus.InFlight, new ChunkId(row.Chunk), new DateTimeOffset(row.LeaseUntil, TimeSpan.Zero));
    }

    // Same rules as CommitAsync. A row that is not held is left as it was.
    private static CommitStatus DecideCommit(LockedRows locked, CommitRequest request)
    {
        var owner = (request.AliasOf ?? request.Id).Value;
        var key = KeyOf(request.Scope, request.ExactHash.Span);
        if (!locked.Rows.TryGetValue(key, out var row) || !row.Present)
        {
            return CommitStatus.NotHeld;
        }

        if (row.Committed)
        {
            return row.Chunk == owner ? CommitStatus.AlreadyCommitted : CommitStatus.NotHeld;
        }

        if (row.Holder == request.Holder && row.Chunk == request.Id.Value && LeaseTokens.Matches(row.LeaseToken, request.LeaseToken))
        {
            row.Dirty = true;
            row.Chunk = owner;
            row.Committed = true;
            row.Holder = string.Empty;
            row.LeaseUntil = 0;
            row.LeaseToken = string.Empty;
            return CommitStatus.Committed;
        }

        return CommitStatus.NotHeld;
    }

    private async Task ReadBandChunkAsync(
        SqlConnection connection,
        string scope,
        BandKind kind,
        IReadOnlyList<IReadOnlyList<BandKey>> keySets,
        List<int> sets,
        List<BandEntry>[] pages,
        CancellationToken ct)
    {
        var flat = new List<BandQueryJson>();
        foreach (var set in sets)
        {
            var keys = keySets[set];
            for (var ord = 0; ord < keys.Count; ord++)
            {
                flat.Add(new BandQueryJson(set, ord, keys[ord].Band, unchecked((long)keys[ord].Key)));
            }
        }

        var sql =
            "SELECT j.set_index, e.id, e.payload FROM OPENJSON(@keys) WITH (set_index int '$.s', ord int '$.o', band int '$.b', k bigint '$.k') j " +
            "INNER JOIN " + _db.Names.BandKey + " bk ON bk.scope = @scope AND bk.kind = @kind AND bk.band = j.band AND bk.[key] = j.k " +
            "INNER JOIN " + _db.Names.BandEntry + " e ON e.scope = bk.scope AND e.kind = bk.kind AND e.id_key = bk.id_key " +
            "ORDER BY j.set_index, j.ord, e.id";
        await using var command = SqlServerDatabase.Command(connection, null, sql);
        command.Parameters.AddWithValue("@scope", scope);
        command.Parameters.AddWithValue("@kind", (byte)kind);
        AddJson(command, "@keys", JsonSerializer.Serialize(flat));
        var seen = new Dictionary<int, HashSet<string>>();
        await using var reader = await command.ExecuteReaderAsync(ct).ConfigureAwait(false);
        while (await reader.ReadAsync(ct).ConfigureAwait(false))
        {
            var set = reader.GetInt32(0);
            var id = reader.GetString(1);
            if (!seen.TryGetValue(set, out var ids))
            {
                ids = new HashSet<string>(StringComparer.Ordinal);
                seen[set] = ids;
            }

            if (!ids.Add(id))
            {
                continue;
            }

            pages[set].Add(new BandEntry(id, (byte[])reader.GetValue(2)));
        }
    }

    private Exception? TakeSlice(int total, int index, int done, Func<int, Exception?> validate, CancellationToken ct, out int count)
    {
        count = 0;
        var chunk = ChunkSize(RowsPerChunk);
        while (index + count < total && count < chunk)
        {
            if (ct.IsCancellationRequested)
            {
                return new OperationCanceledException(ct);
            }

            try
            {
                StopBatchAfter?.Invoke(done + count);
            }
            catch (Exception ex)
            {
                return ex;
            }

            var problem = validate(index + count);
            if (problem is not null)
            {
                return problem;
            }

            count++;
        }

        return null;
    }

    private static Exception? PrepareClaim(IReadOnlyList<ClaimRequest> requests, int index)
    {
        var request = requests[index];
        if (request is null)
        {
            return new ArgumentNullException(nameof(requests));
        }

        try
        {
            request.CheckVersions();
            return null;
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return ex;
        }
    }

    private static Exception? PrepareCommit(IReadOnlyList<CommitRequest> requests, int index)
    {
        if (requests[index] is null)
        {
            return new ArgumentNullException(nameof(requests));
        }

        return null;
    }

    private static void ThrowStop<T>(List<T> completed, Exception? stop)
    {
        if (stop is null)
        {
            throw new InvalidOperationException("The batch stopped without an error.");
        }

        if (stop is OperationCanceledException)
        {
            throw stop;
        }

        throw new BatchFailedException<T>(completed.ToArray(), stop);
    }

    private static (List<ScopeNameJson> Scopes, List<HashNameJson> Hashes) DistinctKeys(List<KeyPair> pairs)
    {
        var scopes = new List<ScopeNameJson>();
        var seenScopes = new HashSet<string>(StringComparer.Ordinal);
        var hashes = new List<HashNameJson>();
        var seenHashes = new HashSet<ExactKey>();
        foreach (var pair in pairs)
        {
            if (seenScopes.Add(pair.Scope))
            {
                scopes.Add(new ScopeNameJson(pair.Scope));
            }

            var key = KeyOf(pair.Scope, pair.Hash);
            if (seenHashes.Add(key))
            {
                hashes.Add(new HashNameJson(pair.Scope, key.Hash));
            }
        }

        return (scopes, hashes);
    }

    private static ExactKey KeyOf(string scope, ReadOnlySpan<byte> hash) => new(scope, Convert.ToHexString(hash));

    private static void AddJson(SqlCommand command, string name, string json)
    {
        var parameter = command.Parameters.Add(name, System.Data.SqlDbType.NVarChar, -1);
        parameter.Value = json;
    }

    private static int ChunkSize(int configured) => configured < 1 ? 1 : configured;

    private readonly record struct KeyPair(string Scope, byte[] Hash);

    private readonly record struct ExactKey(string Scope, string Hash);

    private readonly record struct Slice<T>(List<T> Rows, Exception? Error);

    private readonly record struct ScopeNameJson(string s);

    private readonly record struct HashNameJson(string s, string h);

    private readonly record struct ScopeInsertJson(string s, int hv, int kv);

    private readonly record struct ExactInsertJson(string s, string h, string chunk, int c, string holder, long lease, int hv, int kv, string text, string token);

    private readonly record struct ExactUpdateJson(string s, string h, string chunk, int c, string holder, long lease, string text, string token);

    private readonly record struct BandQueryJson(int s, int o, int b, long k);

    private sealed class LockedRows(Dictionary<string, ScopeImage> scopes, Dictionary<ExactKey, RowImage> rows)
    {
        public Dictionary<string, ScopeImage> Scopes { get; } = scopes;

        public Dictionary<ExactKey, RowImage> Rows { get; } = rows;
    }

    private sealed class ScopeImage
    {
        public int HashVersion;
        public int KeyVersion;
        public bool Present;
        public bool Inserted;
    }

    private sealed class RowImage
    {
        public string Scope = string.Empty;
        public byte[] Hash = Array.Empty<byte>();
        public string Chunk = string.Empty;
        public bool Committed;
        public string Holder = string.Empty;
        public long LeaseUntil;
        public int HashVersion;
        public int KeyVersion;
        public string TextId = string.Empty;
        public string LeaseToken = string.Empty;
        public bool Present;
        public bool Dirty;
        public bool Inserted;
    }
}
