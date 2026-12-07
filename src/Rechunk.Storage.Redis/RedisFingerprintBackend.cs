using System.Text;
using StackExchange.Redis;

namespace Rechunk.Storage.Redis;

/// <summary>
/// The fingerprint backend on Redis. The claim, commit and release steps are Lua scripts, and Redis runs a script
/// without letting any other command in, so many workers asking for the same hash get exactly one winner.
///
/// Times (the lease) are written as milliseconds from the clock of the worker that claims, so the workers should
/// have clocks that agree to within a good bit less than the lease.
///
/// A claim batch and an exact commit batch run as one script per chunk of one scope. A band lookup runs as one
/// script per chunk of keys, then one read of the payloads. A row that fails does not undo the rows already written.
/// </summary>
public sealed partial class RedisFingerprintBackend : IFingerprintBackend, IMigratableFingerprints
{
    // Replies: status code, owner, lease end in unix ms. The codes are the ClaimStatus values.
    private const string ClaimScript = """
        if redis.call('HGET', KEYS[2], 'migrating') == '1' then
          return {7, '', '0', '', ''}
        end
        local hv = ARGV[5]
        local kv = ARGV[6]
        local ver = redis.call('HMGET', KEYS[2], 'hv', 'kv')
        if ver[1] then
          if ver[1] ~= hv or ver[2] ~= kv then
            return {5, '', '0', ver[1], ver[2]}
          end
        else
          local exists = redis.call('EXISTS', KEYS[1])
          if exists == 1 then
            local rowv = redis.call('HMGET', KEYS[1], 'hv', 'kv')
            local sh = rowv[1] or '1'
            local sk = rowv[2] or '0'
            if sh ~= hv or sk ~= kv then
              return {5, '', '0', sh, sk}
            end
            redis.call('HSET', KEYS[2], 'hv', sh, 'kv', sk)
          else
            local cursor = '0'
            local other = nil
            local steps = 0
            repeat
              local scan = redis.call('SCAN', cursor, 'MATCH', ARGV[8], 'COUNT', 200)
              cursor = scan[1]
              local batch = scan[2]
              for i = 1, #batch do
                other = batch[i]
                break
              end
              steps = steps + 1
            until other or cursor == '0' or steps > 10000
            if not other and cursor ~= '0' then
              return {6, '', '0', '', ''}
            end
            if other then
              local oh = redis.call('HGET', other, 'hv') or '1'
              local okv = redis.call('HGET', other, 'kv') or '0'
              if oh ~= hv or okv ~= kv then
                return {5, '', '0', oh, okv}
              end
              redis.call('HSET', KEYS[2], 'hv', oh, 'kv', okv)
            else
              redis.call('HSET', KEYS[2], 'hv', hv, 'kv', kv)
            end
          end
        end
        local row = redis.call('HMGET', KEYS[1], 'chunk', 'committed', 'holder', 'lease', 'text', 'token')
        if not row[1] then
          redis.call('HSET', KEYS[1], 'chunk', ARGV[1], 'committed', '0', 'holder', ARGV[2], 'lease', ARGV[3], 'hv', hv, 'kv', kv, 'text', ARGV[1], 'token', ARGV[9])
          redis.call('HSET', KEYS[3], ARGV[1], ARGV[7])
          return {0, ARGV[1], ARGV[3], hv, kv, ARGV[9]}
        end
        local rh = redis.call('HGET', KEYS[1], 'hv') or '1'
        local rk = redis.call('HGET', KEYS[1], 'kv') or '0'
        if rh ~= hv or rk ~= kv then
          return {5, '', '0', rh, rk, ''}
        end
        if row[2] == '1' then
          return {3, row[1], '0', hv, kv, ''}
        end
        if row[3] == ARGV[2] and row[1] == ARGV[1] then
          local token = row[6]
          if not token or token == '' then
            token = ARGV[9]
          end
          redis.call('HSET', KEYS[1], 'lease', ARGV[3], 'token', token)
          redis.call('HSET', KEYS[3], ARGV[1], ARGV[7])
          return {1, ARGV[1], ARGV[3], hv, kv, token}
        end
        if tonumber(row[4]) <= tonumber(ARGV[4]) then
          if row[5] and row[5] ~= '' and row[5] ~= ARGV[1] then
            redis.call('HDEL', KEYS[3], row[5])
          end
          redis.call('HSET', KEYS[1], 'chunk', ARGV[1], 'holder', ARGV[2], 'lease', ARGV[3], 'hv', hv, 'kv', kv, 'text', ARGV[1], 'token', ARGV[9])
          redis.call('HSET', KEYS[3], ARGV[1], ARGV[7])
          return {2, ARGV[1], ARGV[3], hv, kv, ARGV[9]}
        end
        return {4, row[1], row[4], hv, kv, ''}
        """;

    // Replies with the CommitStatus values: 0 committed, 1 already committed, 2 not held.
    private const string CommitScript = """
        local row = redis.call('HMGET', KEYS[1], 'chunk', 'committed', 'holder', 'token')
        if not row[1] then
          return 2
        end
        if row[2] == '1' then
          if row[1] == ARGV[3] then
            redis.call('SADD', KEYS[2], ARGV[4])
            return 1
          end
          return 2
        end
        if row[3] == ARGV[2] and row[1] == ARGV[1] then
          if ARGV[5] ~= '' and (row[4] or '') ~= ARGV[5] then
            return 2
          end
          redis.call('HSET', KEYS[1], 'chunk', ARGV[3], 'committed', '1', 'holder', '', 'lease', '0', 'token', '')
          redis.call('SADD', KEYS[2], ARGV[4])
          return 0
        end
        return 2
        """;

    private const string RenewScript = """
        local row = redis.call('HMGET', KEYS[1], 'chunk', 'committed', 'holder', 'token')
        if not row[1] or row[2] == '1' then
          return 0
        end
        if ARGV[3] == '' or row[1] ~= ARGV[1] or row[3] ~= ARGV[2] or (row[4] or '') ~= ARGV[3] then
          return 0
        end
        redis.call('HSET', KEYS[1], 'lease', ARGV[4])
        return 1
        """;

    private const string RemoveOwnedScript = """
        local row = redis.call('HMGET', KEYS[1], 'chunk', 'committed', 'text')
        if row[1] and row[2] == '1' and row[1] == ARGV[1] then
          if row[3] then redis.call('HDEL', KEYS[2], row[3]) end
          redis.call('SREM', KEYS[3], ARGV[2])
          redis.call('DEL', KEYS[1])
          return 1
        end
        return 0
        """;

    // Drops a pending row only when it is still expired and still carries this token.
    private const string RemoveExpiredScript = """
        local row = redis.call('HMGET', KEYS[1], 'chunk', 'committed', 'holder', 'lease', 'text', 'token')
        if not row[1] or row[2] == '1' then
          return 0
        end
        if row[1] ~= ARGV[1] or row[3] ~= ARGV[2] or (row[6] or '') ~= ARGV[3] then
          return 0
        end
        if tonumber(row[4]) > tonumber(ARGV[4]) then
          return 0
        end
        if row[5] and row[5] ~= '' then
          redis.call('HDEL', KEYS[2], row[5])
        end
        redis.call('DEL', KEYS[1])
        return 1
        """;

    private const string ReleaseScript = """
        local row = redis.call('HMGET', KEYS[1], 'chunk', 'committed', 'holder', 'text', 'token')
        if row[1] and row[2] ~= '1' and row[3] == ARGV[2] and row[1] == ARGV[1] then
          if ARGV[3] ~= '' and (row[5] or '') ~= ARGV[3] then
            return 0
          end
          if row[4] then redis.call('HDEL', KEYS[2], row[4]) end
          redis.call('DEL', KEYS[1])
          return 1
        end
        return 0
        """;

    private const string RemoveAnyScript = """
        if redis.call('EXISTS', KEYS[1]) == 0 then
          return 0
        end
        if ARGV[1] ~= '' then
          redis.call('HDEL', KEYS[2], ARGV[1])
        end
        redis.call('SREM', KEYS[3], ARGV[2])
        redis.call('DEL', KEYS[1])
        return 1
        """;

    // The last key is the scope generation. It moves on every near index write so an in flight commit can retry.
    private const string PutScript = """
        local last = #KEYS
        redis.call('SET', KEYS[1], ARGV[1])
        for i = 2, last - 1 do
          redis.call('SADD', KEYS[i], ARGV[2])
        end
        redis.call('INCR', KEYS[last])
        return 1
        """;

    private const string DeleteScript = """
        local last = #KEYS
        local removed = redis.call('DEL', KEYS[1])
        for i = 2, last - 1 do
          redis.call('SREM', KEYS[i], ARGV[1])
        end
        redis.call('INCR', KEYS[last])
        return removed
        """;

    // Reply is {code, generation}. 0 means the caller still holds a pending claim, 1 already committed, 2 not held.
    private const string PeekScript = """
        local row = redis.call('HMGET', KEYS[1], 'chunk', 'committed', 'holder', 'token')
        if not row[1] then
          return {2, '0'}
        end
        if row[2] == '1' then
          if row[1] == ARGV[3] then
            return {1, '0'}
          end
          return {2, '0'}
        end
        if row[3] == ARGV[2] and row[1] == ARGV[1] then
          if ARGV[5] ~= '' and (row[4] or '') ~= ARGV[5] then
            return {2, '0'}
          end
          return {0, redis.call('GET', KEYS[2]) or '0'}
        end
        return {2, '0'}
        """;

    // 0 committed, 1 already committed, 2 not held, 4 the generation moved, 5 released because a near duplicate won.
    // A bad lease returns 2 and leaves the row alone, even when ARGV says a near duplicate was found.
    private const string SettleScript = """
        local row = redis.call('HMGET', KEYS[1], 'chunk', 'committed', 'holder', 'text', 'token')
        if not row[1] then
          return 2
        end
        if row[2] == '1' then
          if row[1] == ARGV[3] then
            return 1
          end
          return 2
        end
        if row[3] ~= ARGV[2] or row[1] ~= ARGV[1] then
          return 2
        end
        if ARGV[5] ~= '' and (row[5] or '') ~= ARGV[5] then
          return 2
        end
        local gen = redis.call('GET', KEYS[4]) or '0'
        if gen ~= ARGV[6] then
          return 4
        end
        if ARGV[7] ~= '' then
          if row[4] and row[4] ~= '' then
            redis.call('HDEL', KEYS[3], row[4])
          end
          redis.call('DEL', KEYS[1])
          return 5
        end
        redis.call('HSET', KEYS[1], 'chunk', ARGV[3], 'committed', '1', 'holder', '', 'lease', '0', 'token', '')
        redis.call('SADD', KEYS[2], ARGV[4])
        local function put(entryIndex, id, payload, bandCount)
          entryIndex = tonumber(entryIndex)
          bandCount = tonumber(bandCount) or 0
          if entryIndex == nil or entryIndex == 0 then
            return
          end
          redis.call('SET', KEYS[entryIndex], payload)
          for i = 1, bandCount do
            redis.call('SADD', KEYS[entryIndex + i], id)
          end
        end
        put(ARGV[14], ARGV[8], ARGV[9], ARGV[12])
        put(ARGV[15], ARGV[10], ARGV[11], ARGV[13])
        redis.call('INCR', KEYS[4])
        return 0
        """;

    private const string RepairScript = """
        local row = redis.call('HMGET', KEYS[1], 'chunk', 'committed')
        if row[2] ~= '1' or row[1] ~= ARGV[3] then
          return 2
        end
        local function put(entryIndex, id, payload, bandCount)
          entryIndex = tonumber(entryIndex)
          bandCount = tonumber(bandCount) or 0
          if entryIndex == nil or entryIndex == 0 then
            return
          end
          redis.call('SET', KEYS[entryIndex], payload)
          for i = 1, bandCount do
            redis.call('SADD', KEYS[entryIndex + i], id)
          end
        end
        put(ARGV[14], ARGV[8], ARGV[9], ARGV[12])
        put(ARGV[15], ARGV[10], ARGV[11], ARGV[13])
        redis.call('INCR', KEYS[4])
        return 1
        """;

    private readonly IConnectionMultiplexer _redis;
    private readonly int _database;
    private readonly RedisKeys _keys;
    private readonly RedisKeyedMigration _migration;

    public RedisFingerprintBackend(IConnectionMultiplexer redis, RedisStorageOptions? options = null)
    {
        _redis = redis ?? throw new ArgumentNullException(nameof(redis));
        options ??= new RedisStorageOptions();
        _database = options.Database;
        _keys = new RedisKeys(options.KeyPrefix);
        _migration = new RedisKeyedMigration(_redis, _database, _keys);
    }

    private IDatabase Db => _redis.GetDatabase(_database);

    public async ValueTask<ClaimResult> ClaimAsync(ClaimRequest request, DateTimeOffset now, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(request);
        ct.ThrowIfCancellationRequested();

        request.CheckVersions();
        var until = (now + request.Lease).ToUnixTimeMilliseconds();
        var hashHex = Convert.ToHexString(request.ExactHash.Span).ToLowerInvariant();
        RedisRoundTrips.Note();
        var reply = (RedisResult[])(await Db.ScriptEvaluateAsync(
            ClaimScript,
            [_keys.Exact(request.Scope, request.ExactHash.Span), _keys.ScopeVersion(request.Scope), _keys.TextIds(request.Scope)],
            [request.Id.Value, request.Holder, until, now.ToUnixTimeMilliseconds(), request.HashVersion, request.KeyVersion, hashHex, _keys.ExactPattern(request.Scope), LeaseTokens.New()]).ConfigureAwait(false))!;

        var code = (int)reply[0];
        if (code == 5)
        {
            throw new MixedHashVersionException(
                request.Scope,
                int.Parse((string)reply[3]!, System.Globalization.CultureInfo.InvariantCulture),
                int.Parse((string)reply[4]!, System.Globalization.CultureInfo.InvariantCulture),
                request.HashVersion,
                request.KeyVersion);
        }

        if (code == 6)
        {
            throw new InvalidOperationException("Could not confirm the hash version already stored for scope '" + request.Scope + "'.");
        }

        if (code == 7)
        {
            throw new MigrationInProgressException(request.Scope);
        }

        var status = (ClaimStatus)code;
        var owner = new ChunkId((string)reply[1]!);
        DateTimeOffset? leaseUntil = status == ClaimStatus.AlreadyCommitted
            ? null
            : DateTimeOffset.FromUnixTimeMilliseconds(long.Parse((string)reply[2]!, System.Globalization.CultureInfo.InvariantCulture));
        string? leaseToken = null;
        if (status is ClaimStatus.Claimed or ClaimStatus.Renewed or ClaimStatus.TakenOver && reply.Length > 5)
        {
            var raw = (string)reply[5]!;
            leaseToken = string.IsNullOrEmpty(raw) ? null : raw;
        }

        return new ClaimResult(status, owner, leaseUntil, leaseToken);
    }

    public async ValueTask<CommitStatus> CommitAsync(CommitRequest request, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(request);
        ct.ThrowIfCancellationRequested();
        RedisRoundTrips.Note();
        await RedisKeyedMigration.ThrowIfBusyAsync(Db, _keys, request.Scope).ConfigureAwait(false);

        var owner = (request.AliasOf ?? request.Id).Value;
        var hashHex = Convert.ToHexString(request.ExactHash.Span).ToLowerInvariant();
        RedisRoundTrips.Note();
        var reply = await Db.ScriptEvaluateAsync(
            CommitScript,
            [_keys.Exact(request.Scope, request.ExactHash.Span), _keys.Owned(request.Scope, owner)],
            [request.Id.Value, request.Holder, owner, hashHex, request.LeaseToken ?? string.Empty]).ConfigureAwait(false);
        return (CommitStatus)(int)reply;
    }

    public async ValueTask<CommitResult> CommitExclusiveAsync(
        CommitRequest request,
        Func<CancellationToken, ValueTask<NearDuplicateMatch?>> decide,
        BandWrite? simHash,
        BandWrite? minHash,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(request);
        ArgumentNullException.ThrowIfNull(decide);
        ct.ThrowIfCancellationRequested();
        await RedisKeyedMigration.ThrowIfBusyAsync(Db, _keys, request.Scope).ConfigureAwait(false);

        var owner = (request.AliasOf ?? request.Id).Value;
        var hashHex = Convert.ToHexString(request.ExactHash.Span).ToLowerInvariant();
        var exact = _keys.Exact(request.Scope, request.ExactHash.Span);
        var generation = _keys.NearGeneration(request.Scope);
        var packed = PackBands(request, exact, owner, hashHex, simHash, minHash);

        for (var attempt = 0; attempt < 64; attempt++)
        {
            ct.ThrowIfCancellationRequested();
            var peek = (RedisResult[])(await Db.ScriptEvaluateAsync(
                PeekScript,
                [exact, generation],
                [request.Id.Value, request.Holder, owner, hashHex, request.LeaseToken ?? string.Empty]).ConfigureAwait(false))!;
            var code = (int)peek[0];
            if (code == 2)
            {
                return new CommitResult(CommitStatus.NotHeld);
            }

            if (code == 1)
            {
                var repaired = (int)await Db.ScriptEvaluateAsync(RepairScript, packed.Keys, packed.Args).ConfigureAwait(false);
                return new CommitResult(repaired == 1 ? CommitStatus.AlreadyCommitted : CommitStatus.NotHeld);
            }

            var seen = (string)peek[1]!;
            var winner = await decide(ct).ConfigureAwait(false);
            var args = packed.Args.ToArray();
            args[5] = seen;
            args[6] = winner is null || winner.Existing == request.Id ? string.Empty : winner.Existing.Value;
            var settled = (int)await Db.ScriptEvaluateAsync(SettleScript, packed.Keys, args).ConfigureAwait(false);
            if (settled == 4)
            {
                continue;
            }

            if (settled == 5 && winner is not null)
            {
                return new CommitResult(CommitStatus.NearDuplicate, winner.Existing, winner.Stage);
            }

            if (settled == 0)
            {
                return new CommitResult(CommitStatus.Committed);
            }

            if (settled == 1)
            {
                var repaired = (int)await Db.ScriptEvaluateAsync(RepairScript, packed.Keys, packed.Args).ConfigureAwait(false);
                return new CommitResult(repaired == 1 ? CommitStatus.AlreadyCommitted : CommitStatus.NotHeld);
            }

            return new CommitResult(CommitStatus.NotHeld);
        }

        throw new InvalidOperationException("The commit could not be settled because other commits in this scope kept changing the near duplicate index.");
    }

    public async ValueTask<bool> TryRenewLeaseAsync(RenewLeaseRequest request, DateTimeOffset now, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(request);
        ct.ThrowIfCancellationRequested();
        if (string.IsNullOrEmpty(request.LeaseToken) || request.Lease <= TimeSpan.Zero)
        {
            return false;
        }

        await RedisKeyedMigration.ThrowIfBusyAsync(Db, _keys, request.Scope).ConfigureAwait(false);
        var until = (now + request.Lease).ToUnixTimeMilliseconds();
        var reply = await Db.ScriptEvaluateAsync(
            RenewScript,
            [_keys.Exact(request.Scope, request.ExactHash.Span)],
            [request.Id.Value, request.Holder, request.LeaseToken, until]).ConfigureAwait(false);
        return (int)reply == 1;
    }

    public async ValueTask<bool> ReleaseAsync(ReleaseRequest request, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(request);
        ct.ThrowIfCancellationRequested();
        await RedisKeyedMigration.ThrowIfBusyAsync(Db, _keys, request.Scope).ConfigureAwait(false);

        var reply = await Db.ScriptEvaluateAsync(
            ReleaseScript,
            [_keys.Exact(request.Scope, request.ExactHash.Span), _keys.TextIds(request.Scope)],
            [request.Id.Value, request.Holder, request.LeaseToken ?? string.Empty]).ConfigureAwait(false);
        return (int)reply == 1;
    }

    public async ValueTask<ChunkId?> FindCommittedAsync(string scope, ReadOnlyMemory<byte> exactHash, CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        var row = await Db.HashGetAsync(_keys.Exact(scope, exactHash.Span), ["chunk", "committed"]).ConfigureAwait(false);
        return row[1] == "1" && row[0].HasValue ? new ChunkId((string)row[0]!) : null;
    }

    public async ValueTask<bool> RemoveAsync(string scope, ReadOnlyMemory<byte> exactHash, CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        await RedisKeyedMigration.ThrowIfBusyAsync(Db, _keys, scope).ConfigureAwait(false);
        var exact = _keys.Exact(scope, exactHash.Span);
        var row = await Db.HashGetAsync(exact, ["chunk", "text"]).ConfigureAwait(false);
        if (!row[0].HasValue)
        {
            return false;
        }

        var chunk = (string)row[0]!;
        var hashHex = Convert.ToHexString(exactHash.Span).ToLowerInvariant();
        var reply = await Db.ScriptEvaluateAsync(
            RemoveAnyScript,
            [exact, _keys.TextIds(scope), _keys.Owned(scope, chunk)],
            [row[1].HasValue ? (string)row[1]! : string.Empty, hashHex]).ConfigureAwait(false);
        return (int)reply == 1;
    }

    public async ValueTask<bool> RemoveOwnedAsync(string scope, ReadOnlyMemory<byte> exactHash, ChunkId owner, CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        await RedisKeyedMigration.ThrowIfBusyAsync(Db, _keys, scope).ConfigureAwait(false);
        var hashHex = Convert.ToHexString(exactHash.Span).ToLowerInvariant();
        var reply = await Db.ScriptEvaluateAsync(
            RemoveOwnedScript,
            [_keys.Exact(scope, exactHash.Span), _keys.TextIds(scope), _keys.Owned(scope, owner.Value)],
            [owner.Value, hashHex]).ConfigureAwait(false);
        return (int)reply == 1;
    }

    public async ValueTask<IReadOnlyList<byte[]>> ListOwnedHashesAsync(string scope, ChunkId owner, CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        var members = await Db.SetMembersAsync(_keys.Owned(scope, owner.Value)).ConfigureAwait(false);
        var hashes = new List<byte[]>(members.Length);
        foreach (var member in members)
        {
            if (member.HasValue)
            {
                hashes.Add(Convert.FromHexString((string)member!));
            }
        }

        return hashes;
    }

    public async ValueTask<byte[]?> FindHashByTextIdAsync(string scope, ChunkId textId, CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        var hex = await Db.HashGetAsync(_keys.TextIds(scope), textId.Value).ConfigureAwait(false);
        return hex.HasValue ? Convert.FromHexString((string)hex!) : null;
    }

    public async ValueTask<IReadOnlyList<ExpiredClaim>> ListExpiredClaimsAsync(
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

        var nowMs = now.ToUnixTimeMilliseconds();
        var pattern = scope is null ? _keys.AnyExact : _keys.ExactPattern(scope);
        var found = new List<ExpiredClaim>();
        foreach (var endpoint in _redis.GetEndPoints())
        {
            var server = _redis.GetServer(endpoint);
            if (!server.IsConnected || server.IsReplica)
            {
                continue;
            }

            await foreach (var key in server.KeysAsync(_database, pattern, pageSize: 250).WithCancellation(ct).ConfigureAwait(false))
            {
                if (!TryParseExact(key, scope, out var rowScope, out var hash))
                {
                    continue;
                }

                var fields = await Db.HashGetAsync(key, ["chunk", "committed", "holder", "lease", "token"]).ConfigureAwait(false);
                if (!fields[0].HasValue || fields[1] == "1")
                {
                    continue;
                }

                if (!long.TryParse((string?)fields[3], System.Globalization.NumberStyles.Integer, System.Globalization.CultureInfo.InvariantCulture, out var leaseMs)
                    || leaseMs > nowMs)
                {
                    continue;
                }

                found.Add(new ExpiredClaim(
                    rowScope,
                    new ChunkId((string)fields[0]!),
                    hash,
                    fields[2].HasValue ? (string)fields[2]! : string.Empty,
                    fields[4].HasValue ? (string)fields[4]! : string.Empty,
                    DateTimeOffset.FromUnixTimeMilliseconds(leaseMs)));
            }
        }

        return found
            .OrderBy(c => c.Scope, StringComparer.Ordinal)
            .ThenBy(c => c.Id.Value, StringComparer.Ordinal)
            .Take(take)
            .ToList();
    }

    public async ValueTask<bool> RemoveExpiredClaimAsync(ExpiredClaim claim, DateTimeOffset now, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(claim);
        ct.ThrowIfCancellationRequested();
        await RedisKeyedMigration.ThrowIfBusyAsync(Db, _keys, claim.Scope).ConfigureAwait(false);
        var reply = await Db.ScriptEvaluateAsync(
            RemoveExpiredScript,
            [_keys.Exact(claim.Scope, claim.ExactHash), _keys.TextIds(claim.Scope)],
            [claim.Id.Value, claim.Holder, claim.LeaseToken ?? string.Empty, now.ToUnixTimeMilliseconds()]).ConfigureAwait(false);
        return (int)reply == 1;
    }

    private bool TryParseExact(RedisKey key, string? scopeFilter, out string scope, out byte[] hash)
    {
        var text = (string)key!;
        var marker = _keys.Prefix + ":{";
        scope = string.Empty;
        hash = Array.Empty<byte>();
        if (!text.StartsWith(marker, StringComparison.Ordinal))
        {
            return false;
        }

        var rest = text[marker.Length..];
        var split = rest.IndexOf("}:x:", StringComparison.Ordinal);
        if (split < 0)
        {
            return false;
        }

        scope = UnescapeTag(rest[..split]);
        if (scopeFilter is not null && !string.Equals(scope, scopeFilter, StringComparison.Ordinal))
        {
            return false;
        }

        try
        {
            hash = Convert.FromHexString(rest[(split + 4)..]);
        }
        catch (FormatException)
        {
            return false;
        }

        return hash.Length == 32;
    }

    private static string UnescapeTag(string tag)
    {
        if (tag.IndexOf('%') < 0)
        {
            return tag;
        }

        var text = new StringBuilder(tag.Length);
        for (var i = 0; i < tag.Length; i++)
        {
            if (tag[i] == '%' && i + 2 < tag.Length)
            {
                var hex = tag.Substring(i + 1, 2);
                if (hex.Equals("25", StringComparison.OrdinalIgnoreCase))
                {
                    text.Append('%');
                    i += 2;
                    continue;
                }

                if (hex.Equals("7B", StringComparison.OrdinalIgnoreCase))
                {
                    text.Append('{');
                    i += 2;
                    continue;
                }

                if (hex.Equals("7D", StringComparison.OrdinalIgnoreCase))
                {
                    text.Append('}');
                    i += 2;
                    continue;
                }
            }

            text.Append(tag[i]);
        }

        return text.ToString();
    }

    public async ValueTask PutAsync(
        string scope, BandKind kind, string id, byte[] payload, IReadOnlyList<BandKey> keys, CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        await RedisKeyedMigration.ThrowIfBusyAsync(Db, _keys, scope).ConfigureAwait(false);
        var all = new RedisKey[keys.Count + 2];
        all[0] = _keys.Entry(scope, kind, id);
        for (var i = 0; i < keys.Count; i++)
        {
            all[i + 1] = _keys.Band(scope, kind, keys[i]);
        }

        all[^1] = _keys.NearGeneration(scope);
        await Db.ScriptEvaluateAsync(PutScript, all, [payload, id]).ConfigureAwait(false);
    }

    public async ValueTask<bool> DeleteAsync(
        string scope, BandKind kind, string id, IReadOnlyList<BandKey> keys, CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        await RedisKeyedMigration.ThrowIfBusyAsync(Db, _keys, scope).ConfigureAwait(false);
        var all = new RedisKey[keys.Count + 2];
        all[0] = _keys.Entry(scope, kind, id);
        for (var i = 0; i < keys.Count; i++)
        {
            all[i + 1] = _keys.Band(scope, kind, keys[i]);
        }

        all[^1] = _keys.NearGeneration(scope);
        var removed = await Db.ScriptEvaluateAsync(DeleteScript, all, [id]).ConfigureAwait(false);
        return (int)removed > 0;
    }

    public async ValueTask<byte[]?> GetAsync(string scope, BandKind kind, string id, CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        var value = await Db.StringGetAsync(_keys.Entry(scope, kind, id)).ConfigureAwait(false);
        return value.HasValue ? (byte[])value! : null;
    }

    public async ValueTask<IReadOnlyList<BandEntry>> QueryAsync(
        string scope, BandKind kind, IReadOnlyList<BandKey> keys, CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        if (keys.Count == 0)
        {
            return [];
        }

        var db = Db;
        var sets = keys.Select(k => _keys.Band(scope, kind, k)).ToArray();
        RedisRoundTrips.Note();
        var ids = await db.SetCombineAsync(SetOperation.Union, sets).ConfigureAwait(false);
        if (ids.Length == 0)
        {
            return [];
        }

        var names = ids.Select(i => (string)i!).ToArray();
        RedisRoundTrips.Note();
        var payloads = await db.StringGetAsync(names.Select(n => _keys.Entry(scope, kind, n)).ToArray()).ConfigureAwait(false);

        var found = new List<BandEntry>(names.Length);
        for (var i = 0; i < names.Length; i++)
        {
            // an id can linger in a band set after its entry was deleted, it is skipped here
            if (payloads[i].HasValue)
            {
                found.Add(new BandEntry(names[i], (byte[])payloads[i]!));
            }
        }

        return found;
    }

    private (RedisKey[] Keys, RedisValue[] Args) PackBands(
        CommitRequest request, RedisKey exact, string owner, string hashHex, BandWrite? simHash, BandWrite? minHash)
    {
        var scope = request.Scope;
        var keys = new List<RedisKey>
        {
            exact,
            _keys.Owned(scope, owner),
            _keys.TextIds(scope),
            _keys.NearGeneration(scope),
        };

        var simIndex = 0;
        var simCount = 0;
        string simId = string.Empty;
        byte[] simPayload = [];
        if (simHash is { } sim)
        {
            simIndex = keys.Count + 1;
            simCount = sim.Keys.Count;
            simId = sim.Id;
            simPayload = sim.Payload;
            keys.Add(_keys.Entry(scope, BandKind.SimHash, sim.Id));
            foreach (var key in sim.Keys)
            {
                keys.Add(_keys.Band(scope, BandKind.SimHash, key));
            }
        }

        var minIndex = 0;
        var minCount = 0;
        string minId = string.Empty;
        byte[] minPayload = [];
        if (minHash is { } min)
        {
            minIndex = keys.Count + 1;
            minCount = min.Keys.Count;
            minId = min.Id;
            minPayload = min.Payload;
            keys.Add(_keys.Entry(scope, BandKind.MinHash, min.Id));
            foreach (var key in min.Keys)
            {
                keys.Add(_keys.Band(scope, BandKind.MinHash, key));
            }
        }

        // Index 5 is the generation that was read, and index 6 is the winner id. Both are filled in per attempt.
        RedisValue[] args =
        [
            request.Id.Value,
            request.Holder,
            owner,
            hashHex,
            request.LeaseToken ?? string.Empty,
            "0",
            string.Empty,
            simId,
            simPayload,
            minId,
            minPayload,
            simCount,
            minCount,
            simIndex,
            minIndex,
        ];
        return (keys.ToArray(), args);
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
}
