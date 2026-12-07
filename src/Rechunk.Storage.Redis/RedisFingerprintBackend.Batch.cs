using System.Globalization;
using StackExchange.Redis;

namespace Rechunk.Storage.Redis;

public sealed partial class RedisFingerprintBackend
{
    // One script stays small, and a test can set a shorter chunk to fail between scripts.
    internal const int DefaultRowsPerChunk = 32;

    // A band lookup packs key lists until the next list would pass this. One list is never split,
    // so its member order stays the order a single lookup gets from SUNION.
    internal const int DefaultBandKeysPerChunk = 128;

    internal int RowsPerChunk { get; set; } = DefaultRowsPerChunk;

    internal int BandKeysPerChunk { get; set; } = DefaultBandKeysPerChunk;

    // Tests throw from here once some chunks are written and before the next chunk is sent.
    internal Action<int>? StopBatchAfter { get; set; }

    // Same reply codes as ClaimScript. The body of claim_one has to stay in step with that script.
    // One scope per script: the scope is the hash tag, so every key is on one cluster slot.
    // Redis runs the script without another command in the middle. Each row is still decided on its
    // own, in order, with the lease and the token passed in for that row.
    //
    // Redis has no rollback. A row that returns a refusal is not written, and the rows after it in
    // this script are not started, but every row that already wrote stays written. That is the same
    // shape as calling the single method in a loop: the calls that returned have already landed.
    // It is not a transaction. Nothing undoes a row, and a reply that never comes back does not undo
    // one either. A retry reads the row that is there and ends on the same result.
    private const string ClaimBatchScript = """
        local now = ARGV[1]
        local pattern = ARGV[2]
        local n = tonumber(ARGV[3])
        local scopeKey = KEYS[1]
        local textKey = KEYS[2]
        local stride = 7
        local origin = 3
        local flat = {}
        local count = 0

        local function push(code, owner, lease, hv, kv, token)
          count = count + 1
          flat[#flat + 1] = code or ''
          flat[#flat + 1] = owner or ''
          flat[#flat + 1] = lease or '0'
          flat[#flat + 1] = hv or ''
          flat[#flat + 1] = kv or ''
          flat[#flat + 1] = token or ''
        end

        local function finish(stopped, code, a, b)
          local head = { stopped and '0' or '1', code or '', a or '', b or '', tostring(count) }
          for i = 1, #flat do
            head[#head + 1] = flat[i]
          end
          return head
        end

        local function text(value, fallback)
          if value and value ~= '' then
            return tostring(value)
          end
          return fallback
        end

        local function deny(code, a, b)
          return false, tostring(code), text(a, ''), text(b, '')
        end

        local function allow(code, owner, lease, hv, kv, token)
          return true, tostring(code), owner or '', tostring(lease), tostring(hv), tostring(kv), token or ''
        end

        if redis.call('HGET', scopeKey, 'migrating') == '1' then
          return finish(true, '7', '', '')
        end

        local function claimOne(i)
          local at = origin + (i - 1) * stride
          local id = ARGV[at + 1]
          local holder = ARGV[at + 2]
          local untilMs = ARGV[at + 3]
          local hv = ARGV[at + 4]
          local kv = ARGV[at + 5]
          local hashHex = ARGV[at + 6]
          local fresh = ARGV[at + 7]
          local exact = KEYS[2 + i]

          local ver = redis.call('HMGET', scopeKey, 'hv', 'kv')
          if ver[1] then
            if ver[1] ~= hv or ver[2] ~= kv then
              return deny(5, ver[1], ver[2])
            end
          else
            local exists = redis.call('EXISTS', exact)
            if exists == 1 then
              local rowv = redis.call('HMGET', exact, 'hv', 'kv')
              local sh = rowv[1] or '1'
              local sk = rowv[2] or '0'
              if sh ~= hv or sk ~= kv then
                return deny(5, sh, sk)
              end
              redis.call('HSET', scopeKey, 'hv', sh, 'kv', sk)
            else
              local cursor = '0'
              local other = nil
              local steps = 0
              repeat
                local scan = redis.call('SCAN', cursor, 'MATCH', pattern, 'COUNT', 200)
                cursor = scan[1]
                local batch = scan[2]
                for j = 1, #batch do
                  other = batch[j]
                  break
                end
                steps = steps + 1
              until other or cursor == '0' or steps > 10000
              if not other and cursor ~= '0' then
                return deny(6, '', '')
              end
              if other then
                local oh = redis.call('HGET', other, 'hv') or '1'
                local okv = redis.call('HGET', other, 'kv') or '0'
                if oh ~= hv or okv ~= kv then
                  return deny(5, oh, okv)
                end
                redis.call('HSET', scopeKey, 'hv', oh, 'kv', okv)
              else
                redis.call('HSET', scopeKey, 'hv', hv, 'kv', kv)
              end
            end
          end

          local row = redis.call('HMGET', exact, 'chunk', 'committed', 'holder', 'lease', 'text', 'token')
          if not row[1] then
            redis.call('HSET', exact, 'chunk', id, 'committed', '0', 'holder', holder, 'lease', untilMs, 'hv', hv, 'kv', kv, 'text', id, 'token', fresh)
            redis.call('HSET', textKey, id, hashHex)
            return allow(0, id, untilMs, hv, kv, fresh)
          end

          local rh = redis.call('HGET', exact, 'hv') or '1'
          local rk = redis.call('HGET', exact, 'kv') or '0'
          if rh ~= hv or rk ~= kv then
            return deny(5, rh, rk)
          end
          if row[2] == '1' then
            return allow(3, row[1], '0', hv, kv, '')
          end
          if row[3] == holder and row[1] == id then
            local token = row[6]
            if not token or token == '' then
              token = fresh
            end
            redis.call('HSET', exact, 'lease', untilMs, 'token', token)
            redis.call('HSET', textKey, id, hashHex)
            return allow(1, id, untilMs, hv, kv, token)
          end
          if tonumber(row[4]) <= tonumber(now) then
            if row[5] and row[5] ~= '' and row[5] ~= id then
              redis.call('HDEL', textKey, row[5])
            end
            redis.call('HSET', exact, 'chunk', id, 'holder', holder, 'lease', untilMs, 'hv', hv, 'kv', kv, 'text', id, 'token', fresh)
            redis.call('HSET', textKey, id, hashHex)
            return allow(2, id, untilMs, hv, kv, fresh)
          end
          return allow(4, row[1], row[4], hv, kv, '')
        end

        for i = 1, n do
          local ok, a, b, c, d, e, f = claimOne(i)
          if not ok then
            return finish(true, a, b, c)
          end
          push(a, b, c, d, e, f)
        end
        return finish(false, '', '', '')
        """;

    // Same reply codes as CommitScript. The row body has to stay in step with that script.
    // The migration flag is read inside the script, so a chunk is one round trip. A scope that is
    // mid migration writes nothing in that chunk.
    private const string CommitBatchScript = """
        local n = tonumber(ARGV[1])
        local scopeKey = KEYS[1]
        local stride = 5
        local flat = {}
        local count = 0

        local function finish(stopped, code)
          local head = { stopped and '0' or '1', code or '', tostring(count) }
          for i = 1, #flat do
            head[#head + 1] = flat[i]
          end
          return head
        end

        if redis.call('HGET', scopeKey, 'migrating') == '1' then
          return finish(true, '7')
        end

        for i = 1, n do
          local at = 1 + (i - 1) * stride
          local id = ARGV[at + 1]
          local holder = ARGV[at + 2]
          local owner = ARGV[at + 3]
          local hashHex = ARGV[at + 4]
          local token = ARGV[at + 5]
          local exact = KEYS[2 + (i - 1) * 2]
          local owned = KEYS[3 + (i - 1) * 2]
          local row = redis.call('HMGET', exact, 'chunk', 'committed', 'holder', 'token')
          local status = '2'
          if not row[1] then
            status = '2'
          elseif row[2] == '1' then
            if row[1] == owner then
              redis.call('SADD', owned, hashHex)
              status = '1'
            else
              status = '2'
            end
          elseif row[3] == holder and row[1] == id then
            if token ~= '' and (row[4] or '') ~= token then
              status = '2'
            else
              redis.call('HSET', exact, 'chunk', owner, 'committed', '1', 'holder', '', 'lease', '0', 'token', '')
              redis.call('SADD', owned, hashHex)
              status = '0'
            end
          end
          count = count + 1
          flat[#flat + 1] = status
        end
        return finish(false, '')
        """;

    // One SUNION per key list, in the same key order as a single lookup. The ids come back here.
    // The payloads are a second call: a script may only touch the keys it was given, and the entry
    // keys are not known until the sets have been read.
    private const string QueryBatchScript = """
        local sets = tonumber(ARGV[1])
        local out = { tostring(sets) }
        local cursor = 1
        local arg = 2
        for s = 1, sets do
          local count = tonumber(ARGV[arg])
          arg = arg + 1
          local ids
          if count == 0 then
            ids = {}
          else
            local slice = {}
            for k = 1, count do
              slice[k] = KEYS[cursor]
              cursor = cursor + 1
            end
            ids = redis.call('SUNION', unpack(slice, 1, count))
          end
          out[#out + 1] = tostring(#ids)
          for j = 1, #ids do
            out[#out + 1] = ids[j]
          end
        end
        return out
        """;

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
        var chunk = ChunkSize(RowsPerChunk);
        while (index < requests.Count)
        {
            ct.ThrowIfCancellationRequested();
            ThrowIfStopped(completed.Count, completed);

            var scope = (string?)null;
            var end = index;
            Exception? blocked = null;
            while (end < requests.Count && end - index < chunk)
            {
                var request = requests[end];
                if (request is null)
                {
                    blocked = new ArgumentNullException(nameof(requests));
                    break;
                }

                if (scope is null)
                {
                    scope = request.Scope;
                }
                else if (!string.Equals(scope, request.Scope, StringComparison.Ordinal))
                {
                    break;
                }

                try
                {
                    request.CheckVersions();
                }
                catch (Exception ex) when (ex is not OperationCanceledException)
                {
                    blocked = ex;
                    break;
                }

                end++;
            }

            if (end == index)
            {
                throw new BatchFailedException<ClaimResult>(completed.ToArray(), blocked!);
            }

            ClaimSlice slice;
            try
            {
                slice = await ClaimSliceAsync(requests, index, end, now).ConfigureAwait(false);
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                // The script may have landed and the reply may not have come back. The rows already
                // in `completed` are the chunks whose replies did come back. A retry reads each row.
                throw new BatchFailedException<ClaimResult>(completed.ToArray(), ex);
            }

            completed.AddRange(slice.Rows);
            if (slice.Error is not null)
            {
                throw new BatchFailedException<ClaimResult>(completed.ToArray(), slice.Error);
            }

            if (blocked is not null)
            {
                throw new BatchFailedException<ClaimResult>(completed.ToArray(), blocked);
            }

            index = end;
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
        var chunk = ChunkSize(RowsPerChunk);
        while (index < requests.Count)
        {
            ct.ThrowIfCancellationRequested();
            ThrowIfStopped(completed.Count, completed);

            var end = index;
            Exception? blocked = null;
            string? scope = null;
            while (end < requests.Count && end - index < chunk)
            {
                var request = requests[end];
                if (request is null)
                {
                    blocked = new ArgumentNullException(nameof(requests));
                    break;
                }

                if (scope is null)
                {
                    scope = request.Scope;
                }
                else if (!string.Equals(scope, request.Scope, StringComparison.Ordinal))
                {
                    break;
                }

                end++;
            }

            if (end == index)
            {
                throw new BatchFailedException<CommitStatus>(completed.ToArray(), blocked!);
            }

            CommitSlice slice;
            try
            {
                slice = await CommitSliceAsync(requests, index, end).ConfigureAwait(false);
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

            if (blocked is not null)
            {
                throw new BatchFailedException<CommitStatus>(completed.ToArray(), blocked);
            }

            index = end;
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

            await ReadBandChunkAsync(scope, kind, keySets, sets, pages).ConfigureAwait(false);
        }

        return pages;
    }

    private async Task<ClaimSlice> ClaimSliceAsync(
        IReadOnlyList<ClaimRequest> requests, int start, int end, DateTimeOffset now)
    {
        var count = end - start;
        var scope = requests[start].Scope;
        var keys = new RedisKey[2 + count];
        keys[0] = _keys.ScopeVersion(scope);
        keys[1] = _keys.TextIds(scope);
        var args = new RedisValue[3 + (count * 7)];
        var nowMs = now.ToUnixTimeMilliseconds();
        args[0] = nowMs;
        args[1] = _keys.ExactPattern(scope);
        args[2] = count;
        for (var i = 0; i < count; i++)
        {
            var request = requests[start + i];
            var until = (now + request.Lease).ToUnixTimeMilliseconds();
            var hashHex = Convert.ToHexString(request.ExactHash.Span).ToLowerInvariant();
            keys[2 + i] = _keys.Exact(scope, request.ExactHash.Span);
            var at = 3 + (i * 7);
            args[at] = request.Id.Value;
            args[at + 1] = request.Holder;
            args[at + 2] = until;
            args[at + 3] = request.HashVersion.ToString(CultureInfo.InvariantCulture);
            args[at + 4] = request.KeyVersion.ToString(CultureInfo.InvariantCulture);
            args[at + 5] = hashHex;
            args[at + 6] = LeaseTokens.New();
        }

        var reply = AsArray(await EvalAsync(ClaimBatchScript, keys, args).ConfigureAwait(false));
        return ReadClaimSlice(reply, requests, start, scope);
    }

    private ClaimSlice ReadClaimSlice(RedisResult[] reply, IReadOnlyList<ClaimRequest> requests, int start, string scope)
    {
        if (reply.Length < 5)
        {
            throw new InvalidOperationException("Redis returned an unexpected claim batch reply.");
        }

        var stopped = Text(reply[0]) == "0";
        var errorCode = Text(reply[1]);
        var detailA = Text(reply[2]);
        var detailB = Text(reply[3]);
        var count = ParseInt(reply[4]);
        if (reply.Length < 5 + (count * 6))
        {
            throw new InvalidOperationException("Redis returned an unexpected claim batch reply.");
        }

        var rows = new List<ClaimResult>(count);
        for (var i = 0; i < count; i++)
        {
            var at = 5 + (i * 6);
            rows.Add(ReadClaim(reply, at));
        }

        Exception? error = null;
        if (stopped)
        {
            var failed = requests[start + count];
            error = errorCode switch
            {
                "5" => new MixedHashVersionException(scope, ParseIntText(detailA), ParseIntText(detailB), failed.HashVersion, failed.KeyVersion),
                "6" => new InvalidOperationException("Could not confirm the hash version already stored for scope '" + scope + "'."),
                "7" => new MigrationInProgressException(scope),
                _ => new InvalidOperationException("Redis returned an unexpected claim batch reply."),
            };
        }

        return new ClaimSlice(rows, error);
    }

    private static ClaimResult ReadClaim(RedisResult[] reply, int at)
    {
        var status = (ClaimStatus)ParseInt(reply[at]);
        var owner = new ChunkId(Text(reply[at + 1]));
        DateTimeOffset? leaseUntil = status == ClaimStatus.AlreadyCommitted
            ? null
            : DateTimeOffset.FromUnixTimeMilliseconds(long.Parse(Text(reply[at + 2]), CultureInfo.InvariantCulture));
        string? leaseToken = null;
        if (status is ClaimStatus.Claimed or ClaimStatus.Renewed or ClaimStatus.TakenOver)
        {
            var raw = Text(reply[at + 5]);
            leaseToken = string.IsNullOrEmpty(raw) ? null : raw;
        }

        return new ClaimResult(status, owner, leaseUntil, leaseToken);
    }

    private async Task<CommitSlice> CommitSliceAsync(IReadOnlyList<CommitRequest> requests, int start, int end)
    {
        var count = end - start;
        var scope = requests[start].Scope;
        var keys = new RedisKey[1 + (count * 2)];
        keys[0] = _keys.ScopeVersion(scope);
        var args = new RedisValue[1 + (count * 5)];
        args[0] = count;
        for (var i = 0; i < count; i++)
        {
            var request = requests[start + i];
            var owner = (request.AliasOf ?? request.Id).Value;
            var hashHex = Convert.ToHexString(request.ExactHash.Span).ToLowerInvariant();
            keys[1 + (i * 2)] = _keys.Exact(scope, request.ExactHash.Span);
            keys[2 + (i * 2)] = _keys.Owned(scope, owner);
            var at = 1 + (i * 5);
            args[at] = request.Id.Value;
            args[at + 1] = request.Holder;
            args[at + 2] = owner;
            args[at + 3] = hashHex;
            args[at + 4] = request.LeaseToken ?? string.Empty;
        }

        var reply = AsArray(await EvalAsync(CommitBatchScript, keys, args).ConfigureAwait(false));
        if (reply.Length < 3)
        {
            throw new InvalidOperationException("Redis returned an unexpected commit batch reply.");
        }

        var stopped = Text(reply[0]) == "0";
        var errorCode = Text(reply[1]);
        var countBack = ParseInt(reply[2]);
        if (reply.Length < 3 + countBack)
        {
            throw new InvalidOperationException("Redis returned an unexpected commit batch reply.");
        }

        var rows = new List<CommitStatus>(countBack);
        for (var i = 0; i < countBack; i++)
        {
            rows.Add((CommitStatus)ParseInt(reply[3 + i]));
        }

        Exception? error = null;
        if (stopped)
        {
            error = errorCode == "7"
                ? new MigrationInProgressException(scope)
                : new InvalidOperationException("Redis returned an unexpected commit batch reply.");
        }

        return new CommitSlice(rows, error);
    }

    private async Task ReadBandChunkAsync(
        string scope,
        BandKind kind,
        IReadOnlyList<IReadOnlyList<BandKey>> keySets,
        List<int> sets,
        List<BandEntry>[] pages)
    {
        var keyCount = 0;
        foreach (var set in sets)
        {
            keyCount += keySets[set].Count;
        }

        var keys = new RedisKey[keyCount];
        var args = new RedisValue[1 + sets.Count];
        args[0] = sets.Count;
        var cursor = 0;
        for (var s = 0; s < sets.Count; s++)
        {
            var list = keySets[sets[s]];
            args[1 + s] = list.Count;
            for (var k = 0; k < list.Count; k++)
            {
                keys[cursor++] = _keys.Band(scope, kind, list[k]);
            }
        }

        var reply = AsArray(await EvalAsync(QueryBatchScript, keys, args).ConfigureAwait(false));
        if (reply.Length < 1)
        {
            throw new InvalidOperationException("Redis returned an unexpected band batch reply.");
        }

        var reported = ParseInt(reply[0]);
        if (reported != sets.Count)
        {
            throw new InvalidOperationException("Redis returned an unexpected band batch reply.");
        }

        var idLists = new List<string>[sets.Count];
        var unique = new List<string>();
        var seen = new HashSet<string>(StringComparer.Ordinal);
        var position = 1;
        for (var s = 0; s < sets.Count; s++)
        {
            if (position >= reply.Length)
            {
                throw new InvalidOperationException("Redis returned an unexpected band batch reply.");
            }

            var count = ParseInt(reply[position++]);
            var ids = new List<string>(count);
            for (var n = 0; n < count; n++)
            {
                if (position >= reply.Length)
                {
                    throw new InvalidOperationException("Redis returned an unexpected band batch reply.");
                }

                var id = Text(reply[position++]);
                ids.Add(id);
                if (seen.Add(id))
                {
                    unique.Add(id);
                }
            }

            idLists[s] = ids;
        }

        var payloads = new Dictionary<string, byte[]>(unique.Count, StringComparer.Ordinal);
        if (unique.Count > 0)
        {
            RedisRoundTrips.Note();
            var values = await Db.StringGetAsync(unique.Select(id => _keys.Entry(scope, kind, id)).ToArray()).ConfigureAwait(false);
            for (var i = 0; i < unique.Count; i++)
            {
                if (values[i].HasValue)
                {
                    payloads[unique[i]] = (byte[])values[i]!;
                }
            }
        }

        for (var s = 0; s < sets.Count; s++)
        {
            var page = pages[sets[s]];
            foreach (var id in idLists[s])
            {
                if (payloads.TryGetValue(id, out var payload))
                {
                    page.Add(new BandEntry(id, payload));
                }
            }
        }
    }

    private Task<RedisResult> EvalAsync(string script, RedisKey[] keys, RedisValue[] args)
    {
        RedisRoundTrips.Note();
        return Db.ScriptEvaluateAsync(script, keys, args);
    }

    private void ThrowIfStopped<T>(int done, List<T> completed)
    {
        try
        {
            StopBatchAfter?.Invoke(done);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            throw new BatchFailedException<T>(completed.ToArray(), ex);
        }
    }

    private static int ChunkSize(int configured) => configured < 1 ? 1 : configured;

    private static RedisResult[] AsArray(RedisResult result)
    {
        if (result.IsNull)
        {
            throw new InvalidOperationException("Redis returned an unexpected batch reply.");
        }

        return (RedisResult[])result!;
    }

    private static string Text(RedisResult value) => value.IsNull ? string.Empty : (string)value!;

    private static int ParseInt(RedisResult value) => ParseIntText(Text(value));

    private static int ParseIntText(string value) => int.Parse(value, CultureInfo.InvariantCulture);

    private readonly struct ClaimSlice(List<ClaimResult> rows, Exception? error)
    {
        public List<ClaimResult> Rows { get; } = rows;

        public Exception? Error { get; } = error;
    }

    private readonly struct CommitSlice(List<CommitStatus> rows, Exception? error)
    {
        public List<CommitStatus> Rows { get; } = rows;

        public Exception? Error { get; } = error;
    }
}
