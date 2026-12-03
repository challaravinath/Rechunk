using System.Text.Json;
using StackExchange.Redis;

namespace Rechunk.Storage.Redis;

/// <summary>
/// Erasure plans in Redis. Keys for one scope share a hash tag. The value a subject id was made from is not stored.
/// </summary>
public sealed class RedisErasurePlanStore : IErasurePlanStore
{
    private const string CreateScript = """
        local current = redis.call('HGET', KEYS[3], ARGV[3])
        if current then
          return current
        end
        redis.call('SET', KEYS[1], ARGV[1])
        redis.call('SADD', KEYS[2], ARGV[2])
        redis.call('HSET', KEYS[3], ARGV[3], ARGV[2])
        return ARGV[2]
        """;

    private const string SaveScript = """
        redis.call('SET', KEYS[1], ARGV[1])
        if ARGV[4] == '1' then
          redis.call('SADD', KEYS[2], ARGV[2])
          redis.call('HSET', KEYS[3], ARGV[3], ARGV[2])
        else
          redis.call('SREM', KEYS[2], ARGV[2])
          redis.call('HDEL', KEYS[3], ARGV[3])
        end
        return 1
        """;

    private readonly IConnectionMultiplexer _redis;
    private readonly int _database;
    private readonly RedisKeys _keys;

    public RedisErasurePlanStore(IConnectionMultiplexer redis, RedisStorageOptions? options = null)
    {
        _redis = redis ?? throw new ArgumentNullException(nameof(redis));
        options ??= new RedisStorageOptions();
        _database = options.Database;
        _keys = new RedisKeys(options.KeyPrefix);
    }

    private IDatabase Db => _redis.GetDatabase(_database);

    public async ValueTask<ErasurePlan> CreateAsync(ErasurePlan plan, CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        var stored = await Db.ScriptEvaluateAsync(
            CreateScript,
            new RedisKey[] { _keys.ErasurePlan(plan.Scope, plan.Id), _keys.ErasureOpen(plan.Scope), _keys.ErasureSelectors(plan.Scope) },
            new RedisValue[] { JsonSerializer.Serialize(PlanDto.From(plan)), plan.Id, plan.Selector }).ConfigureAwait(false);
        var id = (string?)stored;
        if (!string.Equals(id, plan.Id, StringComparison.Ordinal))
        {
            var existing = await GetAsync(plan.Scope, id ?? string.Empty, ct).ConfigureAwait(false);
            if (existing is { IsComplete: false })
            {
                return existing;
            }
        }

        if (!plan.IsComplete)
        {
            await Db.SetAddAsync(_keys.ErasureOpenAll, Member(plan.Scope, plan.Id)).ConfigureAwait(false);
        }

        return plan;
    }

    public async ValueTask SaveAsync(ErasurePlan plan, CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        await Db.ScriptEvaluateAsync(
            SaveScript,
            new RedisKey[] { _keys.ErasurePlan(plan.Scope, plan.Id), _keys.ErasureOpen(plan.Scope), _keys.ErasureSelectors(plan.Scope) },
            new RedisValue[] { JsonSerializer.Serialize(PlanDto.From(plan)), plan.Id, plan.Selector, plan.IsComplete ? "0" : "1" }).ConfigureAwait(false);
        if (plan.IsComplete)
        {
            await Db.SetRemoveAsync(_keys.ErasureOpenAll, Member(plan.Scope, plan.Id)).ConfigureAwait(false);
        }
        else
        {
            await Db.SetAddAsync(_keys.ErasureOpenAll, Member(plan.Scope, plan.Id)).ConfigureAwait(false);
        }
    }

    public async ValueTask<ErasurePlan?> GetAsync(string scope, string planId, CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        var json = await Db.StringGetAsync(_keys.ErasurePlan(scope, planId)).ConfigureAwait(false);
        return json.HasValue ? JsonSerializer.Deserialize<PlanDto>((string)json!)?.ToPlan() : null;
    }

    public async ValueTask<ErasurePlan?> FindIncompleteAsync(string scope, string selector, CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        var id = await Db.HashGetAsync(_keys.ErasureSelectors(scope), selector).ConfigureAwait(false);
        if (!id.HasValue)
        {
            return null;
        }

        var plan = await GetAsync(scope, id!, ct).ConfigureAwait(false);
        return plan is { IsComplete: false } ? plan : null;
    }

    public async ValueTask<IReadOnlyList<ErasurePlan>> ListIncompleteAsync(string? scope, CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        var list = new List<ErasurePlan>();
        if (scope is null)
        {
            foreach (var member in await Db.SetMembersAsync(_keys.ErasureOpenAll).ConfigureAwait(false))
            {
                var text = (string?)member;
                if (text is null)
                {
                    continue;
                }

                var split = text.IndexOf('\n');
                if (split <= 0)
                {
                    continue;
                }

                var plan = await GetAsync(text[..split], text[(split + 1)..], ct).ConfigureAwait(false);
                if (plan is { IsComplete: false })
                {
                    list.Add(plan);
                }
            }
        }
        else
        {
            foreach (var id in await Db.SetMembersAsync(_keys.ErasureOpen(scope)).ConfigureAwait(false))
            {
                var plan = await GetAsync(scope, id!, ct).ConfigureAwait(false);
                if (plan is { IsComplete: false })
                {
                    list.Add(plan);
                }
            }
        }

        list.Sort((a, b) =>
        {
            var byTime = a.CreatedAt.CompareTo(b.CreatedAt);
            return byTime != 0 ? byTime : string.CompareOrdinal(a.Id, b.Id);
        });
        return list;
    }

    public async ValueTask<bool> IsChunkFrozenAsync(string scope, string chunkId, CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        foreach (var plan in await OpenAsync(scope, ct).ConfigureAwait(false))
        {
            if (plan.Chunks.Any(c => string.Equals(c.Id, chunkId, StringComparison.Ordinal)))
            {
                return true;
            }
        }

        return false;
    }

    public async ValueTask<bool> IsDocumentFrozenAsync(string scope, string documentId, CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        foreach (var plan in await OpenAsync(scope, ct).ConfigureAwait(false))
        {
            if (plan.DocumentsToClear.Any(d => string.Equals(d.Id, documentId, StringComparison.Ordinal)))
            {
                return true;
            }
        }

        return false;
    }

    public async ValueTask<bool> IsSubjectFrozenAsync(string scope, string subjectId, CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        if (string.IsNullOrEmpty(subjectId))
        {
            return false;
        }

        foreach (var plan in await OpenAsync(scope, ct).ConfigureAwait(false))
        {
            if (string.Equals(plan.SubjectId, subjectId, StringComparison.Ordinal))
            {
                return true;
            }
        }

        return false;
    }

    private async ValueTask<List<ErasurePlan>> OpenAsync(string scope, CancellationToken ct)
    {
        var list = new List<ErasurePlan>();
        foreach (var id in await Db.SetMembersAsync(_keys.ErasureOpen(scope)).ConfigureAwait(false))
        {
            var plan = await GetAsync(scope, id!, ct).ConfigureAwait(false);
            if (plan is { IsComplete: false })
            {
                list.Add(plan);
            }
        }

        return list;
    }

    private static string Member(string scope, string planId) => scope + "\n" + planId;

    private sealed class PlanDto
    {
        public string Id { get; set; } = string.Empty;

        public string Scope { get; set; } = string.Empty;

        public int Kind { get; set; }

        public string Selector { get; set; } = string.Empty;

        public string? DocumentId { get; set; }

        public string? Source { get; set; }

        public string? SubjectKind { get; set; }

        public string? SubjectId { get; set; }

        public string Reason { get; set; } = string.Empty;

        public string RequestedBy { get; set; } = string.Empty;

        public int Status { get; set; }

        public long CreatedAt { get; set; }

        public long UpdatedAt { get; set; }

        public int BatchSize { get; set; }

        public List<ChunkDto> Chunks { get; set; } = new();

        public List<DocDto> Documents { get; set; } = new();

        public bool ManifestsDone { get; set; }

        public bool LettersDone { get; set; }

        public int VectorsDeleted { get; set; }

        public int StateRowsDeleted { get; set; }

        public int DocumentsChanged { get; set; }

        public int ReferencesRemoved { get; set; }

        public int RevisionsAffected { get; set; }

        public int SubjectLinksRemoved { get; set; }

        public int LinkedChunks { get; set; }

        public int ExtraStateRows { get; set; }

        public bool ReceiptReady { get; set; }

        public bool ReceiptAvailable { get; set; }

        public string? ReceiptId { get; set; }

        public long? ReceiptAt { get; set; }

        public int? KeyVersion { get; set; }

        public string? Signature { get; set; }

        public string? AuditReceiptId { get; set; }

        public static PlanDto From(ErasurePlan plan) => new()
        {
            Id = plan.Id,
            Scope = plan.Scope,
            Kind = (int)plan.Kind,
            Selector = plan.Selector,
            DocumentId = plan.DocumentId,
            Source = plan.Source,
            SubjectKind = plan.SubjectKind,
            SubjectId = plan.SubjectId,
            Reason = plan.Reason,
            RequestedBy = plan.RequestedBy,
            Status = (int)plan.Status,
            CreatedAt = plan.CreatedAt.UtcTicks,
            UpdatedAt = plan.UpdatedAt.UtcTicks,
            BatchSize = plan.BatchSize,
            Chunks = plan.Chunks.Select(c => new ChunkDto
            {
                Id = c.Id,
                Role = (int)c.Role,
                Done = c.Done,
                DocumentId = c.DocumentId,
                Source = c.Source,
            }).ToList(),
            Documents = plan.DocumentsToClear.Select(d => new DocDto { Id = d.Id, Cleared = d.Cleared }).ToList(),
            ManifestsDone = plan.ManifestsDone,
            LettersDone = plan.LettersDone,
            VectorsDeleted = plan.VectorsDeleted,
            StateRowsDeleted = plan.StateRowsDeleted,
            DocumentsChanged = plan.Documents,
            ReferencesRemoved = plan.ReferencesRemoved,
            RevisionsAffected = plan.RevisionsAffected,
            SubjectLinksRemoved = plan.SubjectLinksRemoved,
            LinkedChunks = plan.LinkedChunks,
            ExtraStateRows = plan.ExtraStateRows,
            ReceiptReady = plan.ReceiptReady,
            ReceiptAvailable = plan.ReceiptAvailable,
            ReceiptId = plan.ReceiptId,
            ReceiptAt = plan.ReceiptAt?.UtcTicks,
            KeyVersion = plan.KeyVersion,
            Signature = plan.Signature,
            AuditReceiptId = plan.AuditReceiptId,
        };

        public ErasurePlan ToPlan() => new()
        {
            Id = Id,
            Scope = Scope,
            Kind = (ErasureTargetKind)Kind,
            Selector = Selector,
            DocumentId = DocumentId,
            Source = Source,
            SubjectKind = SubjectKind,
            SubjectId = SubjectId,
            Reason = Reason,
            RequestedBy = RequestedBy,
            Status = (ErasurePlanStatus)Status,
            CreatedAt = new DateTimeOffset(CreatedAt, TimeSpan.Zero),
            UpdatedAt = new DateTimeOffset(UpdatedAt, TimeSpan.Zero),
            BatchSize = BatchSize,
            Chunks = Chunks.Select(c => new ErasurePlanChunk(c.Id, (ErasureChunkRole)c.Role, c.Done, c.DocumentId, c.Source)).ToList(),
            DocumentsToClear = Documents.Select(d => new ErasurePlanDocument(d.Id, d.Cleared)).ToList(),
            ManifestsDone = ManifestsDone,
            LettersDone = LettersDone,
            VectorsDeleted = VectorsDeleted,
            StateRowsDeleted = StateRowsDeleted,
            Documents = DocumentsChanged,
            ReferencesRemoved = ReferencesRemoved,
            RevisionsAffected = RevisionsAffected,
            SubjectLinksRemoved = SubjectLinksRemoved,
            LinkedChunks = LinkedChunks,
            ExtraStateRows = ExtraStateRows,
            ReceiptReady = ReceiptReady,
            ReceiptAvailable = ReceiptAvailable,
            ReceiptId = ReceiptId,
            ReceiptAt = ReceiptAt is { } ticks ? new DateTimeOffset(ticks, TimeSpan.Zero) : null,
            KeyVersion = KeyVersion,
            Signature = Signature,
            AuditReceiptId = AuditReceiptId,
        };
    }

    private sealed class ChunkDto
    {
        public string Id { get; set; } = string.Empty;

        public int Role { get; set; }

        public bool Done { get; set; }

        public string? DocumentId { get; set; }

        public string? Source { get; set; }
    }

    private sealed class DocDto
    {
        public string Id { get; set; } = string.Empty;

        public bool Cleared { get; set; }
    }
}
