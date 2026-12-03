namespace Rechunk;

/// <summary>Erasure plans for this process only. They go away when the process exits.</summary>
public sealed class InMemoryErasurePlanStore : IErasurePlanStore
{
    private readonly object _gate = new();
    private readonly Dictionary<string, Dictionary<string, ErasurePlan>> _byId = new(StringComparer.Ordinal);
    private readonly Dictionary<string, Dictionary<string, string>> _selector = new(StringComparer.Ordinal);
    private readonly Dictionary<string, Dictionary<string, HashSet<string>>> _chunks = new(StringComparer.Ordinal);
    private readonly Dictionary<string, Dictionary<string, HashSet<string>>> _documents = new(StringComparer.Ordinal);
    private readonly Dictionary<string, Dictionary<string, HashSet<string>>> _subjects = new(StringComparer.Ordinal);

    public ValueTask<ErasurePlan> CreateAsync(ErasurePlan plan, CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        lock (_gate)
        {
            var existing = Find(plan.Scope, plan.Selector);
            if (existing is not null)
            {
                return ValueTask.FromResult(existing);
            }

            Put(plan);
            return ValueTask.FromResult(plan);
        }
    }

    public ValueTask SaveAsync(ErasurePlan plan, CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        lock (_gate)
        {
            DropFreeze(plan.Scope, plan.Id);
            Put(plan);
        }

        return ValueTask.CompletedTask;
    }

    public ValueTask<ErasurePlan?> GetAsync(string scope, string planId, CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        lock (_gate)
        {
            if (_byId.TryGetValue(scope, out var plans) && plans.TryGetValue(planId, out var plan))
            {
                return ValueTask.FromResult<ErasurePlan?>(plan);
            }

            return ValueTask.FromResult<ErasurePlan?>(null);
        }
    }

    public ValueTask<ErasurePlan?> FindIncompleteAsync(string scope, string selector, CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        lock (_gate)
        {
            return ValueTask.FromResult(Find(scope, selector));
        }
    }

    public ValueTask<IReadOnlyList<ErasurePlan>> ListIncompleteAsync(string? scope, CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        lock (_gate)
        {
            IEnumerable<ErasurePlan> plans = scope is null
                ? _byId.Values.SelectMany(s => s.Values)
                : _byId.TryGetValue(scope, out var one) ? one.Values : Array.Empty<ErasurePlan>();
            var list = plans
                .Where(p => !p.IsComplete)
                .OrderBy(p => p.CreatedAt)
                .ThenBy(p => p.Id, StringComparer.Ordinal)
                .ToList();
            return ValueTask.FromResult<IReadOnlyList<ErasurePlan>>(list);
        }
    }

    public ValueTask<bool> IsChunkFrozenAsync(string scope, string chunkId, CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        lock (_gate)
        {
            return ValueTask.FromResult(Frozen(_chunks, scope, chunkId));
        }
    }

    public ValueTask<bool> IsDocumentFrozenAsync(string scope, string documentId, CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        lock (_gate)
        {
            return ValueTask.FromResult(Frozen(_documents, scope, documentId));
        }
    }

    public ValueTask<bool> IsSubjectFrozenAsync(string scope, string subjectId, CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        lock (_gate)
        {
            return ValueTask.FromResult(Frozen(_subjects, scope, subjectId));
        }
    }

    private ErasurePlan? Find(string scope, string selector)
    {
        if (_selector.TryGetValue(scope, out var map) && map.TryGetValue(selector, out var id)
            && _byId.TryGetValue(scope, out var plans) && plans.TryGetValue(id, out var plan) && !plan.IsComplete)
        {
            return plan;
        }

        return null;
    }

    private void Put(ErasurePlan plan)
    {
        if (!_byId.TryGetValue(plan.Scope, out var plans))
        {
            plans = new Dictionary<string, ErasurePlan>(StringComparer.Ordinal);
            _byId[plan.Scope] = plans;
        }

        plans[plan.Id] = plan;
        if (plan.IsComplete)
        {
            return;
        }

        if (!_selector.TryGetValue(plan.Scope, out var selectors))
        {
            selectors = new Dictionary<string, string>(StringComparer.Ordinal);
            _selector[plan.Scope] = selectors;
        }

        selectors[plan.Selector] = plan.Id;
        foreach (var chunk in plan.Chunks)
        {
            Add(_chunks, plan.Scope, chunk.Id, plan.Id);
        }

        foreach (var document in plan.DocumentsToClear)
        {
            Add(_documents, plan.Scope, document.Id, plan.Id);
        }

        if (!string.IsNullOrEmpty(plan.SubjectId))
        {
            Add(_subjects, plan.Scope, plan.SubjectId, plan.Id);
        }
    }

    private void DropFreeze(string scope, string planId)
    {
        if (!_byId.TryGetValue(scope, out var plans) || !plans.TryGetValue(planId, out var old))
        {
            return;
        }

        if (_selector.TryGetValue(scope, out var selectors))
        {
            if (selectors.TryGetValue(old.Selector, out var id) && id == planId)
            {
                selectors.Remove(old.Selector);
            }
        }

        foreach (var chunk in old.Chunks)
        {
            Remove(_chunks, scope, chunk.Id, planId);
        }

        foreach (var document in old.DocumentsToClear)
        {
            Remove(_documents, scope, document.Id, planId);
        }

        if (!string.IsNullOrEmpty(old.SubjectId))
        {
            Remove(_subjects, scope, old.SubjectId, planId);
        }
    }

    private static void Add(Dictionary<string, Dictionary<string, HashSet<string>>> index, string scope, string key, string planId)
    {
        if (string.IsNullOrEmpty(key))
        {
            return;
        }

        if (!index.TryGetValue(scope, out var map))
        {
            map = new Dictionary<string, HashSet<string>>(StringComparer.Ordinal);
            index[scope] = map;
        }

        if (!map.TryGetValue(key, out var plans))
        {
            plans = new HashSet<string>(StringComparer.Ordinal);
            map[key] = plans;
        }

        plans.Add(planId);
    }

    private static void Remove(Dictionary<string, Dictionary<string, HashSet<string>>> index, string scope, string key, string planId)
    {
        if (!index.TryGetValue(scope, out var map) || !map.TryGetValue(key, out var plans))
        {
            return;
        }

        plans.Remove(planId);
        if (plans.Count == 0)
        {
            map.Remove(key);
        }
    }

    private static bool Frozen(Dictionary<string, Dictionary<string, HashSet<string>>> index, string scope, string key)
    {
        return !string.IsNullOrEmpty(key)
            && index.TryGetValue(scope, out var map)
            && map.TryGetValue(key, out var plans)
            && plans.Count > 0;
    }
}
