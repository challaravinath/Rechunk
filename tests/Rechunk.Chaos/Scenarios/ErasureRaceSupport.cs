namespace Rechunk.Chaos;

/// <summary>Seeded subject state and worker helpers for the erasure-race scenario.</summary>
internal static class ErasureRaceSupport
{
    public static async Task<ErasureRaceSeed> SeedAsync(ChaosStoreBundle bundle, string scope, CancellationToken ct)
    {
        var tracker = ErasureWorkload.BuildTracker(bundle, ErasureWorkload.BuildPipeline(bundle));
        var embedder = new HashEmbedder();
        var targetChunks = new List<ChunkId>();
        for (var i = 0; i < 2; i++)
        {
            var result = await tracker.ReviseAsync(
                ErasureSubjects.TargetDocument(i), scope, ErasureSubjects.TargetChunks(i), embedder, bundle.Vectors, "chaos-seed", ct)
                .ConfigureAwait(false);
            if (result.Status != RevisionStatus.Applied)
            {
                throw new InvalidOperationException("Seeding the target subject failed with status " + result.Status + ".");
            }

            var manifest = await bundle.Revisions.GetAsync(scope, ErasureSubjects.TargetDocument(i), ct).ConfigureAwait(false)
                ?? throw new InvalidOperationException("The seeded target document is missing.");
            targetChunks.AddRange(manifest.Entries.Select(entry => entry.Target));
        }

        var other = await tracker.ReviseAsync(
            new DocumentId(ErasureSubjects.OtherDocument), scope, ErasureSubjects.OtherChunks(), embedder, bundle.Vectors, "chaos-seed", ct)
            .ConfigureAwait(false);
        if (other.Status != RevisionStatus.Applied)
        {
            throw new InvalidOperationException("Seeding the other subject failed with status " + other.Status + ".");
        }

        var otherManifest = await bundle.Revisions.GetAsync(scope, new DocumentId(ErasureSubjects.OtherDocument), ct).ConfigureAwait(false)
            ?? throw new InvalidOperationException("The seeded other document is missing.");
        var key = await bundle.Keys!.GetRequiredAsync(scope, ct).ConfigureAwait(false);
        var target = SubjectIds.TryKey(ErasureSubjects.Target.Kind, ErasureSubjects.Target.Value, key)!.Value;
        var keep = SubjectIds.TryKey(ErasureSubjects.Other.Kind, ErasureSubjects.Other.Value, key)!.Value;
        if (await bundle.Subjects.CountAsync(scope, target, ct).ConfigureAwait(false) < 2)
        {
            throw new InvalidOperationException("The target subject needs at least two linked chunks to exercise a mid-delete kill.");
        }

        return new ErasureRaceSeed(target.Id, keep.Id, targetChunks, otherManifest.Entries.Select(entry => entry.Target).ToArray());
    }

    public static async Task<string> RequirePlanIdAsync(ChaosStoreBundle bundle, string scope, CancellationToken ct)
    {
        var pending = await bundle.Plans.ListIncompleteAsync(scope, ct).ConfigureAwait(false);
        var plan = pending.FirstOrDefault(item => item.Kind == ErasureTargetKind.Subject)
            ?? throw new InvalidOperationException("No unfinished subject erasure plan is stored.");
        return plan.Id;
    }

    public static async Task AssertNoReceiptWhileDataRemainsAsync(
        ChaosStoreBundle bundle, string scope, IReadOnlyList<ChunkId> chunks, CancellationToken ct)
    {
        var pending = await bundle.Plans.ListIncompleteAsync(scope, ct).ConfigureAwait(false);
        foreach (var plan in pending)
        {
            if (plan.ReceiptReady || plan.Signature is not null)
            {
                throw new InvalidOperationException("A killed erase left a signed receipt on an unfinished plan.");
            }
        }

        var remaining = false;
        foreach (var chunk in chunks)
        {
            if (await bundle.Revisions.GetRefAsync(scope, chunk, ct).ConfigureAwait(false) is not null
                || await bundle.Vectors.FindAsync(scope, chunk, ct).ConfigureAwait(false) is not null)
            {
                remaining = true;
                break;
            }
        }

        if (!remaining)
        {
            return;
        }

        if (pending.Count == 0)
        {
            throw new InvalidOperationException("Subject data remains and no unfinished plan is stored.");
        }

        await foreach (var auditEvent in bundle.Audit.QueryAsync(new AuditQuery { Scope = scope }, ct).ConfigureAwait(false))
        {
            if (auditEvent.Kind == AuditKind.SubjectErased)
            {
                throw new InvalidOperationException("A signed subject-erasure audit event exists while subject data remains.");
            }
        }
    }

    public static async Task<ErasureReceipt> ReadReceiptAsync(
        ChaosStoreBundle bundle, string scope, string planId, CancellationToken ct)
    {
        var pending = await bundle.Plans.ListIncompleteAsync(scope, ct).ConfigureAwait(false);
        if (pending.Count > 0)
        {
            throw new InvalidOperationException("The erase finished with an unfinished plan still stored.");
        }

        var plan = await bundle.Plans.GetAsync(scope, planId, ct).ConfigureAwait(false)
            ?? throw new InvalidOperationException("The completed erasure plan is missing.");
        if (!plan.IsComplete)
        {
            throw new InvalidOperationException("The erasure plan is not complete.");
        }

        var receipt = ReceiptFrom(plan);
        if (!await ErasureReceipts.VerifyAsync(bundle.Keys!, receipt, ct).ConfigureAwait(false))
        {
            throw new InvalidOperationException("The finished receipt did not verify under the recorded key version.");
        }

        return receipt;
    }

    public static async Task<ErasureReceipt> RepeatEraseAsync(ChaosStoreBundle bundle, string scope, CancellationToken ct)
    {
        var tracker = ErasureWorkload.BuildTracker(bundle, ErasureWorkload.BuildPipeline(bundle));
        var plan = await tracker.PlanErasureAsync(
            new ErasureRequest(scope, ErasureTargetKind.Subject, "ticket chaos-erase", "chaos", Subject: ErasureSubjects.Target, BatchSize: 1), ct)
            .ConfigureAwait(false);
        await tracker.ResumeErasureAsync(scope, plan.Id, bundle.Vectors, ct).ConfigureAwait(false);
        var first = await tracker.ConfirmErasureAsync(scope, plan.Id, ct).ConfigureAwait(false);
        var second = await tracker.ConfirmErasureAsync(scope, plan.Id, ct).ConfigureAwait(false);
        if (first.Receipt is null || second.Receipt is null
            || first.Receipt.Id != second.Receipt.Id
            || first.Receipt.Signature != second.Receipt.Signature)
        {
            throw new InvalidOperationException("Confirming a finished plan did not return the same receipt.");
        }

        if (first.Receipt.ChunksRemoved != 0)
        {
            throw new InvalidOperationException("A second erase of the same subject removed chunks again.");
        }

        return first.Receipt;
    }

    public static async Task AssertRecoveredAsync(ChaosStoreBundle bundle, string scope, ErasureRaceSeed seeded, CancellationToken ct)
    {
        var key = await bundle.Keys!.GetRequiredAsync(scope, ct).ConfigureAwait(false);
        var target = SubjectIds.TryKey(ErasureSubjects.Target.Kind, ErasureSubjects.Target.Value, key)!.Value;
        if (await bundle.Subjects.CountAsync(scope, target, ct).ConfigureAwait(false) != 0)
        {
            throw new InvalidOperationException("Subject index rows remain for the erased subject.");
        }

        var other = SubjectIds.TryKey(ErasureSubjects.Other.Kind, ErasureSubjects.Other.Value, key)!.Value;
        if (await bundle.Subjects.CountAsync(scope, other, ct).ConfigureAwait(false) != seeded.OtherChunks.Count)
        {
            throw new InvalidOperationException("The other subject's index rows changed.");
        }

        foreach (var chunk in seeded.OtherChunks)
        {
            if (await bundle.Revisions.GetRefAsync(scope, chunk, ct).ConfigureAwait(false) is null
                || await bundle.Vectors.FindAsync(scope, chunk, ct).ConfigureAwait(false) is null)
            {
                throw new InvalidOperationException("The other subject's chunk or vector is missing.");
            }
        }
    }

    public static Task<InvariantReport> CheckInvariantsAsync(
        ChaosStoreBundle bundle,
        string scope,
        ErasureRaceSeed seeded,
        ErasureReceipt first,
        ErasureReceipt again,
        CancellationToken ct) =>
        new InvariantChecker(
        [
            new BijectionCheck(),
            new ErasureRemnantCheck(),
            new ReceiptVerificationCheck(),
            new AuditPiiScanCheck(),
        ]).RunAsync(
            new InvariantContext
            {
                Scope = scope,
                Store = bundle.Revisions,
                Vectors = bundle.Vectors,
                Fingerprints = bundle.Fingerprints,
                Audit = bundle.Audit,
                Keys = bundle.Keys,
                ErasedSubjects = [seeded.TargetSubjectId],
                ErasedSubjectChunks = new Dictionary<string, IReadOnlyList<ChunkId>> { [seeded.TargetSubjectId] = seeded.TargetChunks },
                Receipts = [first, again],
                PiiDetector = new BuiltInPiiDetector(),
                CanaryTokens = ErasureSubjects.Canaries,
            },
            ct);

    public static WorkerCommandOptions EraseWorker(
        ChaosStoreConfig store, string scope, int start, int seed, int kills, FaultKind kind) => new()
    {
        Store = store,
        WorkerIndex = 0,
        Schedule = new FaultScheduleOptions
        {
            Seed = seed,
            WorkerCount = 1,
            OperationsPerWorker = ErasureWorkload.OperationCount,
            KillCount = kills,
            AllowedKinds = kills == 0 ? null : [kind],
        },
        StartOperation = start,
        Scope = scope,
        Workload = WorkerWorkloads.Erase,
        WrappingKeyEnvironmentVariable = ChaosStoreConfig.DefaultWrappingKeyEnvironmentVariable,
    };

    public static WorkerStartOptions StartInfo(string assembly, ChaosStoreConfig store, WorkerCommandOptions options)
    {
        var environment = new Dictionary<string, string>
        {
            [WorkerCommandOptions.DefaultConnectionEnvironmentVariable] = store.ConnectionString,
            [ChaosStoreConfig.DefaultWrappingKeyEnvironmentVariable] = Convert.ToHexString(store.WrappingKey!),
        };
        return WorkerStartOptions.ForChaosBinary(assembly, WorkerArguments.ToArguments(options), environment);
    }

    public static int SeedFor(int seed, FaultKind kind, int operation)
    {
        var schedule = new FaultScheduleOptions
        {
            WorkerCount = 1,
            OperationsPerWorker = ErasureWorkload.OperationCount,
            KillCount = 1,
            AllowedKinds = [kind],
        };
        for (var candidate = seed; candidate < seed + 1000; candidate++)
        {
            if (FaultSchedule.Generate(schedule with { Seed = candidate }).TryGetFault(0, operation, out var fault) && fault.Kind == kind)
            {
                return candidate;
            }
        }

        throw new InvalidOperationException("No seed placed " + kind + " on operation " + operation + ".");
    }

    public static string ResolveAssembly()
    {
        var location = typeof(WorkerCommand).Assembly.Location;
        return !string.IsNullOrWhiteSpace(location) && File.Exists(location)
            ? location
            : Path.Combine(AppContext.BaseDirectory, "Rechunk.Chaos.dll");
    }

    private static ErasureReceipt ReceiptFrom(ErasurePlan plan)
    {
        if (!plan.ReceiptAvailable || plan.ReceiptId is null || plan.ReceiptAt is null || plan.Signature is null)
        {
            throw new InvalidOperationException("The completed plan has no signed receipt.");
        }

        return new ErasureReceipt
        {
            Available = true,
            Id = plan.ReceiptId,
            Scope = plan.Scope,
            SubjectId = plan.SubjectId,
            Timestamp = plan.ReceiptAt.Value,
            ChunksRemoved = plan.LinkedChunks,
            ReferencesRemoved = plan.ReferencesRemoved,
            RevisionsAffected = plan.RevisionsAffected,
            SubjectLinksRemoved = plan.SubjectLinksRemoved,
            ChunkIds = plan.Chunks.Select(chunk => chunk.Id).Distinct(StringComparer.Ordinal).OrderBy(id => id, StringComparer.Ordinal).ToArray(),
            KeyVersion = plan.KeyVersion,
            Signature = plan.Signature,
        };
    }
}

internal sealed record ErasureRaceSeed(
    string TargetSubjectId,
    string OtherSubjectId,
    IReadOnlyList<ChunkId> TargetChunks,
    IReadOnlyList<ChunkId> OtherChunks);
