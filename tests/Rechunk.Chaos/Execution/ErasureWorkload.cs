using System.Globalization;
using System.Security.Cryptography;
using System.Text;

namespace Rechunk.Chaos;

/// <summary>Synthetic subjects and documents used by the erasure workers.</summary>
public static class ErasureSubjects
{
    public const string TargetValue = "chaos-subject-erase";
    public const string OtherValue = "chaos-subject-keep";
    public const string TargetEmail = "erase.canary.alpha@example.test";
    public const string OtherEmail = "keep.canary.beta@example.test";
    public const string TargetCanary = "CHAOS-PII-CANARY-ERASE-ALPHA";
    public const string OtherCanary = "CHAOS-PII-CANARY-KEEP-BETA";
    public const string FrozenDocument = "chaos-erase-frozen";
    public const string TargetDocumentPrefix = "chaos-erase-doc-";
    public const string OtherDocument = "chaos-keep-doc-0";

    public static SubjectRef Target { get; } = new(SubjectKinds.Customer, TargetValue);

    public static SubjectRef Other { get; } = new(SubjectKinds.Customer, OtherValue);

    public static IReadOnlyList<string> Canaries { get; } =
        [TargetValue, OtherValue, TargetEmail, OtherEmail, TargetCanary, OtherCanary];

    public static DocumentId TargetDocument(int index) => new(TargetDocumentPrefix + index);

    public static IReadOnlyList<ChunkInput> TargetChunks(int documentIndex) =>
        [Chunk(Target, TargetEmail, TargetCanary, "erase-" + documentIndex)];

    public static IReadOnlyList<ChunkInput> OtherChunks() =>
        [Chunk(Other, OtherEmail, OtherCanary, "keep-0")];

    public static IReadOnlyList<ChunkInput> FrozenChunks() =>
        [Chunk(Target, TargetEmail, TargetCanary, "erase-frozen")];

    private static ChunkInput Chunk(SubjectRef subject, string email, string canary, string salt)
    {
        var words = new string[32];
        for (var i = 0; i < words.Length; i++)
        {
            var hash = SHA256.HashData(Encoding.UTF8.GetBytes("chaos-erase-" + salt + "-" + i));
            words[i] = "t" + Convert.ToHexString(hash).ToLowerInvariant()[..12];
        }

        return new ChunkInput(0, string.Join(' ', words) + " " + email + " " + canary)
        {
            Subjects = [subject],
        };
    }
}

/// <summary>
/// Erase operations: 0 plans and freezes the target subject, 1 resumes deletes, 2 confirms and signs.
/// A kill after plan or during the first vector delete parks until the parent ends the process.
/// </summary>
public static class ErasureWorkload
{
    public const int PlanOperation = 0;
    public const int ResumeOperation = 1;
    public const int ConfirmOperation = 2;
    public const int OperationCount = 3;

    /// <summary>Checks erase and ingest-frozen worker options. Other workloads are left alone.</summary>
    public static void Validate(WorkerCommandOptions options)
    {
        if (options.Workload is not (WorkerWorkloads.Erase or WorkerWorkloads.IngestFrozen))
        {
            return;
        }

        if (options.Store.WrappingKey is null)
        {
            throw new ArgumentException("erase and ingest-frozen need a wrapping key.");
        }

        if (options.Workload == WorkerWorkloads.Erase && options.Schedule.OperationsPerWorker != OperationCount)
        {
            throw new ArgumentOutOfRangeException(nameof(options), "erase needs operations equal to " + OperationCount + ".");
        }

        if (options.Workload == WorkerWorkloads.IngestFrozen && options.Schedule.OperationsPerWorker != 1)
        {
            throw new ArgumentOutOfRangeException(nameof(options), "ingest-frozen needs operations equal to 1.");
        }
    }

    public static async Task<(int Completed, int Fired, int Skipped)> RunEraseAsync(
        WorkerCommandOptions options,
        ChaosStoreBundle bundle,
        RevisionTracker tracker,
        FaultSchedule schedule,
        TextWriter output,
        WorkerRuntime runtime,
        CancellationToken ct)
    {
        RequireKeys(bundle);
        var completed = 0;
        var fired = 0;
        var skipped = 0;
        string? planId = null;
        for (var operation = options.StartOperation; operation < OperationCount; operation++)
        {
            ct.ThrowIfCancellationRequested();
            schedule.TryGetFault(options.WorkerIndex, operation, out var fault);
            if (operation == PlanOperation)
            {
                var plan = await tracker.PlanErasureAsync(
                    new ErasureRequest(options.Scope, ErasureTargetKind.Subject, "ticket chaos-erase", "chaos", Subject: ErasureSubjects.Target, BatchSize: 1),
                    ct).ConfigureAwait(false);
                planId = plan.Id;
                if (await MaybeKillAsync(options, output, runtime, fault, operation).ConfigureAwait(false))
                {
                    fired++;
                }
            }
            else if (operation == ResumeOperation)
            {
                planId ??= await RequirePlanIdAsync(tracker, options.Scope, ct).ConfigureAwait(false);
                var sink = new KillAfterDeleteSink(bundle.Vectors, options.WorkerIndex, operation, fault, output, runtime.ParkAsync);
                await tracker.ResumeErasureAsync(options.Scope, planId, sink, ct).ConfigureAwait(false);
                if (sink.Fired)
                {
                    fired++;
                }
                else if (await MaybeKillAsync(options, output, runtime, fault, operation).ConfigureAwait(false))
                {
                    fired++;
                }
                else if (fault.Kind != FaultKind.None)
                {
                    skipped++;
                }
            }
            else
            {
                planId ??= await RequirePlanIdAsync(tracker, options.Scope, ct).ConfigureAwait(false);
                var outcome = await tracker.ConfirmErasureAsync(options.Scope, planId, ct).ConfigureAwait(false);
                if (outcome.Receipt is null || !outcome.Receipt.Available)
                {
                    throw new InvalidOperationException("Confirm did not return a signed erasure receipt.");
                }

                if (await MaybeKillAsync(options, output, runtime, fault, operation).ConfigureAwait(false))
                {
                    fired++;
                }
            }

            completed++;
            Write(output, WorkerCommand.OperationPrefix
                + " worker=" + options.WorkerIndex.ToString(CultureInfo.InvariantCulture)
                + " operation=" + operation.ToString(CultureInfo.InvariantCulture)
                + " status=Applied embedded=0");
        }

        return (completed, fired, skipped);
    }

    public static async Task<RevisionStatus> RunFrozenIngestAsync(
        WorkerCommandOptions options,
        RevisionTracker tracker,
        IVectorSink sink,
        CancellationToken ct)
    {
        var result = await tracker.ReviseAsync(
            new DocumentId(ErasureSubjects.FrozenDocument),
            options.Scope,
            ErasureSubjects.FrozenChunks(),
            new HashEmbedder(),
            sink,
            "chaos-frozen-" + options.WorkerIndex.ToString(CultureInfo.InvariantCulture),
            ct).ConfigureAwait(false);
        if (result.Status != RevisionStatus.Blocked)
        {
            throw new InvalidOperationException(
                "Ingest during freeze ended with status " + result.Status + ", not Blocked.");
        }

        return result.Status;
    }

    public static RechunkPipeline BuildPipeline(ChaosStoreBundle bundle)
    {
        var builder = RechunkPipeline.CreateBuilder()
            .UseFingerprintStore(bundle.Fingerprints)
            .UseSimHash()
            .UseMinHash()
            .UseRevisionStore(bundle.Revisions)
            .Configure(o => o.Store.LeaseDuration = bundle.ClaimLeaseDuration);
        if (bundle.Keys is not null)
        {
            builder.UseKeyProvider(bundle.Keys).UseSubjectIndex(bundle.Subjects);
        }

        return builder.Build();
    }

    public static RevisionTracker BuildTracker(ChaosStoreBundle bundle, RechunkPipeline pipeline) =>
        new(pipeline, bundle.Revisions, bundle.DeadLetters, bundle.Audit, plans: bundle.Plans);

    private static void RequireKeys(ChaosStoreBundle bundle)
    {
        if (bundle.Keys is null)
        {
            throw new InvalidOperationException("Erasure needs a wrapping key so the scope key survives a process kill.");
        }
    }

    private static async Task<string> RequirePlanIdAsync(RevisionTracker tracker, string scope, CancellationToken ct)
    {
        var pending = await tracker.ListIncompleteErasuresAsync(scope, ct).ConfigureAwait(false);
        var plan = pending.FirstOrDefault(item => item.Kind == ErasureTargetKind.Subject);
        if (plan is null)
        {
            throw new InvalidOperationException("No unfinished subject erasure plan is stored.");
        }

        return plan.Id;
    }

    private static async Task<bool> MaybeKillAsync(
        WorkerCommandOptions options,
        TextWriter output,
        WorkerRuntime runtime,
        ScheduledFault fault,
        int operation)
    {
        if (fault.Kind != FaultKind.KillAfterCommit)
        {
            return false;
        }

        Write(output, KillPointVectorSink.FormatKillSignal(options.WorkerIndex, operation, fault.Kind));
        await (runtime.ParkAsync ?? ParkUntilKilledAsync)().ConfigureAwait(false);
        return true;
    }

    private static void Write(TextWriter output, string line)
    {
        output.WriteLine(line);
        output.Flush();
    }

    private static Task ParkUntilKilledAsync() =>
        new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously).Task;

    // Parks after the first vector delete of a resume so a kill can land before confirm.
    private sealed class KillAfterDeleteSink : IVectorSink
    {
        private readonly IVectorSink _inner;
        private readonly int _workerIndex;
        private readonly int _operation;
        private readonly ScheduledFault _fault;
        private readonly TextWriter _output;
        private readonly Func<Task> _parkAsync;
        private bool _armed = true;

        public KillAfterDeleteSink(
            IVectorSink inner,
            int workerIndex,
            int operation,
            ScheduledFault fault,
            TextWriter output,
            Func<Task>? parkAsync)
        {
            _inner = inner;
            _workerIndex = workerIndex;
            _operation = operation;
            _fault = fault;
            _output = output;
            _parkAsync = parkAsync ?? ParkUntilKilledAsync;
        }

        public bool Fired { get; private set; }

        public ValueTask UpsertAsync(IReadOnlyList<EmbeddedChunk> chunks, CancellationToken ct = default) =>
            _inner.UpsertAsync(chunks, ct);

        public async ValueTask DeleteAsync(string scope, IReadOnlyList<ChunkId> ids, CancellationToken ct = default)
        {
            await _inner.DeleteAsync(scope, ids, ct).ConfigureAwait(false);
            if (!_armed || _fault.Kind != FaultKind.KillAfterUpsert)
            {
                return;
            }

            _armed = false;
            Fired = true;
            Write(_output, KillPointVectorSink.FormatKillSignal(_workerIndex, _operation, FaultKind.KillAfterUpsert));
            await _parkAsync().ConfigureAwait(false);
        }

        public IAsyncEnumerable<ChunkId> ListIdsAsync(string scope, CancellationToken ct = default) =>
            _inner.ListIdsAsync(scope, ct);
    }
}
