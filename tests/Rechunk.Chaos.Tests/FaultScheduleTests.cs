namespace Rechunk.Chaos.Tests;

public sealed class FaultScheduleTests
{
    private static readonly FaultScheduleOptions Golden = new()
    {
        Seed = 42,
        WorkerCount = 3,
        OperationsPerWorker = 4,
        KillCount = 2,
        MaxDelayMs = 25,
    };

    [Fact]
    public void Same_seed_and_options_produce_the_same_faults()
    {
        var first = FaultSchedule.Generate(Golden);
        var second = FaultSchedule.Generate(Golden);

        Assert.Equal(first.Seed, second.Seed);
        Assert.Equal(first.Faults, second.Faults);
        Assert.Equal(first.ToSummary(), second.ToSummary());
    }

    [Fact]
    public void Seed_42_matches_the_golden_schedule()
    {
        var schedule = FaultSchedule.Generate(Golden);

        Assert.Equal(42, schedule.Seed);
        Assert.Equal(GoldenFaults, schedule.Faults);
        Assert.Equal(GoldenSummary, schedule.ToSummary());
    }

    [Fact]
    public void Different_seeds_produce_different_schedules()
    {
        var left = FaultSchedule.Generate(Golden);
        var right = FaultSchedule.Generate(Golden with { Seed = 43 });

        Assert.NotEqual(left.Faults, right.Faults);
        Assert.NotEqual(left.ToSummary(), right.ToSummary());
    }

    [Fact]
    public void Generated_faults_stay_inside_the_requested_bounds()
    {
        var options = Golden with { Seed = 7, WorkerCount = 4, OperationsPerWorker = 5, KillCount = 3, MaxDelayMs = 40 };
        var schedule = FaultSchedule.Generate(options);
        var slots = new HashSet<(int Worker, int Operation)>();
        var kills = 0;

        Assert.Equal(options.Seed, schedule.Seed);
        foreach (var fault in schedule.Faults)
        {
            Assert.InRange(fault.WorkerIndex, 0, options.WorkerCount - 1);
            Assert.InRange(fault.OperationIndex, 0, options.OperationsPerWorker - 1);
            Assert.InRange(fault.DelayMs, 0, options.MaxDelayMs);
            Assert.NotEqual(FaultKind.None, fault.Kind);
            Assert.True(slots.Add((fault.WorkerIndex, fault.OperationIndex)));
            if (IsKill(fault.Kind))
            {
                kills++;
                Assert.Equal(0, fault.DelayMs);
            }
        }

        Assert.Equal(options.KillCount, kills);
        Assert.Equal(schedule.Faults.OrderBy(f => f.WorkerIndex).ThenBy(f => f.OperationIndex), schedule.Faults);
    }

    [Theory]
    [InlineData(0, 4, 1, 10)]
    [InlineData(-1, 4, 1, 10)]
    [InlineData(2, 0, 1, 10)]
    [InlineData(2, -3, 1, 10)]
    [InlineData(2, 4, -1, 10)]
    [InlineData(2, 4, 1, -1)]
    [InlineData(2, 4, 9, 10)]
    public void Invalid_counts_throw_argument_out_of_range(int workers, int operations, int kills, int maxDelay)
    {
        var options = new FaultScheduleOptions
        {
            Seed = 1,
            WorkerCount = workers,
            OperationsPerWorker = operations,
            KillCount = kills,
            MaxDelayMs = maxDelay,
        };

        Assert.Throws<ArgumentOutOfRangeException>(() => FaultSchedule.Generate(options));
    }

    [Fact]
    public void Invalid_allowed_kinds_throw_argument_exception()
    {
        Assert.Throws<ArgumentNullException>(() => FaultSchedule.Generate(null!));
        Assert.Throws<ArgumentException>(() => FaultSchedule.Generate(Golden with { AllowedKinds = Array.Empty<FaultKind>() }));
        Assert.Throws<ArgumentException>(() => FaultSchedule.Generate(Golden with { AllowedKinds = new[] { FaultKind.None } }));
        Assert.Throws<ArgumentException>(() => FaultSchedule.Generate(Golden with
        {
            AllowedKinds = new[] { FaultKind.DelayBeforeUpsert },
        }));
        Assert.Throws<ArgumentException>(() => FaultSchedule.Generate(Golden with
        {
            AllowedKinds = new[] { FaultKind.KillAfterCommit, FaultKind.KillAfterCommit },
        }));
    }

    [Fact]
    public void ForWorker_and_TryGetFault_return_the_scheduled_entries()
    {
        var schedule = FaultSchedule.Generate(Golden);

        for (var worker = 0; worker < Golden.WorkerCount; worker++)
        {
            var planned = schedule.ForWorker(worker);
            Assert.Equal(planned.OrderBy(f => f.OperationIndex), planned);
            Assert.All(planned, fault => Assert.Equal(worker, fault.WorkerIndex));
            foreach (var fault in planned)
            {
                Assert.True(schedule.TryGetFault(fault.WorkerIndex, fault.OperationIndex, out var found));
                Assert.Equal(fault, found);
            }
        }

        Assert.Equal(schedule.Faults, Enumerable.Range(0, Golden.WorkerCount).SelectMany(schedule.ForWorker));
        Assert.False(schedule.TryGetFault(0, Golden.OperationsPerWorker, out _));
        Assert.False(schedule.TryGetFault(-1, 0, out _));
        Assert.Throws<ArgumentOutOfRangeException>(() => schedule.ForWorker(-1));
        Assert.Throws<ArgumentOutOfRangeException>(() => schedule.ForWorker(Golden.WorkerCount));
    }

    [Fact]
    public void Allowed_kill_kinds_are_the_only_kills_that_appear()
    {
        var schedule = FaultSchedule.Generate(Golden with
        {
            AllowedKinds = new[] { FaultKind.KillAfterCommit, FaultKind.DelayAfterUpsert },
        });

        Assert.Equal(Golden.KillCount, schedule.Faults.Count(f => f.Kind == FaultKind.KillAfterCommit));
        Assert.All(schedule.Faults, fault =>
            Assert.True(fault.Kind is FaultKind.KillAfterCommit or FaultKind.DelayAfterUpsert));
    }

    private static bool IsKill(FaultKind kind) =>
        kind is FaultKind.KillBeforeUpsert or FaultKind.KillAfterUpsert or FaultKind.KillAfterCommit;

    // Frozen output for seed 42. A PRNG or scheduling change has to update this on purpose.
    private static readonly ScheduledFault[] GoldenFaults =
    [
        new(0, 0, FaultKind.DelayAfterUpsert, 5),
        new(0, 3, FaultKind.KillBeforeUpsert, 0),
        new(1, 2, FaultKind.DelayAfterUpsert, 6),
        new(2, 1, FaultKind.KillAfterUpsert, 0),
        new(2, 3, FaultKind.DelayAfterUpsert, 0),
    ];

    private const string GoldenSummary =
        "{\"seed\":42,\"faults\":[{\"workerIndex\":0,\"operationIndex\":0,\"kind\":\"DelayAfterUpsert\",\"delayMs\":5},"
        + "{\"workerIndex\":0,\"operationIndex\":3,\"kind\":\"KillBeforeUpsert\",\"delayMs\":0},"
        + "{\"workerIndex\":1,\"operationIndex\":2,\"kind\":\"DelayAfterUpsert\",\"delayMs\":6},"
        + "{\"workerIndex\":2,\"operationIndex\":1,\"kind\":\"KillAfterUpsert\",\"delayMs\":0},"
        + "{\"workerIndex\":2,\"operationIndex\":3,\"kind\":\"DelayAfterUpsert\",\"delayMs\":0}]}";
}
