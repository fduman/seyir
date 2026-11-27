namespace Seyir.Persistence.Conformance;

/// <summary>Migration korumalarının veritabanından bağımsız testleri.</summary>
public sealed class MigrationRunnerTests
{
    [Fact]
    public async Task Skips_straight_to_latest_from_any_version()
    {
        var steps = Steps(5);
        var session = new FakeSession(applied: new() { [1] = "c1", [2] = "c2" });
        var plan = await new MigrationRunner(steps, TimeProvider.System).MigrateAsync(session, 5, contractGateOpen: true, default);
        Assert.Equal(new[] { 3, 4, 5 }, plan.Pending.Select(s => s.Version));
        Assert.True(session.Committed);
    }

    [Fact]
    public async Task Refuses_database_newer_than_server()
    {
        var session = new FakeSession(applied: new() { [1] = "c1", [2] = "c2", [3] = "c3" });
        await Assert.ThrowsAsync<SchemaIncompatibleException>(
            () => new MigrationRunner(Steps(2), TimeProvider.System).MigrateAsync(session, 2, true, default).AsTask());
    }

    [Fact]
    public async Task Refuses_when_an_applied_step_changed()
    {
        var session = new FakeSession(applied: new() { [1] = "tampered" });
        await Assert.ThrowsAsync<SchemaIncompatibleException>(
            () => new MigrationRunner(Steps(2), TimeProvider.System).MigrateAsync(session, 2, true, default).AsTask());
    }

    [Fact]
    public async Task Closed_gate_stops_at_first_contract_step_and_later_steps_wait()
    {
        var steps = new[] { Step(1), Step(2, MigrationPhase.Contract), Step(3) };
        var plan = await new MigrationRunner(steps, TimeProvider.System).MigrateAsync(new FakeSession(), 3, contractGateOpen: false, default);
        Assert.Equal(new[] { 1 }, plan.Pending.Select(s => s.Version));
        Assert.Equal(2, plan.BlockedBy?.Version);
    }

    [Fact]
    public async Task Failed_step_is_not_committed()
    {
        var steps = new[] { Step(1), new FakeStep(2, MigrationPhase.Expand, fail: true) };
        var session = new FakeSession();
        await Assert.ThrowsAsync<InvalidOperationException>(
            () => new MigrationRunner(steps, TimeProvider.System).MigrateAsync(session, 2, true, default).AsTask());
        Assert.False(session.Committed);
    }

    private static ISchemaStep[] Steps(int n) => Enumerable.Range(1, n).Select(v => Step(v)).ToArray();

    private static ISchemaStep Step(int v, MigrationPhase phase = MigrationPhase.Expand) => new FakeStep(v, phase, fail: false);

    private sealed class FakeStep(int version, MigrationPhase phase, bool fail) : ISchemaStep
    {
        public int Version => version;
        public string Name => $"step{version}";
        public MigrationPhase Phase => phase;
        public string Checksum => $"c{version}";
        public bool Transactional => true;

        public ValueTask ApplyAsync(ISchemaSession session, CancellationToken ct) =>
            fail ? throw new InvalidOperationException("boom") : ValueTask.CompletedTask;
    }

    private sealed class FakeSession(Dictionary<int, string>? applied = null) : ISchemaSession
    {
        private readonly Dictionary<int, string> _applied = applied ?? [];

        public bool Committed { get; private set; }

        public ValueTask AcquireLockAsync(CancellationToken ct) => ValueTask.CompletedTask;

        public ValueTask<IReadOnlyDictionary<int, string>> GetAppliedAsync(CancellationToken ct) =>
            ValueTask.FromResult<IReadOnlyDictionary<int, string>>(_applied);

        public ValueTask RecordAppliedAsync(ISchemaStep step, TimeSpan duration, CancellationToken ct)
        {
            _applied[step.Version] = step.Checksum;
            return ValueTask.CompletedTask;
        }

        public ValueTask CommitAsync(CancellationToken ct)
        {
            Committed = true;
            return ValueTask.CompletedTask;
        }

        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }
}
