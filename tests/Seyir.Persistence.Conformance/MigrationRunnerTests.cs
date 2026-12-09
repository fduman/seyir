namespace Seyir.Persistence.Conformance;

/// <summary>Migration korumalarının veritabanından bağımsız testleri.</summary>
public sealed class MigrationRunnerTests
{
    [Fact]
    public async Task Skips_straight_to_latest_from_any_version()
    {
        var steps = Steps(5);
        var session = new FakeSession(applied: new() { [1] = E("c1"), [2] = E("c2") });
        var plan = await new MigrationRunner(steps, TimeProvider.System).MigrateAsync(session, 5, contractGateOpen: true, Ct);
        Assert.Equal(new[] { 3, 4, 5 }, plan.Pending.Select(s => s.Version));
        Assert.True(session.Committed);
    }

    [Fact]
    public async Task Refuses_unknown_contract_step_from_a_newer_server()
    {
        var session = new FakeSession(applied: new() { [1] = E("c1"), [2] = E("c2"), [3] = new AppliedStep("c3", MigrationPhase.Contract) });
        await Assert.ThrowsAsync<SchemaIncompatibleException>(
            () => new MigrationRunner(Steps(2), TimeProvider.System).MigrateAsync(session, 2, true, Ct).AsTask());
    }

    [Fact]
    public async Task Tolerates_unknown_expand_steps_from_a_newer_server()
    {
        // Kademeli yükseltme: yeni düğüm 3. adımı (expand) uyguladı; yeniden başlayan eski düğüm (2 adım bilir) açılabilmeli.
        var session = new FakeSession(applied: new() { [1] = E("c1"), [2] = E("c2"), [3] = E("from-newer-server") });
        var plan = await new MigrationRunner(Steps(2), TimeProvider.System).MigrateAsync(session, 2, true, Ct);
        Assert.Empty(plan.Pending);
        Assert.Equal(3, plan.CurrentVersion);
    }

    [Fact]
    public async Task Refuses_gaps_in_history()
    {
        var session = new FakeSession(applied: new() { [1] = E("c1"), [3] = E("c3") });
        await Assert.ThrowsAsync<SchemaIncompatibleException>(
            () => new MigrationRunner(Steps(3), TimeProvider.System).MigrateAsync(session, 3, true, Ct).AsTask());
    }

    [Fact]
    public void Notx_step_must_be_a_single_statement()
    {
        Assert.Throws<InvalidOperationException>(() => SqlStep.Create(1, "two_notx", "CREATE INDEX CONCURRENTLY a ON t(x); CREATE INDEX CONCURRENTLY b ON t(y);"));
        Assert.False(SqlStep.Create(1, "one_notx", "-- yorum; burada\nCREATE INDEX CONCURRENTLY a ON t(x);").Transactional);
    }

    [Fact]
    public async Task Refuses_when_an_applied_step_changed()
    {
        var session = new FakeSession(applied: new() { [1] = E("tampered") });
        await Assert.ThrowsAsync<SchemaIncompatibleException>(
            () => new MigrationRunner(Steps(2), TimeProvider.System).MigrateAsync(session, 2, true, Ct).AsTask());
    }

    [Fact]
    public async Task Gate_callback_is_evaluated_under_the_lock()
    {
        var steps = new ISchemaStep[] { Step(1), Step(2, MigrationPhase.Contract) };
        var session = new FakeSession();
        bool lockedWhenAsked = false;
        var plan = await new MigrationRunner(steps, TimeProvider.System).MigrateAsync(session, 2, _ =>
        {
            lockedWhenAsked = session.Locked; // ör. canlı üyeler kilit altında okunur
            return ValueTask.FromResult(MigrationRunner.ContractGateClosed);
        }, Ct);
        Assert.True(lockedWhenAsked);
        Assert.Equal(new[] { 1 }, plan.Pending.Select(s => s.Version));
    }

    [Fact]
    public async Task Closed_gate_stops_at_first_contract_step_and_later_steps_wait()
    {
        var steps = new ISchemaStep[] { Step(1), Step(2, MigrationPhase.Contract), Step(3) };
        var plan = await new MigrationRunner(steps, TimeProvider.System).MigrateAsync(new FakeSession(), 3, contractGateOpen: false, Ct);
        Assert.Equal(new[] { 1 }, plan.Pending.Select(s => s.Version));
        Assert.Equal(2, plan.BlockedBy?.Version);
    }

    [Fact]
    public async Task Cluster_gate_applies_contract_steps_only_up_to_the_oldest_live_node()
    {
        // Kademeli yükseltme: en eski canlı düğüm 2. sürümü biliyor; 2. contract uygulanır, 4. contract bekler.
        var steps = new ISchemaStep[] { Step(1), Step(2, MigrationPhase.Contract), Step(3), Step(4, MigrationPhase.Contract), Step(5) };
        int gate = MigrationRunner.ContractGateFor([3, 2, 5]);
        Assert.Equal(2, gate);
        var plan = await new MigrationRunner(steps, TimeProvider.System).MigrateAsync(new FakeSession(), 5, gate, Ct);
        Assert.Equal(new[] { 1, 2, 3 }, plan.Pending.Select(s => s.Version));
        Assert.Equal(4, plan.BlockedBy?.Version);
    }

    [Fact]
    public void Cluster_gate_is_open_when_no_other_node_is_live()
    {
        Assert.Equal(MigrationRunner.ContractGateOpen, MigrationRunner.ContractGateFor([]));
    }

    [Fact]
    public async Task Failed_step_is_not_committed()
    {
        var steps = new ISchemaStep[] { Step(1), new FakeStep(2, MigrationPhase.Expand, fail: true) };
        var session = new FakeSession();
        await Assert.ThrowsAsync<InvalidOperationException>(
            () => new MigrationRunner(steps, TimeProvider.System).MigrateAsync(session, 2, true, Ct).AsTask());
        Assert.False(session.Committed);
    }

    private static AppliedStep E(string checksum) => new(checksum, MigrationPhase.Expand);

    private static ISchemaStep[] Steps(int n) => Enumerable.Range(1, n).Select(v => (ISchemaStep)Step(v)).ToArray();

    private static FakeStep Step(int v, MigrationPhase phase = MigrationPhase.Expand) => new FakeStep(v, phase, fail: false);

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

    private sealed class FakeSession(Dictionary<int, AppliedStep>? applied = null) : ISchemaSession
    {
        private readonly Dictionary<int, AppliedStep> _applied = applied ?? [];

        public bool Committed { get; private set; }

        public bool Locked { get; private set; }

        public ValueTask AcquireLockAsync(CancellationToken ct)
        {
            Locked = true;
            return ValueTask.CompletedTask;
        }

        public ValueTask<IReadOnlyDictionary<int, AppliedStep>> GetAppliedAsync(CancellationToken ct) =>
            ValueTask.FromResult<IReadOnlyDictionary<int, AppliedStep>>(_applied);

        public ValueTask RecordAppliedAsync(ISchemaStep step, TimeSpan duration, CancellationToken ct)
        {
            _applied[step.Version] = new AppliedStep(step.Checksum, step.Phase);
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

/// <summary>
/// Şema kuralları: INVALID index kontrolü gelene kadar _notx adımı eklenmez. Şu an contract adımı yok; contract adımı
/// <c>contract_format_*</c> adını taşır ve sürümü küme biçim düzeyi olur (eski düğümler ayrılınca uygulanır). Yıkıcı bir
/// contract adımı eklenince bu test bilinçli olarak güncellenir.
/// </summary>
public sealed class SchemaPolicyTests
{
    public static TheoryData<string> Adapters => new() { "sqlite", "postgres", "mongo" };

    [Theory]
    [MemberData(nameof(Adapters))]
    public void Contract_steps_are_format_markers_and_no_notx_steps_exist(string adapter)
    {
        var steps = adapter switch
        {
            "sqlite" => Sqlite.SqliteSchema.Steps,
            "postgres" => Postgres.PostgresSchema.Steps,
            _ => Mongo.MongoSchema.Steps,
        };
        Assert.All(steps.Where(s => s.Phase == MigrationPhase.Contract),
            s => Assert.StartsWith("contract_format_", s.Name, StringComparison.Ordinal));
        Assert.All(steps, s => Assert.True(s.Transactional, $"{s.Name}: _notx step needs the INVALID index check first"));
    }
}
