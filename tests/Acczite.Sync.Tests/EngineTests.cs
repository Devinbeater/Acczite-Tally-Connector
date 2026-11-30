using Acczite20.Services;
using Acczite20.Services.Sync;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.Logging.Abstractions;
using MySqlConnector;
using Xunit;

namespace Acczite.Sync.Tests;

public class DatabaseSettingsTests
{
    private const string Tricky = "p;a=s's\"w0rd";

    [Fact]
    public void MySql_connection_string_keeps_a_password_with_separators()
    {
        var s = new DatabaseSettings { DbType = "mysql", Server = "db.example.com", Port = "3307", Database = "acc", Username = "u", Password = Tricky };
        Assert.Null(s.Validate());
        Assert.Equal("MySQL", s.CanonicalType);
        var b = new MySqlConnectionStringBuilder(s.BuildConnectionString());
        Assert.Equal((Tricky, 3307u, "db.example.com", "acc"), (b.Password, b.Port, b.Server, b.Database));
    }

    [Fact]
    public void Sql_server_without_a_login_uses_windows_authentication()
    {
        var b = new SqlConnectionStringBuilder(new DatabaseSettings { DbType = "SQL Server", Server = "localhost", Port = "1433", Database = "acc" }.BuildConnectionString());
        Assert.True(b.IntegratedSecurity);
        Assert.Equal("localhost,1433", b.DataSource);
    }

    [Theory]
    [InlineData("PostgreSQL", "x", "y", "")]
    [InlineData("MySQL", "", "y", "")]
    [InlineData("MySQL", "x", "y", "abc")]
    public void Unusable_settings_are_rejected(string type, string server, string db, string port) =>
        Assert.NotNull(new DatabaseSettings { DbType = type, Server = server, Database = db, Port = port }.Validate());

    [Fact]
    public void Mongo_database_comes_from_the_uri()
    {
        Assert.Equal("tenant", new DatabaseSettings { DbType = "MongoDB", MongoUri = "mongodb://h:1/tenant?authSource=admin" }.ResolveDatabaseName());
        Assert.Equal("acczite_master", new DatabaseSettings { DbType = "MongoDB", MongoUri = "mongodb://h:1" }.ResolveDatabaseName());
    }
}

public class TallyEndpointTests
{
    [Theory]
    [InlineData("127.0.0.1", 9000, "http://127.0.0.1:9000/", true)]
    [InlineData("", 9000, "http://127.0.0.1:9000/", true)]
    [InlineData("localhost", 9100, "http://localhost:9100/", true)]
    [InlineData("10.0.0.5", 9000, "http://10.0.0.5:9000/", false)]
    [InlineData("fe80::1", 9000, "http://[fe80::1]:9000/", false)]
    [InlineData("http://tally.example.com", 9000, "http://tally.example.com:9000/", false)]
    [InlineData("https://tally.example.com", 9000, "https://tally.example.com/", false)]
    [InlineData("https://tally.example.com:8443/tally", 9000, "https://tally.example.com:8443/tally", false)]
    public void Host_or_url_becomes_the_tally_address(string host, int port, string url, bool local)
    {
        var e = TallyXmlService.BuildTallyEndpoint(host, port);
        Assert.Equal(url, e.Url);
        Assert.Equal(local, e.IsLocal);
        Assert.Null(e.BasicAuth);
    }

    [Fact]
    public void Credentials_in_the_url_become_basic_auth_not_part_of_the_address()
    {
        var e = TallyXmlService.BuildTallyEndpoint("https://sync:s3cr%40t@tally.example.com", 9000);
        Assert.Equal("https://tally.example.com/", e.Url);
        Assert.Equal(Convert.ToBase64String(System.Text.Encoding.UTF8.GetBytes("sync:s3cr@t")), e.BasicAuth);
    }
}

public class SchedulerTests
{
    [Fact]
    public void Windows_are_whole_days_that_grow_when_quiet_and_halve_when_dense()
    {
        var s = new VoucherSyncChunkScheduler(initialDays: 7, linesBatchSize: 50, densityLimit: 2000);
        Assert.Equal(7, s.WindowDays);
        s.Adjust(0, overloaded: false);
        s.Adjust(0, overloaded: false);
        Assert.Equal(14, s.WindowDays);
        for (int i = 0; i < 10; i++) s.Adjust(0, overloaded: false);
        Assert.Equal(VoucherSyncChunkScheduler.MaxDays, s.WindowDays);
        s.Adjust(5000, overloaded: true);
        Assert.Equal(15, s.WindowDays);
        s.ActivateSafeMode();
        Assert.Equal(1, s.WindowDays);
        Assert.False(s.CanShrink);
    }
}

public class SyncControlTests
{
    [Fact]
    public async Task Pause_then_cancel_does_not_jam_the_next_sync()
    {
        var control = new SyncControlService();
        var org = Guid.NewGuid();
        var first = Guid.NewGuid();
        Assert.True(control.TryStart(org, SyncOwner.Manual, first));
        control.GetState(org).Status = SyncLifecycle.Running;

        await control.PauseAsync(org);
        Assert.False(control.TryStart(org, SyncOwner.HostedService, Guid.NewGuid())); // paused run still owns the org

        control.CancelSync(org);
        control.Complete(org, first, SyncLifecycle.Cancelled);

        Assert.True(control.TryStart(org, SyncOwner.Manual, Guid.NewGuid()));
        var gate = control.GetState(org).PauseGate;
        Assert.True(await gate.WaitAsync(TimeSpan.FromSeconds(1))); // not left taken
        gate.Release();
    }
}

public class SyncPermissionTests
{
    private sealed class DenyGate : ISyncPermissionGate
    {
        public int Calls;
        public ValueTask<SyncPermission> CheckAsync(Guid organizationId, SyncOwner owner, CancellationToken ct)
        {
            Calls++;
            return ValueTask.FromResult(SyncPermission.Block("licence expired"));
        }
    }

    private sealed class ThrowingGate : ISyncPermissionGate
    {
        public ValueTask<SyncPermission> CheckAsync(Guid organizationId, SyncOwner owner, CancellationToken ct) =>
            throw new InvalidOperationException("licence server exploded");
    }

    private static (TallySyncOrchestrator orchestrator, SyncStateMonitor monitor, SyncControlService control) Build(ISyncPermissionGate gate)
    {
        var monitor = new SyncStateMonitor();
        var control = new SyncControlService();
        var orchestrator = new TallySyncOrchestrator(
            NullLogger<TallySyncOrchestrator>.Instance, new TallyXmlService(monitor), new TallyXmlParser(), monitor,
            null!, null!, null!, new LocalSyncLockProvider(), null!, null!, null!, control, gate);
        return (orchestrator, monitor, control);
    }

    [Theory]
    [InlineData(SyncOwner.Manual)]
    [InlineData(SyncOwner.HostedService)]
    public async Task A_blocked_sync_never_starts_for_any_entry_point(SyncOwner owner)
    {
        var gate = new DenyGate();
        var (orchestrator, monitor, control) = Build(gate);
        var org = Guid.NewGuid();
        SessionManager.Instance.OrganizationId = org;
        SessionManager.Instance.SelectedDatabaseType = "MySQL";
        SessionManager.Instance.ConnectionString = "Server=x;Database=y";

        var result = await orchestrator.RunSyncCycleInternalAsync(Guid.NewGuid(), CancellationToken.None, owner: owner);

        Assert.Equal(SyncRunResult.Failed, result);
        Assert.Equal(1, gate.Calls);
        Assert.StartsWith("Sync blocked: licence expired", monitor.FailureReason);
        Assert.Equal("licence expired", orchestrator.LastBlockReason);
        Assert.Null(control.GetState(org).CurrentRunId); // the run never took the organisation
    }

    [Fact]
    public async Task A_gate_that_throws_blocks_instead_of_allowing()
    {
        var (orchestrator, monitor, _) = Build(new ThrowingGate());
        SessionManager.Instance.OrganizationId = Guid.NewGuid();
        SessionManager.Instance.SelectedDatabaseType = "MySQL";
        SessionManager.Instance.ConnectionString = "Server=x;Database=y";

        var result = await orchestrator.RunSyncCycleInternalAsync(Guid.NewGuid(), CancellationToken.None, owner: SyncOwner.Manual);

        Assert.Equal(SyncRunResult.Failed, result);
        Assert.StartsWith("Sync blocked:", monitor.FailureReason);
    }
}
