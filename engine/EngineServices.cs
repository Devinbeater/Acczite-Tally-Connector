using Acczite.Engine.Rpc;
using Acczite20.Data;
using Acczite20.Infrastructure;
using Acczite20.Services;
using Acczite20.Services.Analytics;
using Acczite20.Services.Authentication;
using Acczite20.Services.Dashboard;
using Acczite20.Services.Explorer;
using Acczite20.Services.History;
using Acczite20.Services.Integration;
using Acczite20.Services.Reports;
using Acczite20.Services.Sync;
using Acczite20.Services.Tally;
using Microsoft.EntityFrameworkCore;

namespace Acczite.Engine;

/// <summary>
/// Service registration. Mirrors App.ConfigureServices in the WPF app, without windows and pages.
/// Keep the two in step when a service is added or its lifetime changes.
/// </summary>
public static class EngineServices
{
    public static void Configure(IServiceCollection services)
    {
        services.AddSingleton<HttpClient>();
        services.AddSingleton<IAuthenticationService, AuthenticationService>();
        services.AddSingleton<SessionPersistenceService>();
        services.AddSingleton<OrganizationContextService>();
        services.AddSingleton<SessionManager>(_ => SessionManager.Instance);

        services.AddSingleton<MongoClientProvider>();
        services.AddSingleton<MongoService>();
        services.AddSingleton<IMongoProjector, MongoProjector>();
        services.AddScoped<ISyncMetadataService, SyncMetadataService>();
        services.AddScoped<IMasterRepository, MasterRepository>();
        services.AddScoped<DeadLetterReplayService>();

        // Business logic
        services.AddTransient<DashboardService>();
        services.AddTransient<DaybookService>();
        services.AddTransient<VoucherExplorerService>();
        services.AddTransient<LedgerExplorerService>();
        services.AddTransient<TrialBalanceService>();
        services.AddTransient<GstReportService>();
        services.AddTransient<InventoryExplorerService>();
        services.AddTransient<HrService>();
        services.AddTransient<AdminService>();
        services.AddTransient<PandLService>();
        services.AddTransient<BalanceSheetService>();
        services.AddTransient<FinancialHealthService>();
        services.AddTransient<LedgerDrillDownService>();

        // Analytics and integrity
        services.AddScoped<ITimelineService, TimelineService>();
        services.AddScoped<ICustomerRiskService, CustomerRiskService>();
        services.AddScoped<IFinancialAnalysisService, FinancialAnalysisService>();
        services.AddSingleton<IGlobalSearchService, GlobalSearchService>();
        services.AddScoped<IBusinessPulseService, BusinessPulseService>();
        services.AddScoped<IReportingService, ReportingService>();
        services.AddScoped<IEntityMappingService, EntityMappingService>();
        services.AddScoped<IMernIntegrationService, MernIntegrationService>();

        // Sync
        services.AddSingleton<TallyXmlService>();
        services.AddSingleton<TallyCompanyService>();
        services.AddSingleton<TallyXmlParser>();
        services.AddSingleton<SyncStateMonitor>();
        services.AddSingleton<TallyOdbcImporter>();
        services.AddScoped<TallyMasterSyncService>();
        services.AddSingleton<ISyncLockProvider, LocalSyncLockProvider>();
        services.AddSingleton<ISyncControlService, SyncControlService>();
        services.AddScoped<TallySyncOrchestrator>();
        services.AddScoped<MasterDataCache>();
        services.AddScoped<BulkInsertHandler>();
        services.AddScoped<LedgerSnapshotService>();
        services.AddSingleton<IntegrationEventDispatcher>();
        services.AddSingleton<TallySyncHostedService>();

        services.AddDbContext<AppDbContext>(options =>
        {
            var dbType = SessionManager.Instance.SelectedDatabaseType;
            var connStr = SessionManager.Instance.ConnectionString;

            if (!string.IsNullOrWhiteSpace(dbType) && !string.IsNullOrWhiteSpace(connStr))
                DatabaseProviderFactory.Configure(options, dbType, connStr);
            else
                options.UseInMemoryDatabase("AccziteFallback"); // nothing configured yet
        });

        // Engine-only pieces
        services.AddSingleton<ConfigStore>();
        services.AddSingleton<EventHub>();
        services.AddSingleton<MonitorBridge>();
        services.AddSingleton<BackgroundWork>();
        services.AddSingleton<SyncRunner>();
        services.AddSingleton<SessionFacade>();
        services.AddSingleton<Licensing.LicenceService>();
        services.AddSingleton(BuildRpcRegistry());
    }

    private static RpcRegistry BuildRpcRegistry() => new RpcRegistry()
        .Add<DashboardService>()
        .Add<DaybookService>()
        .Add<VoucherExplorerService>()
        .Add<LedgerExplorerService>()
        .Add<TrialBalanceService>()
        .Add<GstReportService>()
        .Add<InventoryExplorerService>()
        .Add<HrService>()
        .Add<AdminService>()
        .Add<PandLService>()
        .Add<BalanceSheetService>()
        .Add<FinancialHealthService>()
        .Add<LedgerDrillDownService>()
        .Add<ITimelineService>()
        .Add<ICustomerRiskService>()
        .Add<IFinancialAnalysisService>()
        .Add<IGlobalSearchService>()
        .Add<IBusinessPulseService>()
        .Add<IReportingService>()
        .Add<IEntityMappingService>()
        .Add<IMernIntegrationService>()
        .Add<DeadLetterReplayService>()
        .Add<ISyncMetadataService>()
        .Add<TallyCompanyService>();
}
