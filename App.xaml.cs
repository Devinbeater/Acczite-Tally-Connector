using System;
using System.Windows;
using Microsoft.Extensions.DependencyInjection;
using Acczite20.Views;
using Acczite20.Views.Pages;
using Acczite20.Services.Navigation;
using Acczite20.Data;
using Acczite20.Services;
using Acczite20.Services.Sync;
using Acczite20.Services.Integration;
using Acczite20.Services.History;
using Acczite20.Services.Analytics;
using MongoDB.Driver;
using MongoDB.Bson;
using Microsoft.EntityFrameworkCore;
using Acczite20.Services.Dashboard;
using Acczite20.Services.Explorer;
using Acczite20.Services.Reports;
using System.Collections.Generic;
using System.Threading.Tasks;
using System.Windows.Threading;
using Microsoft.Extensions.Configuration;
using System.Net.Http;
using Acczite20.Services.Authentication;
using Acczite20.Services.Tally;
using System.Runtime.InteropServices;

namespace Acczite20
{
    public partial class App : Application
    {
        public static new App Current => (App)Application.Current;
        public IServiceProvider ServiceProvider { get; private set; }
        public static INavigationService? NavigationService { get; private set; }

        public App()
        {
            LogBreadcrumb("App constructor started");
            InitializeComponent();
            var services = new ServiceCollection();
            ConfigureServices(services);
            ServiceProvider = services.BuildServiceProvider();

            // Wire EventBus to subscribers
            LogBreadcrumb("Registering event subscribers");
            EventQueueSubscriber.RegisterAll(ServiceProvider);
            TimelineEventSubscriber.RegisterAll(ServiceProvider);

            // Route EventBus handler errors to the crash log instead of silently swallowing them
            Core.Events.EventBus.OnHandlerError = (eventTypeName, correlationId, ex) =>
                LogBreadcrumb($"[EventBus] Handler error — event={eventTypeName} correlationId={correlationId} error={ex.Message}");

            DispatcherUnhandledException += OnDispatcherUnhandledException;
            AppDomain.CurrentDomain.UnhandledException += OnUnhandledException;
            TaskScheduler.UnobservedTaskException += OnUnobservedTaskException;
            LogBreadcrumb("App constructor finished");
        }

        private void ConfigureServices(IServiceCollection services)
        {
            LoadSessionConfig();

            var configuration = new ConfigurationBuilder()
                .SetBasePath(AppDomain.CurrentDomain.BaseDirectory)
                .AddJsonFile("appsettings.json", optional: true, reloadOnChange: true)
                .Build();
            services.AddSingleton<IConfiguration>(configuration);

            services.AddSingleton<HttpClient>();
            services.AddSingleton<IAuthenticationService, AuthenticationService>();
            services.AddSingleton<SessionPersistenceService>();
            services.AddSingleton<OrganizationContextService>();
            
            services.AddSingleton<SessionManager>(sp => SessionManager.Instance);

            // MongoDB is used only when the user saved a MongoDB connection; there is no built-in server.
            services.AddSingleton<MongoClientProvider>();
            services.AddSingleton<MongoService>();
            services.AddSingleton<IMongoProjector, MongoProjector>();
            services.AddScoped<ISyncMetadataService, SyncMetadataService>();
            services.AddScoped<IMasterRepository, MasterRepository>();
            services.AddScoped<DeadLetterReplayService>();

            // View Models / Pages
            services.AddSingleton<MainWindow>();
            services.AddSingleton<INavigationService>(provider =>
            {
                var mainWindow = provider.GetRequiredService<MainWindow>();
                return new NavigationService(mainWindow.MainFrame, provider);
            });

            services.AddTransient<LoginPage>();
            services.AddTransient<RegisterPage>();
            services.AddTransient<MainPage>();
            services.AddTransient<DashboardPage>();
            services.AddTransient<VoucherExplorerPage>();
            services.AddTransient<LedgerExplorerPage>();
            services.AddTransient<TrialBalancePage>();
            services.AddTransient<ReportsPage>();
            services.AddTransient<SettingsPage>();
            services.AddTransient<LogsPage>();
            services.AddTransient<DatabaseConnectionPage>();
            services.AddTransient<TallySyncPage>(sp => new TallySyncPage(new System.Collections.Generic.List<string>(), sp.GetRequiredService<INavigationService>()));
            services.AddTransient<TallyExecutePage>(sp => new TallyExecutePage(new System.Collections.Generic.List<string>(), new System.Collections.Generic.List<string>(), sp.GetRequiredService<INavigationService>()));
            services.AddTransient<TableSelectionPage>(sp => new TableSelectionPage(string.Empty, sp.GetRequiredService<INavigationService>()));
            services.AddTransient<SubscriptionPage>();
            services.AddTransient<SyncMonitorPage>();
            services.AddTransient<InventoryExplorerPage>();
            services.AddTransient<GstReportingPage>();
            services.AddTransient<ProfitAndLossPage>();
            services.AddTransient<BalanceSheetPage>();
            services.AddTransient<HrManagementPage>();
            services.AddTransient<AdminInventoryPage>();
            services.AddTransient<ExecutiveDashboardPage>();
            services.AddTransient<UnifiedSyncPage>();
            services.AddTransient<GlobalSearchPage>();
            services.AddTransient<MappingReviewPage>();
            services.AddTransient<TimelinePage>();
            services.AddTransient<RiskMonitorPage>();
            services.AddTransient<ComparativePandLPage>();
            services.AddTransient<AnomalyDetectionPage>();
            services.AddTransient<DaybookPage>();

            // Business Logic Services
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
            
            // Advanced Analytics & Integrity
            services.AddScoped<ITimelineService, TimelineService>();
            services.AddScoped<ICustomerRiskService, CustomerRiskService>();
            services.AddScoped<IFinancialAnalysisService, FinancialAnalysisService>();
            services.AddSingleton<IGlobalSearchService, GlobalSearchService>();
            services.AddScoped<IBusinessPulseService, BusinessPulseService>();
            services.AddScoped<IReportingService, ReportingService>();
            services.AddScoped<IEntityMappingService, EntityMappingService>();
            services.AddScoped<IMernIntegrationService, MernIntegrationService>();

            // Sync Module Services
            services.AddSingleton<TallyXmlService>();
            services.AddSingleton<TallyCompanyService>();
            services.AddSingleton<TallyXmlParser>();
            services.AddSingleton<SyncStateMonitor>();
            services.AddSingleton<TallyOdbcImporter>();
            services.AddScoped<TallyMasterSyncService>();
            services.AddSingleton<ISyncLockProvider, LocalSyncLockProvider>();
            services.AddSingleton<ISyncControlService, SyncControlService>();
            services.AddScoped<TallySyncOrchestrator>();
            services.AddScoped<Acczite20.Infrastructure.MasterDataCache>();
            services.AddScoped<Acczite20.Infrastructure.BulkInsertHandler>();
            services.AddScoped<Acczite20.Services.Sync.LedgerSnapshotService>();
            
            // Background Event Dispatcher
            services.AddSingleton<IntegrationEventDispatcher>();

            services.AddDbContext<AppDbContext>(options =>
            {
                var dbType = SessionManager.Instance.SelectedDatabaseType;
                var connStr = SessionManager.Instance.ConnectionString;
                
                if (!string.IsNullOrWhiteSpace(dbType) && !string.IsNullOrWhiteSpace(connStr)) 
                {
                    Acczite20.Infrastructure.DatabaseProviderFactory.Configure(options, dbType, connStr);
                }
                else
                {
                    // Fallback to avoid crash during resolution
                    options.UseInMemoryDatabase("AccziteFallback");
                }
            });

            // Background Services
            services.AddSingleton<TallySyncHostedService>();
            services.AddLogging();
        }

        private void LoadSessionConfig()
        {
            try
            {
                // Only the connection the user saved on the Database Configuration page.
                DatabaseSettingsStore.ApplySavedToSession();
                var dbType = SessionManager.Instance.SelectedDatabaseType;
                LogBreadcrumb(string.IsNullOrWhiteSpace(dbType)
                    ? "No database configured yet"
                    : $"Database configured: {dbType}");
            }
            catch (Exception ex)
            {
                LogBreadcrumb($"LoadSessionConfig failed: {ex.Message}");
            }
        }

        /// <summary>
        /// Makes sure the app's tables exist in the saved SQL database. Runs off the UI thread and
        /// only logs; the Database Configuration page reports problems to the user.
        /// </summary>
        private void EnsureSqlSchemaInBackground()
        {
            var dbType = SessionManager.Instance.SelectedDatabaseType;
            if (string.IsNullOrWhiteSpace(dbType) || string.Equals(dbType, DatabaseSettings.MongoDb, StringComparison.OrdinalIgnoreCase))
                return;

            _ = Task.Run(async () =>
            {
                try
                {
                    using var scope = ServiceProvider.CreateScope();
                    var db = scope.ServiceProvider.GetRequiredService<AppDbContext>();
                    var result = await DatabaseSchemaService.EnsureSchemaAsync(db);
                    LogBreadcrumb($"Schema check ({dbType}): {result.Message}");
                }
                catch (Exception ex)
                {
                    LogBreadcrumb($"Schema check ({dbType}) failed: {ex.Message}");
                }
            });
        }

        protected override void OnStartup(StartupEventArgs e)
        {
            LogBreadcrumb("OnStartup started");
            try { SetCurrentProcessExplicitAppUserModelID("Acczite.Enterprise.SyncHub.20"); } catch { }
            base.OnStartup(e);
            ModernWpf.ThemeManager.Current.ApplicationTheme = ModernWpf.ApplicationTheme.Light;
            ShutdownMode = ShutdownMode.OnExplicitShutdown;

            try
            {
                if (ServiceProvider == null)
                {
                    LogBreadcrumb("Fatal: ServiceProvider is null");
                    MessageBox.Show("❌ Dependency Injection not initialized.", "Fatal Error", MessageBoxButton.OK, MessageBoxImage.Error);
                    Shutdown(-1);
                    return;
                }

                LogBreadcrumb("Showing StartupWindow");
                var startupWindow = new StartupWindow();
                bool? startupResult = startupWindow.ShowDialog();

                LogBreadcrumb($"StartupWindow result: {startupResult}");
                if (startupResult == true)
                {
                    // Restore User Session before showing MainWindow
                    LogBreadcrumb("Restoring session");
                    var persistence = ServiceProvider.GetRequiredService<SessionPersistenceService>();
                    RestoreSession(persistence);

                    LogBreadcrumb("Resolving MainWindow");
                    var mainWindow = ServiceProvider.GetRequiredService<MainWindow>();
                    Application.Current.MainWindow = mainWindow;
                    NavigationService = ServiceProvider.GetRequiredService<INavigationService>();
                    ShutdownMode = ShutdownMode.OnMainWindowClose;
                    
                    LogBreadcrumb("Showing MainWindow");
                    mainWindow.Show();

                    EnsureSqlSchemaInBackground();

                    // Start Background Sync
                    var syncService = ServiceProvider.GetRequiredService<TallySyncHostedService>();
                    _ = syncService.StartAsync(CancellationToken.None);

                    // Start Mongo Projector Loops (Consumption + Fallback Drainer)
                    var projector = ServiceProvider.GetRequiredService<IMongoProjector>();
                    _ = projector.ProcessQueueAsync(CancellationToken.None);
                    _ = projector.DrainFallbackQueueAsync(CancellationToken.None);
                }
                else
                {
                    LogBreadcrumb("Shutting down (StartupResult != true)");
                    Shutdown();
                }
            }
            catch (Exception ex)
            {
                LogCrash(ex, "OnStartup Exception");
                MessageBox.Show($"🚨 Application failed to start:\n{ex}", "Startup Exception", MessageBoxButton.OK, MessageBoxImage.Error);
                Shutdown(-1);
            }
        }

        private void RestoreSession(SessionPersistenceService persistence)
        {
            var session = SessionManager.Instance;
            if (session.IsAuthenticated && !string.IsNullOrWhiteSpace(session.JwtToken))
            {
                return;
            }

            // Sync wait is acceptable here during startup splash
            var sessionData = persistence.LoadSessionAsync().GetAwaiter().GetResult();
            if (sessionData != null && !string.IsNullOrEmpty(sessionData.Token))
            {
                session.JwtToken = sessionData.Token;
                session.IsAuthenticated = true;
                session.Username = sessionData.Username;
                session.Authority = sessionData.Authority;
                session.IsTrialExpired = sessionData.IsTrialExpired;

                if (Guid.TryParse(sessionData.UserId, out var uid)) session.UserId = uid;
                session.UserObjectId = sessionData.UserObjectId;

                if (Guid.TryParse(sessionData.OrganizationId, out var oid))
                    session.OrganizationId = oid;
                else if (!string.IsNullOrWhiteSpace(sessionData.OrganizationObjectId))
                    session.OrganizationId = ToDeterministicGuid(sessionData.OrganizationObjectId);
                session.OrganizationObjectId = sessionData.OrganizationObjectId;
                session.OrganizationName = sessionData.OrganizationName;
            }
        }

        private void OnDispatcherUnhandledException(object sender, DispatcherUnhandledExceptionEventArgs e)
        {
            LogCrash(e.Exception, "DispatcherUnhandledException");
            MessageBox.Show($"Unexpected UI error:\n{e.Exception}", "Unhandled Exception", MessageBoxButton.OK, MessageBoxImage.Error);
            e.Handled = true;
        }

        private void OnUnhandledException(object? sender, UnhandledExceptionEventArgs e)
        {
            if (e.ExceptionObject is Exception ex)
            {
                LogCrash(ex, "UnhandledException");
                MessageBox.Show($"Unexpected fatal error:\n{ex}", "Unhandled Exception", MessageBoxButton.OK, MessageBoxImage.Error);
            }
        }

        private void OnUnobservedTaskException(object? sender, UnobservedTaskExceptionEventArgs e)
        {
            LogCrash(e.Exception, "UnobservedTaskException");
            e.SetObserved();
        }

        public void LogBreadcrumb(string msg)
        {
            try
            {
                var logMsg = $"[{DateTime.Now:HH:mm:ss.fff}] TRACE: {msg}\n";
                System.IO.File.AppendAllText("trace.log", logMsg);
            }
            catch { }
        }

        public void LogCrash(Exception ex, string type)
        {
            try
            {
                var logMsg = $"[{DateTime.Now}] {type}: {ex.ToString()}\n\n";
                System.IO.File.AppendAllText("crash.log", logMsg);
                LogBreadcrumb($"CRASH LOGGED: {type}");
            }
            catch { }
        }

        [DllImport("shell32.dll", SetLastError = true)]
        private static extern int SetCurrentProcessExplicitAppUserModelID([MarshalAs(UnmanagedType.LPWStr)] string appId);

        private static Guid ToDeterministicGuid(string input)
        {
            using var sha = System.Security.Cryptography.SHA256.Create();
            var hash = sha.ComputeHash(System.Text.Encoding.UTF8.GetBytes(input));
            var guidBytes = new byte[16];
            Array.Copy(hash, guidBytes, 16);
            guidBytes[6] = (byte)((guidBytes[6] & 0x0F) | 0x50);
            guidBytes[8] = (byte)((guidBytes[8] & 0x3F) | 0x80);
            return new Guid(guidBytes);
        }
    }
}
