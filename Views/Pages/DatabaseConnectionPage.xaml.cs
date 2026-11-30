using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading.Tasks;
using System.Windows;
using System.Windows.Controls;
using System.Windows.Input;
using Acczite20.Data;
using Acczite20.Services;
using Acczite20.Services.Navigation;
using Microsoft.Data.SqlClient;
using Microsoft.EntityFrameworkCore;
using MongoDB.Bson;
using MongoDB.Driver;
using MySqlConnector;

namespace Acczite20.Views.Pages
{
    /// <summary>
    /// Where the user enters the database to sync into. Whatever is entered here is what the
    /// app connects to; there is no built-in server.
    /// </summary>
    public partial class DatabaseConnectionPage : Page
    {
        private static readonly TimeSpan MongoTestTimeout = TimeSpan.FromSeconds(10);

        private readonly INavigationService _navigationService;
        private readonly MongoService _mongoService;

        public DatabaseConnectionPage(INavigationService navigationService, MongoService mongoService)
        {
            _navigationService = navigationService;
            _mongoService = mongoService;
            InitializeComponent();
            Loaded += DatabaseConnectionPage_Loaded;
        }

        private void DatabaseConnectionPage_Loaded(object sender, RoutedEventArgs e)
        {
            LoadConfig();
            UpdatePanelVisibility();
        }

        private void Back_Click(object sender, RoutedEventArgs e)
        {
            if (NavigationService?.CanGoBack == true) NavigationService.GoBack();
        }

        private void DbTypeComboBox_SelectionChanged(object sender, SelectionChangedEventArgs e)
        {
            UpdatePanelVisibility();
        }

        private string SelectedDbType =>
            DbTypeComboBox?.SelectedItem is ComboBoxItem item
                ? item.Content?.ToString() ?? string.Empty
                : DbTypeComboBox?.Text ?? string.Empty;

        private bool IsMongoSelected =>
            string.Equals(SelectedDbType, DatabaseSettings.MongoDb, StringComparison.OrdinalIgnoreCase);

        private void UpdatePanelVisibility()
        {
            if (SqlPanel == null || MongoPanel == null || DbTypeComboBox == null || CollectionsPanel == null) return;

            CollectionsPanel.Visibility = Visibility.Collapsed;

            if (IsMongoSelected)
            {
                SqlPanel.Visibility = Visibility.Collapsed;
                MongoPanel.Visibility = Visibility.Visible;
                CollectionsHeader.Text = "Available MongoDB Collections";
            }
            else
            {
                SqlPanel.Visibility = Visibility.Visible;
                MongoPanel.Visibility = Visibility.Collapsed;
                CollectionsHeader.Text = "Available SQL Tables";
            }
        }

        private void LoadConfig()
        {
            var saved = DatabaseSettingsStore.Load();
            if (saved == null) return;

            SelectDbType(saved.CanonicalType);
            ServerBox.Text = saved.Server;
            PortBox.Text = saved.Port;
            DatabaseBox.Text = saved.Database;
            UsernameBox.Text = saved.Username;
            PasswordBox.Password = saved.Password;
            MongoUriBox.Text = saved.MongoUri;
        }

        private void SelectDbType(string dbType)
        {
            foreach (var entry in DbTypeComboBox.Items)
            {
                if (entry is ComboBoxItem item &&
                    string.Equals(item.Content?.ToString(), dbType, StringComparison.OrdinalIgnoreCase))
                {
                    DbTypeComboBox.SelectedItem = item;
                    return;
                }
            }
        }

        /// <summary>What the user typed. Only the fields of the chosen type are kept.</summary>
        private DatabaseSettings ReadForm()
        {
            var dbType = SelectedDbType;
            if (string.Equals(dbType, DatabaseSettings.MongoDb, StringComparison.OrdinalIgnoreCase))
            {
                return new DatabaseSettings
                {
                    DbType = DatabaseSettings.MongoDb,
                    MongoUri = MongoUriBox.Text.Trim(),
                };
            }

            return new DatabaseSettings
            {
                DbType = dbType,
                Server = ServerBox.Text.Trim(),
                Port = PortBox.Text.Trim(),
                Database = DatabaseBox.Text.Trim(),
                Username = UsernameBox.Text.Trim(),
                Password = PasswordBox.Password,
            };
        }

        private void SetBusy(bool busy)
        {
            TestButton.IsEnabled = !busy;
            SaveButton.IsEnabled = !busy;
            DbTypeComboBox.IsEnabled = !busy;
            Mouse.OverrideCursor = busy ? Cursors.Wait : null;
        }

        private async void Next_Click(object sender, RoutedEventArgs e)
        {
            var settings = ReadForm();
            var problem = settings.Validate();
            if (problem != null)
            {
                MessageBox.Show(problem, "Validation Error", MessageBoxButton.OK, MessageBoxImage.Warning);
                return;
            }

            SetBusy(true);
            try
            {
                string readyMessage;
                if (settings.IsMongo)
                {
                    var databaseName = settings.ResolveDatabaseName();
                    var client = CreateTestMongoClient(settings);
                    await client.GetDatabase(databaseName).RunCommandAsync((Command<BsonDocument>)"{ping:1}");
                    readyMessage = $"MongoDB database \"{databaseName}\" is reachable.";
                }
                else
                {
                    // Connect with exactly what was entered and add any missing tables.
                    var options = new DbContextOptionsBuilder<AppDbContext>();
                    Infrastructure.DatabaseProviderFactory.Configure(options, settings.CanonicalType, settings.BuildConnectionString());
                    await using var db = new AppDbContext(options.Options);
                    var schema = await DatabaseSchemaService.EnsureSchemaAsync(db);
                    if (!schema.Ok)
                    {
                        MessageBox.Show(schema.Message, "Database Not Ready", MessageBoxButton.OK, MessageBoxImage.Warning);
                        return;
                    }
                    readyMessage = schema.Message;
                }

                DatabaseSettingsStore.Save(settings);
                // Applied now, so the sync and reports use this database without a restart.
                DatabaseSettingsStore.ApplyToSession(settings, SessionManager.Instance);

                MessageBox.Show($"Database settings saved.\n\n{readyMessage}", "Database Configuration", MessageBoxButton.OK, MessageBoxImage.Information);
                _navigationService.NavigateTo(new TallySyncPage(new List<string>(), _navigationService));
            }
            catch (Exception ex)
            {
                MessageBox.Show($"Could not connect with these details, so nothing was saved.\n\n{Describe(ex)}", "Connection Error", MessageBoxButton.OK, MessageBoxImage.Error);
            }
            finally
            {
                SetBusy(false);
            }
        }

        private async void TestConnection_Click(object sender, RoutedEventArgs e)
        {
            var settings = ReadForm();
            var problem = settings.Validate();
            if (problem != null)
            {
                MessageBox.Show(problem, "Validation Error", MessageBoxButton.OK, MessageBoxImage.Warning);
                return;
            }

            CollectionsListBox.Items.Clear();
            SetBusy(true);

            try
            {
                List<string> names;
                if (settings.IsMongo)
                {
                    var databaseName = settings.ResolveDatabaseName();
                    var client = CreateTestMongoClient(settings);
                    var database = client.GetDatabase(databaseName);
                    await database.RunCommandAsync((Command<BsonDocument>)"{ping:1}");
                    CollectionsListBox.Items.Add($"✅ Connected to MongoDB — database \"{databaseName}\"");

                    var cursor = await database.ListCollectionNamesAsync();
                    names = MongoService.FilterRelevantCollections(await cursor.ToListAsync());
                    if (names.Count == 0)
                        CollectionsListBox.Items.Add("ℹ No supported accounting, HR, payroll, products, or inventory collections found.");
                }
                else
                {
                    var (connected, tables, note) = await ListSqlTablesAsync(settings);
                    names = tables;
                    CollectionsListBox.Items.Add(connected
                        ? $"✅ Connected to {settings.CanonicalType} — database \"{settings.Database}\""
                        : $"✅ Reached {settings.CanonicalType} and signed in");
                    if (!string.IsNullOrEmpty(note))
                        CollectionsListBox.Items.Add($"ℹ {note}");
                    else if (names.Count == 0)
                        CollectionsListBox.Items.Add("ℹ No tables yet. Save & Continue creates them.");
                }

                foreach (var name in names)
                    CollectionsListBox.Items.Add($"📁 {name}");

                CollectionsPanel.Visibility = Visibility.Visible;
                MessageBox.Show("Connection established successfully!", "Connection Test", MessageBoxButton.OK, MessageBoxImage.Information);
            }
            catch (Exception ex)
            {
                CollectionsPanel.Visibility = Visibility.Collapsed;
                MessageBox.Show($"Connection failed:\n\n{Describe(ex)}", "Connection Error", MessageBoxButton.OK, MessageBoxImage.Error);
            }
            finally
            {
                SetBusy(false);
            }
        }

        /// <summary>
        /// Lists the tables in the entered database. If the server is reachable and the login
        /// works but the database does not exist yet, says so instead of failing: Save creates it.
        /// </summary>
        private static async Task<(bool Connected, List<string> Tables, string? Note)> ListSqlTablesAsync(DatabaseSettings settings)
        {
            var tables = new List<string>();
            var connectionString = settings.BuildConnectionString();

            if (settings.IsSqlServer)
            {
                try
                {
                    await using var conn = new SqlConnection(connectionString);
                    await conn.OpenAsync();
                    await using var cmd = new SqlCommand("SELECT TABLE_NAME FROM INFORMATION_SCHEMA.TABLES WHERE TABLE_TYPE = 'BASE TABLE' ORDER BY TABLE_NAME", conn);
                    await using var reader = await cmd.ExecuteReaderAsync();
                    while (await reader.ReadAsync())
                        tables.Add(reader.GetString(0));
                    return (true, tables, null);
                }
                catch (SqlException ex) when (ex.Number == 4060) // cannot open database
                {
                    var serverOnly = new SqlConnectionStringBuilder(connectionString) { InitialCatalog = "master" };
                    await using var conn = new SqlConnection(serverOnly.ConnectionString);
                    await conn.OpenAsync();
                    return (false, tables, $"Database \"{settings.Database}\" does not exist yet (or this login cannot open it). Save & Continue will try to create it.");
                }
            }

            try
            {
                await using var conn = new MySqlConnection(connectionString);
                await conn.OpenAsync();
                await using var cmd = new MySqlCommand("SHOW TABLES", conn);
                await using var reader = await cmd.ExecuteReaderAsync();
                while (await reader.ReadAsync())
                    tables.Add(reader.GetString(0));
                return (true, tables, null);
            }
            catch (MySqlException ex) when (ex.ErrorCode == MySqlErrorCode.UnknownDatabase)
            {
                var serverOnly = new MySqlConnectionStringBuilder(connectionString) { Database = string.Empty };
                await using var conn = new MySqlConnection(serverOnly.ConnectionString);
                await conn.OpenAsync();
                return (false, tables, $"Database \"{settings.Database}\" does not exist yet. Save & Continue will create it.");
            }
        }

        private static MongoClient CreateTestMongoClient(DatabaseSettings settings)
        {
            var clientSettings = MongoClientSettings.FromConnectionString(settings.BuildConnectionString());
            clientSettings.ServerSelectionTimeout = MongoTestTimeout;
            clientSettings.ConnectTimeout = MongoTestTimeout;
            return new MongoClient(clientSettings);
        }

        /// <summary>The error text, without echoing a connection string that may hold the password.</summary>
        private static string Describe(Exception ex)
        {
            var message = ex.GetBaseException().Message;
            if (message.Contains("mongodb://", StringComparison.OrdinalIgnoreCase) ||
                message.Contains("mongodb+srv://", StringComparison.OrdinalIgnoreCase) ||
                message.Contains("Password=", StringComparison.OrdinalIgnoreCase) ||
                message.Contains("Pwd=", StringComparison.OrdinalIgnoreCase))
            {
                return "Invalid connection details provided.";
            }

            return message.Length > 600 ? message[..600] + "…" : message;
        }
    }
}
