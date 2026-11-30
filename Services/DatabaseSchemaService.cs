using System;
using System.Collections.Generic;
using System.Data;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Acczite20.Data;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Storage;

namespace Acczite20.Services
{
    /// <summary>
    /// Creates the app's tables in the SQL database the user entered. It only ever adds:
    /// it never drops, alters or empties a table.
    /// </summary>
    public static class DatabaseSchemaService
    {
        public sealed record SchemaResult(bool Ok, string Message);

        public static async Task<SchemaResult> EnsureSchemaAsync(AppDbContext db, CancellationToken ct = default)
        {
            if (!db.Database.IsRelational())
                return new SchemaResult(true, "No SQL tables are needed for this database type.");

            var creator = db.GetService<IRelationalDatabaseCreator>();

            if (!await creator.ExistsAsync(ct))
            {
                await creator.CreateAsync(ct);
                await creator.CreateTablesAsync(ct);
                return new SchemaResult(true, "Created the database and all Acczite tables.");
            }

            var wanted = db.Model.GetEntityTypes()
                .Select(t => t.GetTableName())
                .Where(name => !string.IsNullOrWhiteSpace(name))
                .Select(name => name!)
                .Distinct(StringComparer.OrdinalIgnoreCase)
                .ToList();

            var existing = await GetExistingTablesAsync(db, ct);
            var missing = wanted.Where(name => !existing.Contains(name)).ToList();

            if (missing.Count == 0)
            {
                var upgrades = await ApplyCompatibilityUpgradesAsync(db, ct);
                return new SchemaResult(true, upgrades.Count == 0
                    ? "All Acczite tables are already in this database."
                    : "All Acczite tables are present. Updated from an older version: " + string.Join("; ", upgrades) + ".");
            }

            if (missing.Count == wanted.Count)
            {
                await creator.CreateTablesAsync(ct);
                return new SchemaResult(true, $"Created {wanted.Count} Acczite tables in this database.");
            }

            // Some tables exist and some don't: an older or partial Acczite schema. Creating the
            // rest blindly could clash with what is there, so stop and say what is missing.
            var shown = string.Join(", ", missing.Take(10));
            var more = missing.Count > 10 ? $" and {missing.Count - 10} more" : string.Empty;
            return new SchemaResult(false,
                $"This database has some Acczite tables but is missing {missing.Count}: {shown}{more}. " +
                "Use an empty database, or one this app created, so the tables can be set up.");
        }

        /// <summary>
        /// Brings a database created by an earlier build up to the current rules. Each step looks
        /// at the live schema first and only changes what is still in the old form, so running it
        /// again changes nothing. No rows are read, changed or removed.
        ///   1. SyncMetadataRecords no longer has a foreign key to Companies (per-organisation
        ///      rows use CompanyId = empty, which the key rejected).
        ///   2. The (OrganizationId, VoucherNumber, VoucherDate) voucher index is no longer unique
        ///      (Tally numbers each voucher type separately: "Sales 1" and "Receipt 1" on one day).
        ///   3. LedgerEntries.LedgerGroup accepts NULL.
        /// </summary>
        public static async Task<List<string>> ApplyCompatibilityUpgradesAsync(AppDbContext db, CancellationToken ct = default)
        {
            var done = new List<string>();
            if (!db.Database.IsRelational()) return done;

            var isMySql = db.Database.IsMySql();
            var connection = db.Database.GetDbConnection();
            var openedHere = connection.State != ConnectionState.Open;
            if (openedHere) await connection.OpenAsync(ct);

            try
            {
                async Task<List<string>> Strings(string sql)
                {
                    var result = new List<string>();
                    await using var cmd = connection.CreateCommand();
                    cmd.CommandText = sql;
                    await using var reader = await cmd.ExecuteReaderAsync(ct);
                    while (await reader.ReadAsync(ct))
                        result.Add(reader.IsDBNull(0) ? string.Empty : Convert.ToString(reader.GetValue(0)) ?? string.Empty);
                    return result;
                }

                async Task Run(string sql)
                {
                    await using var cmd = connection.CreateCommand();
                    cmd.CommandText = sql;
                    await cmd.ExecuteNonQueryAsync(ct);
                }

                const string VoucherIndex = "IX_Vouchers_OrganizationId_VoucherNumber_VoucherDate";

                if (isMySql)
                {
                    // 1. Foreign key SyncMetadataRecords.CompanyId → Companies
                    foreach (var fk in await Strings(
                        "SELECT CONSTRAINT_NAME FROM information_schema.KEY_COLUMN_USAGE WHERE TABLE_SCHEMA = DATABASE() " +
                        "AND TABLE_NAME = 'SyncMetadataRecords' AND COLUMN_NAME = 'CompanyId' AND REFERENCED_TABLE_NAME = 'Companies'"))
                    {
                        await Run($"ALTER TABLE `SyncMetadataRecords` DROP FOREIGN KEY `{fk.Replace("`", "``")}`");
                        done.Add($"removed foreign key {fk}");
                    }

                    // 2. Unique voucher-number index
                    var nonUnique = await Strings(
                        "SELECT NON_UNIQUE FROM information_schema.STATISTICS WHERE TABLE_SCHEMA = DATABASE() " +
                        $"AND TABLE_NAME = 'Vouchers' AND INDEX_NAME = '{VoucherIndex}' LIMIT 1");
                    if (nonUnique.Count == 1 && nonUnique[0] == "0")
                    {
                        await Run($"ALTER TABLE `Vouchers` DROP INDEX `{VoucherIndex}`, ADD INDEX `{VoucherIndex}` (`OrganizationId`, `VoucherNumber`, `VoucherDate`)");
                        done.Add("voucher-number index no longer unique");
                    }

                    // 3. LedgerEntries.LedgerGroup NOT NULL
                    var nullable = await Strings(
                        "SELECT IS_NULLABLE FROM information_schema.COLUMNS WHERE TABLE_SCHEMA = DATABASE() " +
                        "AND TABLE_NAME = 'LedgerEntries' AND COLUMN_NAME = 'LedgerGroup'");
                    if (nullable.Count == 1 && nullable[0].Equals("NO", StringComparison.OrdinalIgnoreCase))
                    {
                        await Run("ALTER TABLE `LedgerEntries` MODIFY COLUMN `LedgerGroup` longtext CHARACTER SET utf8mb4 NULL");
                        done.Add("LedgerEntries.LedgerGroup accepts empty values");
                    }
                }
                else
                {
                    // SQL Server
                    foreach (var fk in await Strings(
                        "SELECT fk.name FROM sys.foreign_keys fk " +
                        "JOIN sys.foreign_key_columns fkc ON fkc.constraint_object_id = fk.object_id " +
                        "WHERE fk.parent_object_id = OBJECT_ID(N'dbo.SyncMetadataRecords') " +
                        "AND fk.referenced_object_id = OBJECT_ID(N'dbo.Companies') " +
                        "AND COL_NAME(fkc.parent_object_id, fkc.parent_column_id) = N'CompanyId'"))
                    {
                        await Run($"ALTER TABLE [dbo].[SyncMetadataRecords] DROP CONSTRAINT [{fk.Replace("]", "]]")}]");
                        done.Add($"removed foreign key {fk}");
                    }

                    var unique = await Strings(
                        $"SELECT CAST(is_unique AS int) FROM sys.indexes WHERE object_id = OBJECT_ID(N'dbo.Vouchers') AND name = N'{VoucherIndex}'");
                    if (unique.Count == 1 && unique[0] == "1")
                    {
                        await Run($"DROP INDEX [{VoucherIndex}] ON [dbo].[Vouchers]; " +
                                  $"CREATE INDEX [{VoucherIndex}] ON [dbo].[Vouchers] ([OrganizationId], [VoucherNumber], [VoucherDate])");
                        done.Add("voucher-number index no longer unique");
                    }

                    var nullable = await Strings(
                        "SELECT CAST(is_nullable AS int) FROM sys.columns WHERE object_id = OBJECT_ID(N'dbo.LedgerEntries') AND name = N'LedgerGroup'");
                    if (nullable.Count == 1 && nullable[0] == "0")
                    {
                        await Run("ALTER TABLE [dbo].[LedgerEntries] ALTER COLUMN [LedgerGroup] nvarchar(max) NULL");
                        done.Add("LedgerEntries.LedgerGroup accepts empty values");
                    }
                }
            }
            finally
            {
                if (openedHere) await connection.CloseAsync();
            }

            return done;
        }

        private static async Task<HashSet<string>> GetExistingTablesAsync(AppDbContext db, CancellationToken ct)
        {
            var tables = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
            var connection = db.Database.GetDbConnection();
            var openedHere = connection.State != ConnectionState.Open;
            if (openedHere)
                await connection.OpenAsync(ct);

            try
            {
                await using var command = connection.CreateCommand();
                command.CommandText = db.Database.IsMySql()
                    ? "SELECT TABLE_NAME FROM INFORMATION_SCHEMA.TABLES WHERE TABLE_TYPE = 'BASE TABLE' AND TABLE_SCHEMA = DATABASE()"
                    : "SELECT TABLE_NAME FROM INFORMATION_SCHEMA.TABLES WHERE TABLE_TYPE = 'BASE TABLE'";

                await using var reader = await command.ExecuteReaderAsync(ct);
                while (await reader.ReadAsync(ct))
                    tables.Add(reader.GetString(0));
            }
            finally
            {
                if (openedHere)
                    await connection.CloseAsync();
            }

            return tables;
        }
    }
}
