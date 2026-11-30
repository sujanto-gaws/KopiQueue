using System.Globalization;
using KopiQueue.Migrations;

namespace KopiQueue.SqlServer.Migrations;

/// <summary>Renders the SQL Server <c>main</c> line as SQL (FR-MIG-03, FR-MIG-04).</summary>
/// <remarks><c>KopiQueue.EntityFrameworkCore</c> finds this class by name: keep its name, namespace and constructor.</remarks>
internal sealed class SqlServerMigrationDialect : MigrationDialect
{
    public override IReadOnlyList<Migration> Migrations => SqlServerMigrationDriver.MainLine;

    public override string DefaultTablePrefix => SqlServerMigrationDriver.DefaultTablePrefix;

    public override string BatchSeparator => "GO";

    /// <summary>
    /// What <see cref="SqlServerSessionCheck"/> requires of a session. SqlClient's defaults are right, but sqlcmd turns
    /// QUOTED_IDENTIFIER off, which indexes on computed columns and filtered indexes don't allow.
    /// </summary>
    public override string SessionSettings =>
        """
        SET ANSI_NULLS, ANSI_PADDING, ANSI_WARNINGS, ARITHABORT, CONCAT_NULL_YIELDS_NULL, QUOTED_IDENTIFIER ON;
        SET NUMERIC_ROUNDABORT OFF;
        """;

    protected override string QualifySchema(string? schema) => QuoteIdentifier(schema ?? SqlServerMigrationDriver.DefaultSchema) + ".";

    protected override string QuoteIdentifier(string identifier) => SqlServerIdentifiers.Quote(identifier);

    protected override string RecordVersion(string migrationTable, Migration migration, MigrationDirection direction)
    {
        var version = migration.Version.ToString(CultureInfo.InvariantCulture);
        return direction == MigrationDirection.Up
            ? $"INSERT INTO {migrationTable} (line, version) VALUES (N'{migration.Line}', {version});"
            : $"DELETE FROM {migrationTable} WHERE line = N'{migration.Line}' AND version = {version};";
    }

    protected override IReadOnlyList<string> SplitBatches(string sql) => SqlServerMigrationDriver.SplitBatches(sql);
}
