using System.Globalization;
using KopiQueue.Migrations;

namespace KopiQueue.Npgsql.Migrations;

/// <summary>Renders the PostgreSQL <c>main</c> line as SQL (FR-MIG-03, FR-MIG-04).</summary>
/// <remarks><c>KopiQueue.EntityFrameworkCore</c> finds this class by name: keep its name, namespace and constructor.</remarks>
internal sealed class NpgsqlMigrationDialect : MigrationDialect
{
    /// <summary>The main version that gives the migration table its <c>line</c> column (see <see cref="NpgsqlMigrationDriver"/>).</summary>
    private const int LineColumnVersion = 5;

    public override IReadOnlyList<Migration> Migrations => NpgsqlMigrationDriver.MainLine;

    public override string DefaultTablePrefix => NpgsqlMigrationDriver.DefaultTablePrefix;

    protected override string QualifySchema(string? schema) => schema is null ? string.Empty : QuoteIdentifier(schema) + ".";

    protected override string QuoteIdentifier(string identifier) => NpgsqlMigrationDriver.QuoteIdentifier(identifier);

    /// <summary>
    /// The row is written after an up script and removed before a down one. Both times the table has the shape that
    /// <paramref name="migration"/>'s own version leaves, so the version alone decides the statement.
    /// </summary>
    protected override string RecordVersion(string migrationTable, Migration migration, MigrationDirection direction)
    {
        var version = migration.Version.ToString(CultureInfo.InvariantCulture);
        var hasLine = migration.Version >= LineColumnVersion;
        if (direction == MigrationDirection.Up)
        {
            return hasLine
                ? $"INSERT INTO {migrationTable} (line, version) VALUES ('{migration.Line}', {version});"
                : $"INSERT INTO {migrationTable} (version) VALUES ({version});";
        }

        return hasLine
            ? $"DELETE FROM {migrationTable} WHERE line = '{migration.Line}' AND version = {version};"
            : $"DELETE FROM {migrationTable} WHERE version = {version};";
    }

    /// <summary>
    /// One command for the script and its row: PostgreSQL runs a command's statements as one transaction when there is
    /// no other, so a version that runs outside the caller's transaction (<see cref="MigrationScript.CommitAfter"/>) is
    /// still all or nothing. A script that can't run in a transaction must stay a command of its own.
    /// </summary>
    protected override IReadOnlyList<string> WithRecord(
        IReadOnlyList<string> batches, string record, MigrationDirection direction, bool inTransaction) =>
        inTransaction
            ? [string.Join("\n", base.WithRecord(batches, record, direction, inTransaction))]
            : base.WithRecord(batches, record, direction, inTransaction);
}
