using System.Globalization;

namespace KopiQueue.Migrations;

/// <summary>One migration as SQL for someone else to run: <c>kopi migrate get</c> (FR-MIG-03) or an EF Core migration (FR-MIG-04).</summary>
/// <param name="Version">The migration's version.</param>
/// <param name="Name">The migration's name.</param>
/// <param name="Direction">Up or down.</param>
/// <param name="Batches">What to send, one command each, in order. Includes recording the version in the migration table.</param>
/// <param name="InTransaction"><c>false</c> when the batches must not run in a transaction (<see cref="MigrationScript.InTransaction"/>).</param>
/// <param name="CommitAfter">Whether it must be committed before any later version runs (<see cref="MigrationScript.CommitAfter"/>).</param>
internal sealed record RenderedMigration(
    int Version, string Name, MigrationDirection Direction, IReadOnlyList<string> Batches, bool InTransaction, bool CommitAfter);

/// <summary>
/// Renders a database's <c>main</c> line as SQL without connecting to it. Each driver package has one, next to its
/// <see cref="IMigrationDriver"/>.
/// </summary>
/// <remarks>
/// The SQL records each version as <see cref="IMigrationSession.ExecuteAsync"/> does. A schema installed with another tool
/// then looks the same to <see cref="KopiMigrator"/>, which can validate it and migrate it further.
/// </remarks>
internal abstract class MigrationDialect
{
    /// <summary>The line's migrations, versions 1..N.</summary>
    public abstract IReadOnlyList<Migration> Migrations { get; }

    /// <summary>The table prefix when none is given.</summary>
    public abstract string DefaultTablePrefix { get; }

    /// <summary>A line that ends a batch in a script file (<c>GO</c>), or <c>null</c> when scripts have no batches.</summary>
    public virtual string? BatchSeparator => null;

    /// <summary>A batch that gives a script's session the settings the schema needs, or <c>null</c> when any session will do.</summary>
    public virtual string? SessionSettings => null;

    /// <summary>The latest version.</summary>
    public int LatestVersion => Migrations.Count;

    /// <summary>Renders the migrations between two versions, in the order to run them.</summary>
    /// <param name="direction">Up or down.</param>
    /// <param name="fromVersion">The version the schema is at (0: not installed).</param>
    /// <param name="toVersion">The version to end at (0: removed).</param>
    /// <param name="schema">The schema, or <c>null</c> for the driver's default.</param>
    /// <param name="tablePrefix">The table prefix, or <c>null</c> for the driver's default.</param>
    /// <exception cref="ArgumentException">The versions don't fit the direction or the line, or a name is not allowed.</exception>
    public IReadOnlyList<RenderedMigration> Render(
        MigrationDirection direction, int fromVersion, int toVersion, string? schema, string? tablePrefix)
    {
        var up = direction == MigrationDirection.Up;
        var (low, high) = up ? (fromVersion, toVersion) : (toVersion, fromVersion);
        if (low < 0 || high > LatestVersion || low >= high)
        {
            throw new ArgumentException(string.Create(
                CultureInfo.InvariantCulture,
                $"Cannot migrate {(up ? "up" : "down")} from version {fromVersion} to {toVersion}: versions go from 0 to {LatestVersion}, the latest this library knows, and the target must be {(up ? "higher" : "lower")}."));
        }

        var qualifier = QualifySchema(SchemaIdentifiers.ValidateSchema(schema));
        var prefix = SchemaIdentifiers.ValidatePrefix(tablePrefix ?? DefaultTablePrefix);
        var migrationTable = qualifier + QuoteIdentifier(prefix + "migration");

        var selected = Migrations.Where(m => m.Version > low && m.Version <= high);
        var rendered = new List<RenderedMigration>(high - low);
        foreach (var migration in up ? selected : selected.Reverse())
        {
            var script = migration.For(direction);
            var batches = SplitBatches(MigrationTemplate.Render(script.Sql, qualifier, prefix));
            var record = RecordVersion(migrationTable, migration, direction);
            rendered.Add(new RenderedMigration(
                migration.Version, migration.Name, direction, WithRecord(batches, record, direction, script.InTransaction),
                script.InTransaction, script.CommitAfter));
        }

        return rendered;
    }

    /// <summary>The quoted schema and a dot, or the driver's default for <c>null</c>. The name is already validated.</summary>
    protected abstract string QualifySchema(string? schema);

    /// <summary>Quotes an identifier.</summary>
    protected abstract string QuoteIdentifier(string identifier);

    /// <summary>The statement that adds (up) or removes (down) the version's row. Up runs it after the script, down before.</summary>
    protected abstract string RecordVersion(string migrationTable, Migration migration, MigrationDirection direction);

    /// <summary>Splits a script into the commands to send.</summary>
    protected virtual IReadOnlyList<string> SplitBatches(string sql) => [sql];

    /// <summary>Puts the version's statement after an up script or before a down one, as a batch of its own.</summary>
    protected virtual IReadOnlyList<string> WithRecord(
        IReadOnlyList<string> batches, string record, MigrationDirection direction, bool inTransaction) =>
        direction == MigrationDirection.Up ? [.. batches, record] : [record, .. batches];
}
