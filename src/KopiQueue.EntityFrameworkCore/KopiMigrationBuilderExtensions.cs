using KopiQueue.Migrations;
using Microsoft.EntityFrameworkCore.Migrations;

namespace KopiQueue.EntityFrameworkCore;

/// <summary>
/// Installs, upgrades and removes KopiQueue's schema in an application's EF Core migrations (FR-MIG-04). The database is
/// the migration's provider: Npgsql's needs the <c>KopiQueue.Npgsql</c> package, SQL Server's <c>KopiQueue.SqlServer</c>.
/// </summary>
/// <remarks>
/// <para>
/// Always name the version, so that a migration does the same whatever version of KopiQueue runs it. To upgrade later,
/// add another migration that continues from the version the last one installed. Each version is also recorded in
/// KopiQueue's own migration table, so <see cref="KopiMigrator"/> and <c>kopi validate</c> see the schema as installed.
/// </para>
/// <para>
/// These methods don't take KopiQueue's migration lock, which is for <see cref="KopiMigrator"/>. Don't run both at once.
/// </para>
/// <para>
/// <b>PostgreSQL:</b> version 4 adds an enum value that version 6 uses, and PostgreSQL needs it committed in between. So
/// EF Core commits what came before version 4, runs version 4 on its own, and continues in a new transaction. If a later
/// step fails, versions 1 to 4 stay applied although EF Core hasn't recorded its migration. Before trying again, go back
/// to the version the migration starts from, for example with <c>kopi migrate down --target 0</c>, and undo whatever
/// else the EF Core migration did before this call. Keeping this call in a migration of its own makes that simple.
/// </para>
/// </remarks>
/// <example>
/// <code>
/// protected override void Up(MigrationBuilder migrationBuilder) => migrationBuilder.AddKopiQueueSchema(version: 8);
///
/// protected override void Down(MigrationBuilder migrationBuilder) => migrationBuilder.RemoveKopiQueueSchema(version: 8);
/// </code>
/// </example>
public static class KopiMigrationBuilderExtensions
{
    private const string NpgsqlProvider = "Npgsql.EntityFrameworkCore.PostgreSQL";
    private const string SqlServerProvider = "Microsoft.EntityFrameworkCore.SqlServer";

    /// <summary>Migrates KopiQueue's schema up to <paramref name="version"/>.</summary>
    /// <param name="migrationBuilder">The migration's builder.</param>
    /// <param name="version">The version to end at.</param>
    /// <param name="fromVersion">The version the schema is at. Default: 0, not installed.</param>
    /// <param name="schema">The schema, as in the driver's options. It must exist: call <c>EnsureSchema</c> first. <c>null</c> uses the driver's default.</param>
    /// <param name="tablePrefix">The table prefix, as in the driver's options. <c>null</c> uses the driver's default.</param>
    /// <returns><paramref name="migrationBuilder"/>, for chaining.</returns>
    /// <exception cref="ArgumentException">The versions are out of range, or the schema name or table prefix is not allowed.</exception>
    /// <exception cref="NotSupportedException">The migration's provider is neither Npgsql's nor SQL Server's.</exception>
    /// <exception cref="InvalidOperationException">The KopiQueue driver package for the provider is missing.</exception>
    public static MigrationBuilder AddKopiQueueSchema(
        this MigrationBuilder migrationBuilder, int version, int fromVersion = 0, string? schema = null, string? tablePrefix = null) =>
        Migrate(migrationBuilder, MigrationDirection.Up, fromVersion, version, schema, tablePrefix);

    /// <summary>
    /// Migrates KopiQueue's schema down from <paramref name="version"/>: the reverse of <see cref="AddKopiQueueSchema"/>
    /// with the same versions. Going down to 0 deletes every job.
    /// </summary>
    /// <param name="migrationBuilder">The migration's builder.</param>
    /// <param name="version">The version the schema is at.</param>
    /// <param name="toVersion">The version to end at. Default: 0, which removes the schema's tables and their jobs.</param>
    /// <param name="schema">The schema, as in the driver's options. It isn't dropped. <c>null</c> uses the driver's default.</param>
    /// <param name="tablePrefix">The table prefix, as in the driver's options. <c>null</c> uses the driver's default.</param>
    /// <returns><paramref name="migrationBuilder"/>, for chaining.</returns>
    /// <exception cref="ArgumentException">The versions are out of range, or the schema name or table prefix is not allowed.</exception>
    /// <exception cref="NotSupportedException">The migration's provider is neither Npgsql's nor SQL Server's.</exception>
    /// <exception cref="InvalidOperationException">The KopiQueue driver package for the provider is missing.</exception>
    public static MigrationBuilder RemoveKopiQueueSchema(
        this MigrationBuilder migrationBuilder, int version, int toVersion = 0, string? schema = null, string? tablePrefix = null) =>
        Migrate(migrationBuilder, MigrationDirection.Down, version, toVersion, schema, tablePrefix);

    private static MigrationBuilder Migrate(
        MigrationBuilder migrationBuilder, MigrationDirection direction, int fromVersion, int toVersion, string? schema, string? tablePrefix)
    {
        ArgumentNullException.ThrowIfNull(migrationBuilder);
        foreach (var migration in Dialect(migrationBuilder.ActiveProvider).Render(direction, fromVersion, toVersion, schema, tablePrefix))
        {
            foreach (var batch in migration.Batches)
            {
                migrationBuilder.Sql(batch, suppressTransaction: !migration.InTransaction || migration.CommitAfter);
            }
        }

        return migrationBuilder;
    }

    /// <summary>
    /// The dialect in the provider's driver package. This package references only the core (design §2), so it finds
    /// the class by name. The names are constants, so the trimmer keeps the classes.
    /// </summary>
    private static MigrationDialect Dialect(string? provider)
    {
        var (package, dialect) = provider switch
        {
            NpgsqlProvider => ("KopiQueue.Npgsql", Create(Type.GetType("KopiQueue.Npgsql.Migrations.NpgsqlMigrationDialect, KopiQueue.Npgsql"))),
            SqlServerProvider => ("KopiQueue.SqlServer", Create(Type.GetType("KopiQueue.SqlServer.Migrations.SqlServerMigrationDialect, KopiQueue.SqlServer"))),
            _ => throw new NotSupportedException(
                $"KopiQueue has no schema for the EF Core provider '{provider}': use {NpgsqlProvider} or {SqlServerProvider}."),
        };

        return dialect ?? throw new InvalidOperationException(
            $"This migration needs the {package} package, at the same version as KopiQueue.EntityFrameworkCore. Add it to the project that runs the migrations.");
    }

    private static MigrationDialect? Create(
        [System.Diagnostics.CodeAnalysis.DynamicallyAccessedMembers(System.Diagnostics.CodeAnalysis.DynamicallyAccessedMemberTypes.PublicParameterlessConstructor)]
        Type? type) =>
        type is null ? null : Activator.CreateInstance(type) as MigrationDialect;
}
