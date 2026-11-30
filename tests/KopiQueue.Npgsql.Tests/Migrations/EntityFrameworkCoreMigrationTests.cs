using KopiQueue.EntityFrameworkCore;
using KopiQueue.Migrations;
using KopiQueue.TestInfrastructure;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Migrations;
using Npgsql;
using Migration = Microsoft.EntityFrameworkCore.Migrations.Migration;

namespace KopiQueue.Npgsql.Tests.Migrations;

/// <summary>KopiQueue's schema in EF Core migrations, with the Npgsql provider (plan task 6.7: FR-MIG-04).</summary>
public sealed class EntityFrameworkCoreMigrationTests(PostgresFixture db) : IClassFixture<PostgresFixture>
{
    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Fact]
    public async Task A_new_schema_matches_the_migrators_and_can_be_removed()
    {
        db.SkipIfUnavailable();
        await using var ds = db.CreateDataSource();
        var expected = await ReferenceAsync(ds, "ef_new_reference", "jobs_");
        var migrator = new NpgsqlDriver(ds, new NpgsqlDriverOptions { Schema = "ef_new", TablePrefix = "jobs_" }).CreateMigrator();
        await using var context = new NewSchemaContext(Options<NewSchemaContext>("ef_new_history"));

        await context.Database.MigrateAsync(Ct);

        Assert.Equal(expected, CatalogSnapshot.Lines(await CatalogSnapshot.TakeAsync(ds, "ef_new", Ct)));
        Assert.True((await migrator.ValidateAsync(Ct)).IsCurrent);
        Assert.Empty((await migrator.MigrateAsync(MigrationDirection.Up, cancellationToken: Ct)).Steps);

        await context.GetService<IMigrator>().MigrateAsync(Migration.InitialDatabase, Ct);

        Assert.Equal(0, (await migrator.ValidateAsync(Ct)).CurrentVersion);
        Assert.Equal(0L, await TableCountAsync(ds, "ef_new"));
    }

    /// <summary>
    /// Version 4's enum value must be committed before version 6. PostgreSQL 17 and later let that pass for a type
    /// created in the same transaction, so this starts from version 3, where every version of PostgreSQL insists.
    /// </summary>
    [Fact]
    public async Task An_upgrade_across_version_4_works_in_the_default_schema()
    {
        db.SkipIfUnavailable();
        await using var ds = db.CreateDataSource();
        var expected = await ReferenceAsync(ds, "ef_upgrade_reference", "river_");
        var migrator = new NpgsqlDriver(ds).CreateMigrator();
        await using var context = new UpgradeContext(Options<UpgradeContext>("ef_upgrade_history"));
        var efMigrator = context.GetService<IMigrator>();

        await efMigrator.MigrateAsync(nameof(InstallVersion3), Ct);
        Assert.Equal(3, (await migrator.ValidateAsync(Ct)).CurrentVersion);

        await efMigrator.MigrateAsync(nameof(UpgradeToVersion8), Ct);
        Assert.True((await migrator.ValidateAsync(Ct)).IsCurrent);
        Assert.Equal(expected, CatalogSnapshot.Lines(await CatalogSnapshot.TakeAsync(ds, "public", Ct)));

        await efMigrator.MigrateAsync(nameof(InstallVersion3), Ct);
        Assert.Equal(3, (await migrator.ValidateAsync(Ct)).CurrentVersion);
    }

    [Fact]
    public void Only_version_4_runs_outside_the_migrations_transaction()
    {
        var builder = new MigrationBuilder("Npgsql.EntityFrameworkCore.PostgreSQL");

        builder.AddKopiQueueSchema(version: 8);

        var operations = builder.Operations.Cast<Microsoft.EntityFrameworkCore.Migrations.Operations.SqlOperation>();
        Assert.Equal([false, false, false, true, false, false, false, false], operations.Select(o => o.SuppressTransaction));
    }

    [Fact]
    public void Invalid_calls_are_refused()
    {
        var builder = new MigrationBuilder("Npgsql.EntityFrameworkCore.PostgreSQL");

        Assert.Throws<ArgumentException>(() => builder.AddKopiQueueSchema(version: 9));
        Assert.Throws<ArgumentException>(() => builder.AddKopiQueueSchema(version: 8, fromVersion: 8));
        Assert.Throws<ArgumentException>(() => builder.AddKopiQueueSchema(version: 8, fromVersion: -1));
        Assert.Throws<ArgumentException>(() => builder.RemoveKopiQueueSchema(version: 3, toVersion: 4));
        Assert.Throws<ArgumentException>(() => builder.AddKopiQueueSchema(version: 8, schema: "a;b"));
        Assert.Throws<ArgumentException>(() => builder.AddKopiQueueSchema(version: 8, tablePrefix: "Bad"));
        Assert.Empty(builder.Operations);

        var sqlite = Assert.Throws<NotSupportedException>(() =>
            new MigrationBuilder("Microsoft.EntityFrameworkCore.Sqlite").AddKopiQueueSchema(version: 8));
        Assert.Contains("Sqlite", sqlite.Message, StringComparison.Ordinal);
    }

    private DbContextOptions<TContext> Options<TContext>(string historySchema)
        where TContext : DbContext =>
        new DbContextOptionsBuilder<TContext>()
            .UseNpgsql(db.ConnectionString, o => o.MigrationsHistoryTable("history", historySchema))
            .Options;

    /// <summary>The catalog of a schema installed by <see cref="KopiMigrator"/>.</summary>
    private static async Task<string[]> ReferenceAsync(NpgsqlDataSource ds, string schema, string prefix)
    {
        await using (var command = ds.CreateCommand($"CREATE SCHEMA {schema}"))
        {
            await command.ExecuteNonQueryAsync(Ct);
        }

        await new NpgsqlDriver(ds, new NpgsqlDriverOptions { Schema = schema, TablePrefix = prefix }).CreateMigrator()
            .MigrateAsync(MigrationDirection.Up, cancellationToken: Ct);
        return CatalogSnapshot.Lines(await CatalogSnapshot.TakeAsync(ds, schema, Ct));
    }

    private static async Task<object?> TableCountAsync(NpgsqlDataSource ds, string schema)
    {
        await using var command = ds.CreateCommand($"SELECT count(*) FROM pg_tables WHERE schemaname = '{schema}'");
        return await command.ExecuteScalarAsync(Ct);
    }

    public sealed class NewSchemaContext(DbContextOptions<NewSchemaContext> options) : DbContext(options);

    [DbContext(typeof(NewSchemaContext))]
    [Migration("20260101000000_" + nameof(InstallLatest))]
    public sealed class InstallLatest : Migration
    {
        protected override void Up(MigrationBuilder migrationBuilder)
        {
            migrationBuilder.EnsureSchema("ef_new");
            migrationBuilder.AddKopiQueueSchema(version: 8, schema: "ef_new", tablePrefix: "jobs_");
        }

        protected override void Down(MigrationBuilder migrationBuilder) =>
            migrationBuilder.RemoveKopiQueueSchema(version: 8, schema: "ef_new", tablePrefix: "jobs_");
    }

    public sealed class UpgradeContext(DbContextOptions<UpgradeContext> options) : DbContext(options);

    [DbContext(typeof(UpgradeContext))]
    [Migration("20260101000000_" + nameof(InstallVersion3))]
    public sealed class InstallVersion3 : Migration
    {
        protected override void Up(MigrationBuilder migrationBuilder) => migrationBuilder.AddKopiQueueSchema(version: 3);

        protected override void Down(MigrationBuilder migrationBuilder) => migrationBuilder.RemoveKopiQueueSchema(version: 3);
    }

    [DbContext(typeof(UpgradeContext))]
    [Migration("20260102000000_" + nameof(UpgradeToVersion8))]
    public sealed class UpgradeToVersion8 : Migration
    {
        protected override void Up(MigrationBuilder migrationBuilder) => migrationBuilder.AddKopiQueueSchema(version: 8, fromVersion: 3);

        protected override void Down(MigrationBuilder migrationBuilder) => migrationBuilder.RemoveKopiQueueSchema(version: 8, toVersion: 3);
    }
}
