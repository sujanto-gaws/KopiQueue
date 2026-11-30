using KopiQueue.Cli;
using KopiQueue.EntityFrameworkCore;
using KopiQueue.Migrations;
using KopiQueue.SqlServer.Migrations;
using KopiQueue.TestInfrastructure;
using Microsoft.Data.SqlClient;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Migrations;
using Migration = Microsoft.EntityFrameworkCore.Migrations.Migration;

namespace KopiQueue.SqlServer.Tests.Migrations;

/// <summary>
/// KopiQueue's schema in EF Core migrations, and the <c>kopi</c> tool, on a real SQL Server (plan task 6.7: FR-MIG-03,
/// FR-MIG-04).
/// </summary>
public sealed class SqlServerSchemaToolsTests(SqlServerFixture db) : IClassFixture<SqlServerFixture>
{
    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Fact]
    public async Task EF_Core_installs_what_the_migrator_installs_and_removes_it()
    {
        db.SkipIfUnavailable();
        var reference = await ReferenceAsync();
        var migrator = Migrator("ef_new");
        await using var context = new SchemaContext(new DbContextOptionsBuilder<SchemaContext>()
            .UseSqlServer(db.ConnectionString, o => o.MigrationsHistoryTable("history", "ef_history")).Options);

        await context.Database.MigrateAsync(Ct);

        Assert.True((await migrator.ValidateAsync(Ct)).IsCurrent);
        Assert.Equal(await ObjectsAsync(reference), await ObjectsAsync("ef_new"));

        await context.GetService<IMigrator>().MigrateAsync(Migration.InitialDatabase, Ct);

        Assert.Equal(0, (await migrator.ValidateAsync(Ct)).CurrentVersion);
        Assert.Empty(await db.TablesAsync("ef_new"));
    }

    /// <summary>The session starts as sqlcmd's does, with QUOTED_IDENTIFIER off, which the script must put right.</summary>
    [Fact]
    public async Task The_SQL_from_get_builds_what_the_migrator_builds_and_removes_it()
    {
        db.SkipIfUnavailable();
        var reference = await ReferenceAsync();
        var schema = await db.CreateSchemaAsync();

        await RunScriptAsync(await GetAsync(schema));

        Assert.True((await Migrator(schema).ValidateAsync(Ct)).IsCurrent);
        Assert.Equal(await ObjectsAsync(reference), await ObjectsAsync(schema));

        await RunScriptAsync(await GetAsync(schema, "--direction", "down", "--target", "0"));
        Assert.Empty(await db.TablesAsync(schema));
    }

    [Fact]
    public async Task The_tool_migrates_lists_and_validates()
    {
        db.SkipIfUnavailable();
        var schema = await db.CreateSchemaAsync();

        await RunAsync(schema, 1, "pending", "validate");
        await RunAsync(schema, 0, "Nothing was changed.", "migrate", "up", "--dry-run");
        await RunAsync(schema, 0, "from version 0 to 1.", "migrate", "up");
        await RunAsync(schema, 0, "initial schema", "migrate", "list");
        await RunAsync(schema, 0, "is current at version 1", "validate");
        await RunAsync(schema, 0, "from version 1 to 0.", "migrate", "down", "--target", "0");
    }

    private KopiMigrator Migrator(string schema) =>
        new SqlServerDriver(db.ConnectionString, new SqlServerDriverOptions { Schema = schema }).CreateMigrator();

    /// <summary>A new schema installed by <see cref="KopiMigrator"/>.</summary>
    private async Task<string> ReferenceAsync()
    {
        var schema = await db.CreateSchemaAsync();
        await Migrator(schema).MigrateAsync(MigrationDirection.Up, cancellationToken: Ct);
        return schema;
    }

    /// <summary>The schema's tables, constraints, columns and indexes.</summary>
    private Task<List<string>> ObjectsAsync(string schema) => db.StringsAsync(
        """
        SELECT x.line FROM (
          SELECT CONCAT(o.type COLLATE Latin1_General_100_BIN2, '|', o.name COLLATE Latin1_General_100_BIN2) AS line
          FROM sys.objects o WHERE o.schema_id = SCHEMA_ID(@schema)
          UNION ALL
          SELECT CONCAT('column|', t.name COLLATE Latin1_General_100_BIN2, '|', c.name COLLATE Latin1_General_100_BIN2,
                        '|', c.system_type_id, '|', c.max_length, '|', c.is_nullable, '|', c.is_computed)
          FROM sys.columns c JOIN sys.tables t ON t.object_id = c.object_id WHERE t.schema_id = SCHEMA_ID(@schema)
          UNION ALL
          SELECT CONCAT('index|', t.name COLLATE Latin1_General_100_BIN2, '|', i.name COLLATE Latin1_General_100_BIN2,
                        '|', i.is_unique, '|', i.filter_definition COLLATE Latin1_General_100_BIN2)
          FROM sys.indexes i JOIN sys.tables t ON t.object_id = i.object_id WHERE t.schema_id = SCHEMA_ID(@schema)
        ) x ORDER BY x.line
        """,
        new SqlParameter("@schema", schema));

    private static async Task<string> GetAsync(string schema, params string[] args)
    {
        using var output = new StringWriter();
        using var error = new StringWriter();
        var code = await new KopiCli(output, error, _ => null).RunAsync(
            ["migrate", "get", "--provider", "sqlserver", "--schema", schema, .. args], Ct);
        Assert.Equal((0, ""), (code, error.ToString()));
        return output.ToString();
    }

    private async Task RunScriptAsync(string script)
    {
        await using var connection = await db.OpenConnectionAsync(Ct);
        foreach (var batch in SqlServerMigrationDriver.SplitBatches("SET QUOTED_IDENTIFIER OFF;\nGO\n" + script))
        {
            await using var command = new SqlCommand(batch, connection);
            await command.ExecuteNonQueryAsync(Ct);
        }
    }

    /// <summary>Runs a command, which must exit with <paramref name="expectedCode"/> and print <paramref name="expected"/>. A failure shows what it printed.</summary>
    private async Task RunAsync(string schema, int expectedCode, string expected, params string[] args)
    {
        using var text = new StringWriter();
        var code = await new KopiCli(text, text, name => name == KopiCli.ConnectionVariable ? db.ConnectionString : null)
            .RunAsync([.. args, "--provider", "sqlserver", "--schema", schema], Ct);
        Assert.True(
            code == expectedCode && text.ToString().Contains(expected, StringComparison.Ordinal),
            $"Expected exit code {expectedCode} and '{expected}', but got {code} and: {text}");
    }

    public sealed class SchemaContext(DbContextOptions<SchemaContext> options) : DbContext(options);

    [DbContext(typeof(SchemaContext))]
    [Migration("20260101000000_" + nameof(InstallLatest))]
    public sealed class InstallLatest : Migration
    {
        protected override void Up(MigrationBuilder migrationBuilder)
        {
            migrationBuilder.EnsureSchema("ef_new");
            migrationBuilder.AddKopiQueueSchema(version: 1, schema: "ef_new");
        }

        protected override void Down(MigrationBuilder migrationBuilder) =>
            migrationBuilder.RemoveKopiQueueSchema(version: 1, schema: "ef_new");
    }
}
