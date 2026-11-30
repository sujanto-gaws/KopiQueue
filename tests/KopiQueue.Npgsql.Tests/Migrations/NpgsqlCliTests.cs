using KopiQueue.Cli;
using KopiQueue.TestInfrastructure;
using Npgsql;

namespace KopiQueue.Npgsql.Tests.Migrations;

/// <summary>The <c>kopi</c> tool on a real PostgreSQL (plan task 6.7: FR-MIG-03).</summary>
public sealed class NpgsqlCliTests(PostgresFixture db) : IClassFixture<PostgresFixture>
{
    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Fact]
    public async Task Migrates_lists_and_validates()
    {
        db.SkipIfUnavailable();
        await using var ds = db.CreateDataSource();
        await ExecuteAsync(ds, "CREATE SCHEMA cli");

        await RunAsync(1, "versions 1 to 8 are pending", "validate");
        await RunAsync(0, "from version 0 to 8. Nothing was changed.", "migrate", "up", "--dry-run");
        await RunAsync(0, "from version 0 to 6.", "migrate", "up", "--target", "6");
        await RunAsync(0, "7        pending              notification outbox", "migrate", "list");
        await RunAsync(0, "Migrated up: 8 (job id autoincrement)", "migrate", "up");
        await RunAsync(0, "Nothing to do: the schema is at version 8.", "migrate", "up", "--lock-timeout", "5");
        await RunAsync(0, "is current at version 8", "validate");
        await RunAsync(1, "kopi: The database is at version 8, above the up target 2", "migrate", "up", "--target", "2");
        await RunAsync(0, "from version 8 to 0.", "migrate", "down", "--target", "0");
    }

    [Fact]
    public async Task A_failed_connection_is_reported_without_the_password()
    {
        db.SkipIfUnavailable();
        var connection = new NpgsqlConnectionStringBuilder(db.ConnectionString) { Port = 1, Password = "s3cret-value", Timeout = 2 }.ConnectionString;
        using var output = new StringWriter();
        using var error = new StringWriter();

        var code = await new KopiCli(output, error, _ => null).RunAsync(["validate", "--provider", "postgres", "--connection", connection], Ct);

        Assert.Equal((1, ""), (code, output.ToString()));
        Assert.StartsWith("kopi: ", error.ToString(), StringComparison.Ordinal);
        Assert.DoesNotContain("s3cret-value", error.ToString(), StringComparison.Ordinal);
    }

    /// <summary>
    /// Other tools run a file in one transaction. Starting the second file at version 4 checks the split that
    /// <c>get</c> warns about.
    /// </summary>
    [Fact]
    public async Task The_SQL_from_get_builds_what_the_migrator_builds_and_removes_it()
    {
        db.SkipIfUnavailable();
        await using var ds = db.CreateDataSource();
        await ExecuteAsync(ds, "CREATE SCHEMA cli_get; CREATE SCHEMA cli_reference");
        var migrator = new NpgsqlDriver(ds, new NpgsqlDriverOptions { Schema = "cli_get" }).CreateMigrator();
        await new NpgsqlDriver(ds, new NpgsqlDriverOptions { Schema = "cli_reference" }).CreateMigrator()
            .MigrateAsync(KopiQueue.Migrations.MigrationDirection.Up, cancellationToken: Ct);

        await ExecuteAsync(ds, await GetAsync("--target", "4"));
        await ExecuteAsync(ds, await GetAsync("--from", "4"));

        Assert.True((await migrator.ValidateAsync(Ct)).IsCurrent);
        Assert.Equal(
            CatalogSnapshot.Lines(await CatalogSnapshot.TakeAsync(ds, "cli_reference", Ct)),
            CatalogSnapshot.Lines(await CatalogSnapshot.TakeAsync(ds, "cli_get", Ct)));

        await ExecuteAsync(ds, await GetAsync("--direction", "down", "--target", "0"));
        Assert.Equal(0, (await migrator.ValidateAsync(Ct)).CurrentVersion);
    }

    private static async Task<string> GetAsync(params string[] args)
    {
        using var output = new StringWriter();
        using var error = new StringWriter();
        var code = await new KopiCli(output, error, _ => null).RunAsync(
            ["migrate", "get", "--provider", "postgres", "--schema", "cli_get", .. args], Ct);
        Assert.Equal((0, ""), (code, error.ToString()));
        return output.ToString();
    }

    /// <summary>Runs <paramref name="sql"/> in one transaction.</summary>
    private static async Task ExecuteAsync(NpgsqlDataSource ds, string sql)
    {
        await using var connection = await ds.OpenConnectionAsync(Ct);
        await using var transaction = await connection.BeginTransactionAsync(Ct);
        await using (var command = new NpgsqlCommand(sql, connection, transaction))
        {
            await command.ExecuteNonQueryAsync(Ct);
        }

        await transaction.CommitAsync(Ct);
    }

    /// <summary>Runs a command on the <c>cli</c> schema, which must exit with <paramref name="expectedCode"/> and print <paramref name="expected"/>. A failure shows what it printed.</summary>
    private async Task RunAsync(int expectedCode, string expected, params string[] args)
    {
        using var text = new StringWriter();
        var code = await new KopiCli(text, text, name => name == KopiCli.ConnectionVariable ? db.ConnectionString : null)
            .RunAsync([.. args, "--provider", "postgres", "--schema", "cli"], Ct);
        Assert.True(
            code == expectedCode && text.ToString().Contains(expected, StringComparison.Ordinal),
            $"Expected exit code {expectedCode} and '{expected}', but got {code} and: {text}");
    }
}
