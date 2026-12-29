using KopiQueue.TestInfrastructure;

namespace KopiQueue.Npgsql.Tests;

/// <summary>
/// Runs the program of the user guide's "Getting started" page on PostgreSQL (#275): <c>samples/GettingStarted</c>, which
/// <c>tools/check-wiki-examples.py</c> keeps the same as the page. It gets an empty database, as the page's reader
/// has, so the program also creates the schema.
/// </summary>
public sealed class NpgsqlGettingStartedTests(PostgresFixture db) : IClassFixture<PostgresFixture>
{
    [Fact]
    public async Task The_guides_program_creates_the_schema_and_runs_its_job()
    {
        db.SkipIfUnavailable();

        await GuideProgram.RunUntilAsync(
            "GettingStarted", db.ConnectionString, "Hello, world!", TimeSpan.FromSeconds(90), TestContext.Current.CancellationToken);
    }
}
