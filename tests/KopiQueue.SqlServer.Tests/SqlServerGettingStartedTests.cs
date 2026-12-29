using KopiQueue.TestInfrastructure;

namespace KopiQueue.SqlServer.Tests;

/// <summary>
/// Runs the program of the user guide's "Getting started" page on SQL Server (#275), changed as its "Use SQL Server
/// instead" section says: <c>samples/GettingStarted.SqlServer</c>, which <c>tools/check-wiki-examples.py</c> keeps the
/// same as the page. It gets an empty database, as the page's reader has, so the program also creates the schema.
/// </summary>
public sealed class SqlServerGettingStartedTests(SqlServerFixture db) : IClassFixture<SqlServerFixture>
{
    [Fact]
    public async Task The_guides_program_creates_the_schema_and_runs_its_job()
    {
        db.SkipIfUnavailable();

        await GuideProgram.RunUntilAsync(
            "GettingStarted.SqlServer", db.ConnectionString, "Hello, world!", TimeSpan.FromSeconds(90), TestContext.Current.CancellationToken);
    }
}
