using KopiQueue.Cli;

namespace KopiQueue.Tests;

/// <summary>The <c>kopi</c> tool without a database: the command line, and <c>migrate get</c> (plan task 6.7: FR-MIG-03).</summary>
public sealed class CliTests
{
    private const string Secret = "s3cret-value";

    [Theory]
    [InlineData("--help")]
    [InlineData("help")]
    [InlineData("migrate", "up", "-h")]
    public async Task Help_is_printed_and_succeeds(params string[] args)
    {
        var (code, output, error) = await RunAsync(args);

        Assert.Equal((0, ""), (code, error));
        Assert.Contains("kopi migrate get", output, StringComparison.Ordinal);
    }

    [Fact]
    public async Task No_arguments_print_the_help_and_fail()
    {
        var (code, output, _) = await RunAsync();

        Assert.Equal(2, code);
        Assert.Contains("Usage:", output, StringComparison.Ordinal);
    }

    [Theory]
    [InlineData("Unknown command", "migrate")]
    [InlineData("Unknown command", "migrate", "sideways", "--provider", "postgres")]
    [InlineData("--provider is required", "migrate", "list")]
    [InlineData("--provider must be postgres or sqlserver", "migrate", "list", "--provider", "mysql")]
    [InlineData("--provider needs a value", "migrate", "list", "--provider")]
    [InlineData("--provider needs a value", "migrate", "list", "--provider", "--schema", "x")]
    [InlineData("--provider is given twice", "validate", "--provider", "postgres", "--provider=postgres")]
    [InlineData("--target must be a whole number", "migrate", "up", "--provider", "postgres", "--target", "-1")]
    [InlineData("--lock-timeout must be a whole number, 1 or more", "migrate", "up", "--provider", "postgres", "--lock-timeout", "0")]
    [InlineData("--dry-run takes no value", "migrate", "up", "--provider", "postgres", "--dry-run=true")]
    [InlineData("isn't an option of 'kopi migrate get'", "migrate", "get", "--provider", "postgres", "--connection", "x")]
    [InlineData("KOPI_CONNECTION", "validate", "--provider", "sqlserver")]
    [InlineData("needs --target", "migrate", "down", "--provider", "sqlserver", "--connection", "Server=unused")]
    [InlineData("needs --target", "migrate", "get", "--provider", "postgres", "--direction", "down")]
    public async Task An_invalid_command_line_is_explained(string expected, params string[] args)
    {
        var (code, output, error) = await RunAsync(args);

        Assert.Equal((2, ""), (code, output));
        Assert.Contains(expected, error, StringComparison.Ordinal);
    }

    [Theory]
    [InlineData("validate", "--provider", "postgres", "--connection", "Host=unused;Password=a;" + Secret + "=b")]
    [InlineData("validate", "--provider", "sqlserver", "--connection", "Server=unused;Password=a;" + Secret + "=b")]
    [InlineData("validate", "--provider", "postgres", "--connection", "postgres://user:" + Secret + "@unused/db")]
    [InlineData("validate", "--provider", "postgres", "--connection", "Host=unused", Secret)]
    [InlineData("validate", "--provider", "postgres", "--" + Secret + "=x")]
    [InlineData("validate", "Password=" + Secret)]
    [InlineData("validate", "--provider", Secret)]
    public async Task Errors_never_repeat_what_could_be_part_of_a_connection_string(params string[] args)
    {
        var (code, output, error) = await RunAsync(args);

        Assert.Equal((2, ""), (code, output));
        Assert.NotEmpty(error);
        Assert.DoesNotContain(Secret, error, StringComparison.OrdinalIgnoreCase);
    }

    [Fact]
    public async Task Get_prints_every_PostgreSQL_version_with_its_record_and_warns_where_to_commit()
    {
        var (code, output, error) = await RunAsync("migrate", "get", "--provider", "postgres", "--schema", "queue");

        Assert.Equal(0, code);
        AssertInOrder(
            output,
            "-- KopiQueue up 1: create river migration",
            "CREATE TABLE \"queue\".river_migration",
            "INSERT INTO \"queue\".\"river_migration\" (version) VALUES (1);",
            "INSERT INTO \"queue\".\"river_migration\" (version) VALUES (4);",
            "-- Commit version 4 before running later versions",
            "INSERT INTO \"queue\".\"river_migration\" (line, version) VALUES ('main', 5);",
            "INSERT INTO \"queue\".\"river_migration\" (line, version) VALUES ('main', 8);");
        Assert.Contains("Commit version 4", error, StringComparison.Ordinal);
        Assert.DoesNotContain("{{", output, StringComparison.Ordinal);
        Assert.DoesNotContain("\r", output, StringComparison.Ordinal);
    }

    [Theory]
    [InlineData("--target", "4")]
    [InlineData("--from", "4")]
    public async Task Get_does_not_warn_when_nothing_follows_the_version_to_commit(string option, string value)
    {
        var (code, output, error) = await RunAsync("migrate", "get", "--provider", "postgres", option, value);

        Assert.Equal((0, ""), (code, error));
        Assert.DoesNotContain("-- Commit version", output, StringComparison.Ordinal);
    }

    [Fact]
    public async Task Get_down_removes_each_record_before_its_script()
    {
        var (code, output, _) = await RunAsync("migrate", "get", "--provider=postgres", "--direction=down", "--from=5", "--target=3", "--table-prefix=jobs_");

        Assert.Equal(0, code);
        AssertInOrder(
            output,
            "-- KopiQueue down 5: migration unique client",
            "DELETE FROM \"jobs_migration\" WHERE line = 'main' AND version = 5;",
            "ALTER TABLE jobs_migration RENAME",
            "-- KopiQueue down 4: pending and more",
            "DELETE FROM \"jobs_migration\" WHERE version = 4;");
        Assert.DoesNotContain("-- KopiQueue down 3", output, StringComparison.Ordinal);
    }

    [Fact]
    public async Task Get_for_SQL_Server_sets_the_session_up_and_separates_batches()
    {
        var (code, output, error) = await RunAsync("migrate", "get", "--provider", "sqlserver");

        Assert.Equal((0, ""), (code, error));
        AssertInOrder(
            output,
            "QUOTED_IDENTIFIER ON;",
            "\nGO\n",
            "CREATE TABLE [dbo].kopi_migration",
            "\nGO\n",
            "INSERT INTO [dbo].[kopi_migration] (line, version) VALUES (N'main', 1);\nGO\n");
    }

    /// <summary>Redirected output is in the console's encoding, often not UTF-8 on Windows, so anything else could be garbled.</summary>
    [Theory]
    [InlineData("postgres", "up", "8")]
    [InlineData("postgres", "down", "0")]
    [InlineData("sqlserver", "up", "1")]
    [InlineData("sqlserver", "down", "0")]
    public async Task Get_prints_only_ASCII(string provider, string direction, string target)
    {
        var (code, output, _) = await RunAsync("migrate", "get", "--provider", provider, "--direction", direction, "--target", target);

        Assert.Equal(0, code);
        Assert.DoesNotContain(output, c => !char.IsAscii(c));
    }

    [Theory]
    [InlineData("--target", "99")]
    [InlineData("--from", "8")]
    [InlineData("--schema", "a;b")]
    [InlineData("--table-prefix", "Bad")]
    public async Task Get_fails_without_output_when_there_is_nothing_valid_to_print(string option, string value)
    {
        var (code, output, error) = await RunAsync("migrate", "get", "--provider", "postgres", option, value);

        Assert.Equal((1, ""), (code, output));
        Assert.StartsWith("kopi: ", error, StringComparison.Ordinal);
    }

    private static void AssertInOrder(string text, params string[] parts)
    {
        var position = 0;
        foreach (var part in parts)
        {
            var found = text.IndexOf(part, position, StringComparison.Ordinal);
            Assert.True(found >= 0, $"Not found, or out of order: {part}");
            position = found + part.Length;
        }
    }

    private static async Task<(int Code, string Output, string Error)> RunAsync(params string[] args)
    {
        using var output = new StringWriter();
        using var error = new StringWriter();
        var code = await new KopiCli(output, error, _ => null).RunAsync(args, TestContext.Current.CancellationToken);
        return (code, output.ToString(), error.ToString());
    }
}
