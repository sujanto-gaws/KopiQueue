using System.Data.Common;
using KopiQueue.Drivers;
using KopiQueue.Npgsql;
using KopiQueue.SqlServer;
using Microsoft.Data.SqlClient;
using Npgsql;

namespace KopiQueue.StressTests;

/// <summary>
/// One database's SQL and connections, for a node and for the runner. Every statement here is the suite's own: it reads
/// KopiQueue's tables to check them, and keeps its log of worker runs in a table of its own, <c>stress_run</c>.
/// </summary>
internal abstract class Dialect : IAsyncDisposable
{
    /// <summary>The job states that end a job.</summary>
    protected const string Finalized = "('completed', 'cancelled', 'discarded')";

    public static Dialect For(StressDriver driver, string connectionString, string schema) => driver switch
    {
        StressDriver.Postgres => new PostgresDialect(connectionString, schema),
        _ => new SqlServerDialect(connectionString),
    };

    /// <summary>A connection string with its application name set, which is how the runner finds its sessions to kill.</summary>
    public static string WithApplicationName(StressDriver driver, string connectionString, string applicationName) => driver switch
    {
        StressDriver.Postgres => new NpgsqlConnectionStringBuilder(connectionString) { ApplicationName = applicationName }.ConnectionString,
        _ => new SqlConnectionStringBuilder(connectionString) { ApplicationName = applicationName }.ConnectionString,
    };

    public abstract IKopiDriver CreateDriver();

    public abstract DbConnection CreateConnection();

    public async Task<DbConnection> OpenAsync(CancellationToken cancellationToken = default)
    {
        var connection = CreateConnection();
        try
        {
            await connection.OpenAsync(cancellationToken);
            return connection;
        }
        catch
        {
            await connection.DisposeAsync();
            throw;
        }
    }

    public abstract string Job { get; }

    public abstract string Leader { get; }

    public abstract string Runs { get; }

    /// <summary>
    /// Creates <see cref="Runs"/>: one row per worker run, keyed by the node (<c>run_key</c>), its times in Unix
    /// milliseconds of the node's clock.
    /// </summary>
    public abstract string CreateRunsSql { get; }

    /// <summary>Records a run's start: <c>@key</c>, <c>@job</c>, <c>@attempt</c>, <c>@snoozes</c>, <c>@client</c>, <c>@started</c>.</summary>
    public string StartRunSql =>
        $"INSERT INTO {Runs} (run_key, job_id, attempt, snoozes, client_id, started_ms) VALUES (@key, @job, @attempt, @snoozes, @client, @started)";

    /// <summary>
    /// Records a run's end, <c>@finished</c> and <c>@outcome</c>, with the start's parameters too. It inserts the whole row
    /// if the start isn't there: a start whose session was killed may or may not have been written. A start that arrives
    /// later then fails on <c>run_key</c>, so the run is never left open.
    /// </summary>
    public abstract string EndRunSql { get; }

    public string UnfinishedSql => $"SELECT COUNT(*) FROM {Job} WHERE state NOT IN {Finalized}";

    /// <summary>Jobs whose <c>finalized_at</c> disagrees with their state (invariant 3).</summary>
    public abstract string InconsistentFinalizedSql { get; }

    /// <summary>Unique keys held by more than one job (invariant 5).</summary>
    public abstract string DuplicateHoldersSql { get; }

    /// <summary>The ids of the jobs that finished by <c>@to</c> (<see cref="Time"/>).</summary>
    public string FinishedIdsSql => $"SELECT id FROM {Job} WHERE state IN {Finalized} AND finalized_at <= @to";

    /// <summary>The jobs with ids in <c>@ids</c> (<see cref="Ids"/>), as <see cref="JobColumns"/> lists them.</summary>
    public string JobsByIdSql => $"SELECT {JobColumns} FROM {Job} WHERE id IN {IdList}";

    /// <summary>The jobs not finished, as <see cref="JobColumns"/> lists them.</summary>
    public string UnfinishedJobsSql => $"SELECT {JobColumns} FROM {Job} WHERE state NOT IN {Finalized}";

    /// <summary>The runs of the jobs in <c>@ids</c>.</summary>
    public string RunsOfSql => $"SELECT job_id, attempt, snoozes, client_id, started_ms, finished_ms, outcome FROM {Runs} WHERE job_id IN {IdList}";

    /// <summary>Forgets the runs of the jobs in <c>@ids</c>, once they are checked.</summary>
    public string DeleteRunsOfSql => $"DELETE FROM {Runs} WHERE job_id IN {IdList}";

    /// <summary>
    /// The jobs with runs that began before <c>@before</c> (Unix ms): id, how many runs, and 1 if the job is in the table.
    /// After the checks forget a checked job's runs, the ones left are of jobs not finished yet, or recorded too late.
    /// </summary>
    public string RunsLeftSql => $"""
        SELECT g.job_id, g.runs, CASE WHEN EXISTS (SELECT 1 FROM {Job} AS j WHERE j.id = g.job_id) THEN 1 ELSE 0 END
        FROM (SELECT job_id, COUNT(*) AS runs FROM {Runs} WHERE started_ms < @before GROUP BY job_id) AS g
        """;

    public string JobCountSql => $"SELECT COUNT(*) FROM {Job}";

    /// <summary>id, state, kind, args, attempt, max attempts, metadata, errors.</summary>
    protected abstract string JobColumns { get; }

    /// <summary>A list of ids from the parameter <c>@ids</c>, for <c>IN</c>.</summary>
    protected abstract string IdList { get; }

    /// <summary>The value of an <c>@ids</c> parameter.</summary>
    public abstract object Ids(IReadOnlyCollection<long> ids);

    /// <summary>The value of a time parameter, to compare with <c>finalized_at</c>.</summary>
    public abstract object Time(DateTimeOffset time);

    /// <summary>The client whose lease is unexpired, if any: a resignation may leave an expired row.</summary>
    public abstract string LeaderSql { get; }

    /// <summary>Sessions whose application name is like <c>@prefix</c>: id and name.</summary>
    public abstract string SessionsSql { get; }

    /// <summary>Ends a session.</summary>
    public abstract string KillSql(long session);

    public abstract ValueTask DisposeAsync();
}

internal sealed class PostgresDialect(string connectionString, string schema) : Dialect
{
    private readonly NpgsqlDataSource _dataSource = NpgsqlDataSource.Create(connectionString);

    public override IKopiDriver CreateDriver() => new NpgsqlDriver(_dataSource, new NpgsqlDriverOptions { Schema = schema });

    public override DbConnection CreateConnection() => _dataSource.CreateConnection();

    public override string Job => $"{schema}.river_job";

    public override string Leader => $"{schema}.river_leader";

    public override string LeaderSql => $"SELECT leader_id FROM {Leader} WHERE expires_at > now()";

    public override string Runs => $"{schema}.stress_run";

    public override string CreateRunsSql => $"""
        CREATE TABLE {Runs} (
          run_key text PRIMARY KEY, job_id bigint NOT NULL, attempt int NOT NULL, snoozes int NOT NULL, client_id text NOT NULL,
          started_ms bigint NOT NULL, finished_ms bigint, outcome text);
        CREATE INDEX ON {Runs} (job_id);
        """;

    public override string EndRunSql => $"""
        INSERT INTO {Runs} (run_key, job_id, attempt, snoozes, client_id, started_ms, finished_ms, outcome)
        VALUES (@key, @job, @attempt, @snoozes, @client, @started, @finished, @outcome)
        ON CONFLICT (run_key) DO UPDATE SET finished_ms = EXCLUDED.finished_ms, outcome = EXCLUDED.outcome
        """;

    public override string InconsistentFinalizedSql =>
        $"SELECT COUNT(*) FROM {Job} WHERE (finalized_at IS NULL) <> (state NOT IN {Finalized})";

    public override string DuplicateHoldersSql => $"""
        SELECT COUNT(*) FROM (
          SELECT unique_key FROM {Job}
          WHERE unique_key IS NOT NULL AND unique_states IS NOT NULL AND {schema}.river_job_state_in_bitmask(unique_states, state)
          GROUP BY unique_key HAVING COUNT(*) > 1) AS g
        """;

    protected override string JobColumns => "id, state::text, kind, args::text, attempt, max_attempts, metadata::text, errors::text";

    protected override string IdList => "(SELECT unnest(@ids))";

    public override object Ids(IReadOnlyCollection<long> ids) => ids.ToArray();

    public override object Time(DateTimeOffset time) => time;

    public override string SessionsSql =>
        "SELECT pid::bigint, application_name FROM pg_stat_activity WHERE application_name LIKE @prefix AND pid <> pg_backend_pid()";

    public override string KillSql(long session) => FormattableString.Invariant($"SELECT pg_terminate_backend({session})");

    public override ValueTask DisposeAsync() => _dataSource.DisposeAsync();
}

internal sealed class SqlServerDialect(string connectionString) : Dialect
{
    public override IKopiDriver CreateDriver() => new SqlServerDriver(connectionString);

    public override DbConnection CreateConnection() => new SqlConnection(connectionString);

    public override string Job => "dbo.kopi_job";

    public override string Leader => "dbo.kopi_leader";

    public override string LeaderSql => $"SELECT leader_id FROM {Leader} WHERE expires_at > SYSUTCDATETIME()";

    public override string Runs => "dbo.stress_run";

    public override string CreateRunsSql => $"""
        CREATE TABLE {Runs} (
          run_key nvarchar(200) NOT NULL PRIMARY KEY, job_id bigint NOT NULL, attempt int NOT NULL, snoozes int NOT NULL,
          client_id nvarchar(128) NOT NULL, started_ms bigint NOT NULL, finished_ms bigint NULL, outcome varchar(16) NULL);
        CREATE INDEX stress_run_job_id ON {Runs} (job_id);
        """;

    public override string EndRunSql => $"""
        UPDATE {Runs} SET finished_ms = @finished, outcome = @outcome WHERE run_key = @key;
        IF @@ROWCOUNT = 0
          INSERT INTO {Runs} (run_key, job_id, attempt, snoozes, client_id, started_ms, finished_ms, outcome)
          VALUES (@key, @job, @attempt, @snoozes, @client, @started, @finished, @outcome);
        """;

    public override string InconsistentFinalizedSql => $"""
        SELECT COUNT(*) FROM {Job}
        WHERE CASE WHEN finalized_at IS NULL THEN 0 ELSE 1 END <> CASE WHEN state IN {Finalized} THEN 1 ELSE 0 END
        """;

    public override string DuplicateHoldersSql => $"""
        SELECT COUNT(*) FROM (
          SELECT unique_key FROM {Job} WHERE unique_key IS NOT NULL AND unique_slot = 0
          GROUP BY unique_key HAVING COUNT(*) > 1) AS g
        """;

    protected override string JobColumns => "id, state, kind, args, attempt, max_attempts, metadata, errors";

    protected override string IdList => "(SELECT id FROM OPENJSON(@ids) WITH (id bigint '$'))";

    public override object Ids(IReadOnlyCollection<long> ids) => System.Text.Json.JsonSerializer.Serialize(ids);

    /// <summary>KopiQueue's SQL Server tables keep UTC times in <c>datetime2</c>.</summary>
    public override object Time(DateTimeOffset time) => time.UtcDateTime;

    public override string SessionsSql =>
        "SELECT CAST(session_id AS bigint), program_name FROM sys.dm_exec_sessions WHERE program_name LIKE @prefix AND session_id <> @@SPID";

    public override string KillSql(long session) => FormattableString.Invariant($"KILL {session}");

    public override ValueTask DisposeAsync() => ValueTask.CompletedTask;
}

/// <summary>Small helpers for running the suite's statements on either database.</summary>
internal static class Sql
{
    public static DbCommand Command(DbConnection connection, string sql, params (string Name, object Value)[] parameters)
    {
#pragma warning disable CA2100 // The suite's own statements; values go in parameters.
        var command = connection.CreateCommand();
        command.CommandText = sql;
#pragma warning restore CA2100
        command.CommandTimeout = 120;
        foreach (var (name, value) in parameters)
        {
            var parameter = command.CreateParameter();
            parameter.ParameterName = name;
            parameter.Value = value;
            if (value is DateTime)
            {
                parameter.DbType = System.Data.DbType.DateTime2; // SQL Server only: datetime would round to 3 ms
            }

            command.Parameters.Add(parameter);
        }

        return command;
    }

    /// <summary>
    /// A read of the runner's. Reads are safe to repeat, so a database error is retried up to 5 times: with
    /// READ_COMMITTED_SNAPSHOT off, the runner's counts take shared locks and can be chosen as a deadlock victim (1205).
    /// </summary>
    public static async Task<T> ReadAsync<T>(Func<Task<T>> read, CancellationToken cancellationToken = default)
    {
        for (var attempt = 1; ; attempt++)
        {
            try
            {
                return await read();
            }
            catch (DbException) when (attempt < 5)
            {
                await Task.Delay(TimeSpan.FromMilliseconds(200 * attempt), cancellationToken);
            }
        }
    }

    public static Task<long> CountAsync(Dialect dialect, string sql, CancellationToken cancellationToken = default) => ReadAsync(async () =>
    {
        await using var connection = await dialect.OpenAsync(cancellationToken);
        await using var command = Command(connection, sql);
        return Convert.ToInt64(await command.ExecuteScalarAsync(cancellationToken), System.Globalization.CultureInfo.InvariantCulture);
    }, cancellationToken);

    public static async Task ExecAsync(Dialect dialect, string sql, CancellationToken cancellationToken = default, params (string Name, object Value)[] parameters)
    {
        await using var connection = await dialect.OpenAsync(cancellationToken);
        await using var command = Command(connection, sql, parameters);
        await command.ExecuteNonQueryAsync(cancellationToken);
    }

    public static Task<List<T>> RowsAsync<T>(
        Dialect dialect, string sql, Func<DbDataReader, T> read, CancellationToken cancellationToken = default, params (string Name, object Value)[] parameters) =>
        ReadAsync(() => ReadRowsAsync(dialect, sql, read, parameters, cancellationToken), cancellationToken);

    private static async Task<List<T>> ReadRowsAsync<T>(
        Dialect dialect, string sql, Func<DbDataReader, T> read, (string Name, object Value)[] parameters, CancellationToken cancellationToken)
    {
        await using var connection = await dialect.OpenAsync(cancellationToken);
        await using var command = Command(connection, sql, parameters);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        var rows = new List<T>();
        while (await reader.ReadAsync(cancellationToken))
        {
            rows.Add(read(reader));
        }

        return rows;
    }
}
