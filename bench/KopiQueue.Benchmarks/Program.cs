using KopiQueue.Benchmarks;

// kopi-bench sqlserver [--rcsi off] [--quick] [--keep] [--only fetch,insert,e2e,dq6,dq7,latency,idle,tempdb,insertcost]
//   Creates a throwaway database on the server in KOPI_BENCH_MSSQL (falling back to KOPI_TEST_MSSQL), measures, and
//   drops it.
// kopi-bench postgres [--quick] [--keep] [--only insert,e2e,latency,idle]
//   Creates a throwaway schema in the database in KOPI_BENCH_PG (falling back to KOPI_TEST_PG), measures, and drops it.
// kopi-bench alloc [--quick]
//   NFR-PERF-05: allocation per job executed, counted directly and with BenchmarkDotNet. Needs no database.
// The report is Markdown on standard output.
const string Usage = """
    usage: kopi-bench sqlserver [--rcsi off] [--quick] [--keep] [--only fetch,insert,e2e,dq6,dq7,latency,idle,tempdb,insertcost]
           kopi-bench postgres [--quick] [--keep] [--only insert,e2e,latency,idle]
           kopi-bench alloc [--quick]
    """;
if (args.Length == 0 || args[0] is not ("sqlserver" or "postgres" or "alloc"))
{
    await Console.Error.WriteLineAsync(Usage);
    return 2;
}

var settings = new BenchSettings
{
    Rcsi = !(args.SkipWhile(a => a != "--rcsi").Skip(1).FirstOrDefault() is "off"),
    Quick = args.Contains("--quick"),
    Keep = args.Contains("--keep"),
    Only = args.SkipWhile(a => a != "--only").Skip(1).FirstOrDefault()?.Split(',') ?? [],
};

if (args[0] == "alloc")
{
    return AllocationRun.Run(settings);
}

if (args[0] == "postgres")
{
    var pg = Environment.GetEnvironmentVariable("KOPI_BENCH_PG") ?? Environment.GetEnvironmentVariable("KOPI_TEST_PG");
    if (string.IsNullOrWhiteSpace(pg))
    {
        await Console.Error.WriteLineAsync("Set KOPI_BENCH_PG (or KOPI_TEST_PG) to a PostgreSQL connection string.");
        return 2;
    }

    await using var bench = await PostgresBenchmarks.CreateAsync(pg, settings);
    await bench.RunAsync();
    return 0;
}

var connectionString = Environment.GetEnvironmentVariable("KOPI_BENCH_MSSQL") ?? Environment.GetEnvironmentVariable("KOPI_TEST_MSSQL");
if (string.IsNullOrWhiteSpace(connectionString))
{
    await Console.Error.WriteLineAsync("Set KOPI_BENCH_MSSQL (or KOPI_TEST_MSSQL) to a SQL Server connection string.");
    return 2;
}

await using var database = await BenchDatabase.CreateAsync(connectionString, settings);
await new SqlServerBenchmarks(database, settings).RunAsync();
return 0;
