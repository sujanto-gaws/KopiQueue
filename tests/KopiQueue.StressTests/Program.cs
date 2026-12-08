using KopiQueue.StressTests;

// The stress and chaos suite (plan task 7.2). See README.md.
//
//   KopiQueue.StressTests run postgres|sqlserver [options]    a run: exit 0 if every invariant held, 1 if not
//   KopiQueue.StressTests node ...                            a node process; the runner starts these itself
switch (args)
{
    case ["node", .. var rest]:
        return await Node.RunAsync(rest);
    case ["run", .. var rest]:
        StressSettings settings;
        try
        {
            settings = StressSettings.Parse(rest);
        }
        catch (Exception e) when (e is ArgumentException or FormatException)
        {
            await Console.Error.WriteLineAsync(e.Message);
            return 2;
        }

        return await new StressRun(settings).RunAsync();
    default:
        await Console.Error.WriteLineAsync("usage: KopiQueue.StressTests run postgres|sqlserver [--duration 20m] [--nodes 4] [--steady 0] [--seed n] [--rate 150] [--fault-every 4s] [--rcsi on|off] [--docker container | --restart command...] [--restart-every 4m] [--check-every 10m] [--retention 2h] [--report path] [--keep] [--check-the-checks]");
        return 2;
}
