using KopiQueue.Drivers;
using Microsoft.Data.SqlClient;

namespace KopiQueue.SqlServer;

/// <summary>Sorts SQL Server's errors for <see cref="IKopiDriver.ClassifyError"/>, by error number.</summary>
internal static class SqlServerErrors
{
    public static DriverErrorKind Classify(Exception exception)
    {
        if (exception is TimeoutException)
        {
            return DriverErrorKind.Transient;
        }

        if (exception is not SqlException e)
        {
            return DriverErrorKind.Unknown;
        }

        // Severity 20 and up ends the connection: the server's problem, not the data's.
        if (e.IsTransient || e.Class >= 20)
        {
            return DriverErrorKind.Transient;
        }

        // One exception can carry several errors. An error that passes wins: giving an outcome up is the costly mistake.
        var data = false;
        foreach (SqlError error in e.Errors)
        {
            if (IsTransient(error.Number))
            {
                return DriverErrorKind.Transient;
            }

            data |= IsData(error.Number);
        }

        return data ? DriverErrorKind.Data : DriverErrorKind.Unknown;
    }

    private static bool IsTransient(int number) => number is
        -2 // the command or the connection timed out
        or 1205 // deadlock victim
        or 1222 // lock request timed out
        or 1204 // out of locks
        or 3960 // snapshot update conflict
        or 1101 or 1105 // the filegroup is full
        or 9002 // the transaction log is full
        or 40544 // Azure SQL: the database reached its size quota
        or 701 or 802 or 8645 or 8651 // out of memory
        or 3906 // the database is read-only
        or 976 or 978 or 983 // an availability group replica that is not readable, or changing role
        or 4060 // cannot open the database
        or 20 or 53 or 64 or 121 or 233 or 10053 or 10054 or 10060 // the network or the connection
        or 10928 or 10929 or 40197 or 40501 or 40540 or 40613 or 49918 or 49919 or 49920; // Azure SQL: busy, throttled or reconfiguring

    private static bool IsData(int number) => number is
        2628 or 8152 // a string would be truncated
        or 8115 or 220 or 232 // arithmetic overflow
        or 241 or 242 or 245 or 8114 // a value that does not convert
        or 13609 // JSON text that is not properly formatted
        or 515 // NULL in a column that does not allow it
        or 547 // a constraint
        or 2601 or 2627; // a unique index or constraint
}
