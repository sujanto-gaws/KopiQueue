using KopiQueue.Drivers;
using Npgsql;

namespace KopiQueue.Npgsql;

/// <summary>Sorts PostgreSQL's errors for <see cref="IKopiDriver.ClassifyError"/>, by SQLSTATE class.</summary>
internal static class NpgsqlErrors
{
    public static DriverErrorKind Classify(Exception exception) => exception switch
    {
        PostgresException { SqlState: { Length: 5 } state } e => state[..2] switch
        {
            // Connection exception; transaction rollback (serialization failure, deadlock); insufficient resources (disk
            // full, out of memory, too many connections); operator intervention (query cancelled by a statement or lock
            // timeout, shutdown, cannot connect now); system error (I/O).
            "08" or "40" or "53" or "57" or "58" => DriverErrorKind.Transient,

            // lock_not_available, object_in_use, and read_only_sql_transaction (a standby, or a failover in progress).
            _ when state is "55P03" or "55006" or "25006" => DriverErrorKind.Transient,

            // Data exception (22P05 is U+0000 in jsonb); integrity constraint violation; program limit exceeded (a row too big).
            "22" or "23" or "54" => DriverErrorKind.Data,
            _ => e.IsTransient ? DriverErrorKind.Transient : DriverErrorKind.Unknown,
        },

        // Npgsql's own errors are about the connection: broken, timed out, or not opened.
        NpgsqlException or TimeoutException => DriverErrorKind.Transient,
        _ => DriverErrorKind.Unknown,
    };
}
