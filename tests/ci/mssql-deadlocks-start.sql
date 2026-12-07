-- Starts an event session that records every deadlock graph to a file (#229). system_health records them too, but
-- writes them up to 120 s late and keeps few events on some versions, so a report right after the tests can miss them.
-- This session writes within a second, loses no event, and mssql-deadlocks.sql stops it before reading.
SET NOCOUNT ON;

IF EXISTS (SELECT 1 FROM sys.server_event_sessions WHERE name = N'kopi_deadlocks')
    DROP EVENT SESSION kopi_deadlocks ON SERVER;

CREATE EVENT SESSION kopi_deadlocks ON SERVER
ADD EVENT sqlserver.xml_deadlock_report
ADD TARGET package0.event_file (SET filename = N'/var/opt/mssql/log/kopi_deadlocks.xel', max_file_size = 100)
WITH (MAX_DISPATCH_LATENCY = 1 SECONDS, EVENT_RETENTION_MODE = NO_EVENT_LOSS);

ALTER EVENT SESSION kopi_deadlocks ON SERVER STATE = START;
