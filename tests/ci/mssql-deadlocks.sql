-- Every deadlock graph the kopi_deadlocks session (mssql-deadlocks-start.sql) recorded, oldest first, each after a line
-- '@@DEADLOCK <UTC time>' (#229). The graphs hold SQL text over several lines, so the marker, not the line, separates
-- them. Stopping the session first writes out any event still buffered.
-- sqlcmd connects with QUOTED_IDENTIFIER off, and the xml type's methods need it on.
SET NOCOUNT ON;
SET QUOTED_IDENTIFIER ON;

-- Whether the session was recording, so that no deadlocks can be told from none recorded.
IF EXISTS (SELECT 1 FROM sys.dm_xe_sessions WHERE name = N'kopi_deadlocks')
BEGIN
    ALTER EVENT SESSION kopi_deadlocks ON SERVER STATE = STOP;
    SELECT N'@@SESSION was recording';
END
ELSE
BEGIN
    SELECT N'@@SESSION was not running';
    RETURN;
END

SELECT N'@@DEADLOCK ' + CONVERT(nvarchar(30), e.x.value('(event/@timestamp)[1]', 'datetime2'), 126) + NCHAR(10)
     + CAST(e.x.query('(event/data[@name="xml_report"]/value/deadlock)[1]') AS nvarchar(max))
FROM (
    SELECT CAST(event_data AS xml) AS x
    FROM sys.fn_xe_file_target_read_file(N'/var/opt/mssql/log/kopi_deadlocks*.xel', NULL, NULL, NULL)
    WHERE object_name = N'xml_deadlock_report'
) AS e
ORDER BY e.x.value('(event/@timestamp)[1]', 'datetime2');
