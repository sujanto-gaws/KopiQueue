-- Every deadlock graph system_health has recorded, oldest first, each after a line '@@DEADLOCK <UTC time>' (#229).
-- The graphs hold SQL text over several lines, so the marker, not the line, separates them.
-- sqlcmd connects with QUOTED_IDENTIFIER off, and the xml type's methods need it on.
SET NOCOUNT ON;
SET QUOTED_IDENTIFIER ON;

-- How many events of any kind were read, so that no deadlocks can be told from no file read.
SELECT N'@@EVENTS ' + CAST(COUNT(*) AS nvarchar(20))
FROM sys.fn_xe_file_target_read_file(N'/var/opt/mssql/log/system_health*.xel', NULL, NULL, NULL);

SELECT N'@@DEADLOCK ' + CONVERT(nvarchar(30), e.x.value('(event/@timestamp)[1]', 'datetime2'), 126) + NCHAR(10)
     + CAST(e.x.query('(event/data[@name="xml_report"]/value/deadlock)[1]') AS nvarchar(max))
FROM (
    SELECT CAST(event_data AS xml) AS x
    FROM sys.fn_xe_file_target_read_file(N'/var/opt/mssql/log/system_health*.xel', NULL, NULL, NULL)
    WHERE object_name = N'xml_deadlock_report'
) AS e
ORDER BY e.x.value('(event/@timestamp)[1]', 'datetime2');
