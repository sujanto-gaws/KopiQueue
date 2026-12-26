using System.Globalization;
using System.Reflection;
using Microsoft.Extensions.Logging;

namespace KopiQueue.Tests;

/// <summary>The log events that applications can filter and alert on (plan task 6.4: FR-OBS-02).</summary>
public sealed class LogEventTests
{
    /// <summary>
    /// Every log event: its ID, level and name. Add new events here. Do not change or reuse an ID or a name that was
    /// released, even for an event that is gone.
    /// </summary>
    private const string Events = """
        1000 Information LogStarted
        1001 Information LogStopping
        1002 Information LogStopped
        1003 Error LogStopStepFailed
        1100 Debug LogConnected
        1101 Warning LogConnectionLost
        1102 Error LogDisabled
        1103 Warning LogDisposeAbandoned
        1104 Debug LogDisposeFailed
        1105 Error LogCallbackFailed
        2000 Warning LogFetchFailed
        2001 Error LogRunFailed
        2002 Warning LogDuplicate
        2003 Warning LogHardStop
        2004 Warning LogAbandoned
        2005 Debug LogBadNotification
        2006 Information LogPaused
        2007 Information LogResumed
        2008 Information LogCancelling
        2009 Error LogWaitFailed
        2010 Error LogCancelCallbackFailed
        2100 Warning LogUnknownKind
        2101 Warning LogTimedOut
        2102 Warning LogRetrying
        2103 Error LogDiscarded
        2104 Warning LogNextRetryFailed
        2105 Information LogInterrupted
        2106 Information LogCancelled
        2107 Debug LogSnoozed
        2108 Warning LogRetryPolicyFailed
        2109 Warning LogRetryInThePast
        2110 Information LogCancelledExternally
        2111 Warning LogErrorHandlerFailed
        2112 Information LogCancelledByErrorHandler
        2113 Error LogTimeoutCallbackFailed
        2114 Error LogDisposeFailed
        2200 Warning LogWriteFailed
        2201 Warning LogAbandoned
        2202 Error LogSubscriberFailed
        2203 Error LogLoopFailed
        2204 Warning LogSplit
        2205 Error LogErrorRefused
        2206 Error LogRefused
        2300 Information LogElected
        2301 Warning LogSteppedDown
        2302 Information LogResigned
        2303 Warning LogElectFailed
        2304 Warning LogRenewFailed
        2305 Warning LogResignFailed
        2306 Error LogCallbackFailed
        2307 Error LogLoopFailed
        2400 Information LogStarted
        2401 Information LogStopped
        2402 Debug LogBatch
        2403 Warning LogBatchFailed
        2404 Error LogWaitFailed
        2500 Warning LogRefreshFailed
        2501 Debug LogBadNotification
        2502 Error LogWaitFailed
        2600 Warning LogRescued
        2601 Warning LogDiscarded
        2602 Information LogWorkerUnavailable
        2603 Warning LogRetryPolicyFailed
        2604 Warning LogRetryInThePast
        2605 Warning LogDisposeFailed
        2606 Error LogNoProgress
        2700 Error LogSkipped
        2701 Error LogMiddlewareFailedAfterInsert
        4000 Information LogWaitingForLock
        4001 Debug LogLockAcquired
        4002 Information LogNothingToDo
        4003 Warning LogDatabaseNewer
        4004 Information LogStepStarting
        4005 Information LogStepCompleted
        4006 Error LogStepFailed
        4007 Warning LogLockReleaseFailed
        """;

    [Fact]
    public void Log_events_keep_their_ids_levels_and_names()
    {
        const BindingFlags All = BindingFlags.Instance | BindingFlags.Static | BindingFlags.Public | BindingFlags.NonPublic | BindingFlags.DeclaredOnly;
        var events = typeof(KopiClient).Assembly.GetTypes()
            .SelectMany(type => type.GetMethods(All))
            .Select(method => (Method: method.Name, Event: method.GetCustomAttribute<LoggerMessageAttribute>()))
            .Where(e => e.Event is not null)
            .OrderBy(e => e.Event!.EventId)
            .Select(e => string.Create(CultureInfo.InvariantCulture, $"{e.Event!.EventId} {e.Event.Level} {e.Event.EventName ?? e.Method}"));

        Assert.Equal(Events.ReplaceLineEndings("\n").Split('\n'), events);
    }
}
