using System.Diagnostics;
using System.Globalization;
using System.Text.Json;
using System.Text.Json.Nodes;
using KopiQueue.Drivers;

namespace KopiQueue;

/// <summary>
/// One client's spans, and the trace context that its jobs carry from insert to execution in their metadata (FR-OBS-04,
/// design §10). Without a listener there are no spans, but the caller's trace context is still saved with the job.
/// </summary>
internal sealed class KopiTracing
{
    /// <summary>The metadata key of the W3C <c>traceparent</c> a job was inserted with.</summary>
    internal const string TraceParentKey = "traceparent";

    /// <summary>The metadata key of the W3C <c>tracestate</c>, when there is one.</summary>
    internal const string TraceStateKey = "tracestate";

    /// <summary>Spans without a <c>db.system.name</c>.</summary>
    internal static readonly KopiTracing Default = new(null);

    /// <summary>The message that stands for an exception's own when errors are redacted: its type and nothing else of it.</summary>
    internal static string RedactedMessage(Type type) =>
        $"{type.FullName}: the message and stack trace were withheld, because RedactErrors is on.";

    private static readonly ActivitySource Source = new(KopiQueueDiagnostics.ActivitySourceName, KopiQueueDiagnostics.Version);

    private readonly string? _system;
    private readonly bool _redactErrors;

    /// <param name="databaseSystem">The <c>db.system.name</c> attribute (<see cref="DriverCapabilities.DatabaseSystem"/>), or <c>null</c> for none.</param>
    /// <param name="redactErrors">Whether a failed span reports only its exception's type (<see cref="KopiClientOptions.RedactErrors"/>).</param>
    public KopiTracing(string? databaseSystem, bool redactErrors = false) => (_system, _redactErrors) = (databaseSystem, redactErrors);

    /// <summary>
    /// Runs <paramref name="insert"/> in a <c>kopi.insert</c> span, with the trace context added to the jobs' metadata.
    /// </summary>
    /// <param name="jobs">The jobs, ready to insert.</param>
    /// <param name="insert">Inserts the jobs it is given.</param>
    public Task<T> InsertAsync<T>(IReadOnlyList<JobInsertParams> jobs, Func<IReadOnlyList<JobInsertParams>, Task<T>> insert) =>
        Activity.Current is null && !Source.HasListeners() ? insert(jobs) : InsertTracedAsync(jobs, insert);

    /// <summary>
    /// Starts an attempt's <c>kopi.process</c> span, linked to the job's insert, or returns <c>null</c> when nobody
    /// listens. It starts a trace of its own: a job can run long after its insert, and more than once.
    /// </summary>
    public Activity? StartProcess(JobRow job)
    {
        if (!Source.HasListeners())
        {
            return null;
        }

        var tags = Tags("process", "process");
        tags.Add("messaging.destination.name", job.Queue);
        tags.Add("messaging.message.id", job.Id.ToString(CultureInfo.InvariantCulture));
        tags.Add("kopi.job.kind", job.Kind);
        tags.Add("kopi.job.attempt", job.Attempt);
        ActivityLink[]? links = InsertContextOf(job.MetadataJson) is { } inserted ? [new ActivityLink(inserted)] : null;
        return Source.StartActivity($"kopi.process {job.Kind}", ActivityKind.Consumer, parentContext: default, tags, links);
    }

    /// <summary>Starts the span of one batch of a maintenance service, or returns <c>null</c> when nobody listens.</summary>
    public Activity? StartMaintenance(string service)
    {
        if (!Source.HasListeners())
        {
            return null;
        }

        var tags = new ActivityTagsCollection { { "kopi.maintenance.service", service } };
        AddSystem(tags);
        return Source.StartActivity($"kopi.maintenance.{service}", ActivityKind.Internal, parentContext: default, tags);
    }

    /// <summary>
    /// Marks a span as failed with <paramref name="exception"/>: with its message and stack trace, or with only its type
    /// when errors are redacted.
    /// </summary>
    public void Fail(Activity? span, Exception exception)
    {
        if (span is not null && _redactErrors)
        {
            Fail(span, exception.GetType(), RedactedMessage(exception.GetType()), stackTrace: null);
        }
        else if (span is not null)
        {
            span.SetStatus(ActivityStatusCode.Error, exception.Message);
            span.SetTag("error.type", exception.GetType().FullName);
            span.AddException(exception);
        }
    }

    /// <summary>
    /// Marks a span as failed with an exception of <paramref name="type"/>, but with a message and a stack trace that
    /// replace the exception's own, as an error handler does to keep secrets out of a job's errors (NFR-SEC-03).
    /// </summary>
    /// <param name="span">The span, or <c>null</c> for none.</param>
    /// <param name="type">The exception's type.</param>
    /// <param name="message">The message to give instead of the exception's.</param>
    /// <param name="stackTrace">The stack trace to give instead of the exception's, or <c>null</c> for none.</param>
    public static void Fail(Activity? span, Type type, string message, string? stackTrace)
    {
        if (span is not null)
        {
            span.SetStatus(ActivityStatusCode.Error, message);
            span.SetTag("error.type", type.FullName);
            var tags = new ActivityTagsCollection { { "exception.type", type.FullName }, { "exception.message", message } };
            if (stackTrace is not null)
            {
                tags.Add("exception.stacktrace", stackTrace);
            }

            span.AddEvent(new ActivityEvent("exception", tags: tags)); // the same event Activity.AddException adds
        }
    }

    /// <summary>
    /// The jobs with the current trace context in their metadata. A job that already has a <c>traceparent</c>, from its
    /// options or from middleware, keeps it. Without a W3C trace context, the jobs are returned as they are.
    /// </summary>
    internal static IReadOnlyList<JobInsertParams> WithTraceContext(IReadOnlyList<JobInsertParams> jobs)
    {
        if (Activity.Current is not { IdFormat: ActivityIdFormat.W3C, Id: { } traceParent } current)
        {
            return jobs;
        }

        var traceState = string.IsNullOrEmpty(current.TraceStateString) ? null : current.TraceStateString;
        string? alone = null; // the metadata of every job that has none of its own
        var traced = new JobInsertParams[jobs.Count];
        for (var i = 0; i < traced.Length; i++)
        {
            var job = jobs[i];
            traced[i] = job.MetadataJson == "{}"
                ? WithMetadata(job, alone ??= Add([], traceParent, traceState))
                : JsonNode.Parse(job.MetadataJson) is JsonObject metadata && !metadata.ContainsKey(TraceParentKey)
                    ? WithMetadata(job, Add(metadata, traceParent, traceState))
                    : job;
        }

        return traced;
    }

    /// <summary>The trace context saved in a job's metadata, or <c>null</c> when it has none, or one that is not valid.</summary>
    internal static ActivityContext? InsertContextOf(string metadataJson)
    {
        if (!metadataJson.Contains(TraceParentKey, StringComparison.Ordinal))
        {
            return null; // the usual case, without parsing
        }

        try
        {
            using var json = JsonDocument.Parse(metadataJson);
            return String(json.RootElement, TraceParentKey) is { } traceParent
                && ActivityContext.TryParse(traceParent, String(json.RootElement, TraceStateKey), isRemote: true, out var context)
                    ? context
                    : null;
        }
        catch (JsonException)
        {
            return null;
        }
    }

    private static string? String(JsonElement metadata, string key) =>
        metadata.ValueKind == JsonValueKind.Object && metadata.TryGetProperty(key, out var value) && value.ValueKind == JsonValueKind.String
            ? value.GetString()
            : null;

    private static string Add(JsonObject metadata, string traceParent, string? traceState)
    {
        metadata[TraceParentKey] = traceParent;
        metadata.Remove(TraceStateKey); // one without a traceparent belongs to no trace
        if (traceState is not null)
        {
            metadata[TraceStateKey] = traceState;
        }

        return metadata.ToJsonString();
    }

    private static JobInsertParams WithMetadata(JobInsertParams job, string metadataJson) => new()
    {
        Kind = job.Kind,
        ArgsJson = job.ArgsJson,
        Queue = job.Queue,
        State = job.State,
        Priority = job.Priority,
        MaxAttempts = job.MaxAttempts,
        ScheduledAt = job.ScheduledAt,
        MetadataJson = metadataJson,
        Tags = job.Tags,
        UniqueKey = job.UniqueKey,
        UniqueStates = job.UniqueStates,
    };

    private async Task<T> InsertTracedAsync<T>(IReadOnlyList<JobInsertParams> jobs, Func<IReadOnlyList<JobInsertParams>, Task<T>> insert)
    {
        using var span = StartInsert(jobs);
        try
        {
            var result = await insert(WithTraceContext(jobs)).ConfigureAwait(false);
            if (span is not null && result is IReadOnlyList<JobInsertResult> { Count: 1 } inserted)
            {
                span.SetTag("messaging.message.id", inserted[0].Job.Id.ToString(CultureInfo.InvariantCulture));
            }

            return result;
        }
        catch (Exception e)
        {
            Fail(span, e);
            throw;
        }
    }

    private Activity? StartInsert(IReadOnlyList<JobInsertParams> jobs)
    {
        if (!Source.HasListeners())
        {
            return null;
        }

        var tags = Tags("insert", "send");
        if (jobs.All(j => j.Queue == jobs[0].Queue))
        {
            tags.Add("messaging.destination.name", jobs[0].Queue);
        }

        if (jobs.All(j => j.Kind == jobs[0].Kind))
        {
            tags.Add("kopi.job.kind", jobs[0].Kind);
        }

        if (jobs.Count > 1)
        {
            tags.Add("messaging.batch.message_count", jobs.Count);
        }

        // A producer, not a client: this span's context is the one that goes with the jobs.
        return Source.StartActivity("kopi.insert", ActivityKind.Producer, parentContext: default, tags);
    }

    /// <summary>The attributes every messaging span has when it starts, so that samplers see them.</summary>
    private ActivityTagsCollection Tags(string operation, string type)
    {
        var tags = new ActivityTagsCollection
        {
            { "messaging.system", "kopiqueue" },
            { "messaging.operation.name", operation },
            { "messaging.operation.type", type },
        };
        AddSystem(tags);
        return tags;
    }

    private void AddSystem(ActivityTagsCollection tags)
    {
        if (_system is not null)
        {
            tags.Add("db.system.name", _system);
        }
    }
}
