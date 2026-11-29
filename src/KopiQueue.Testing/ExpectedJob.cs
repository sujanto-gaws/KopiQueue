using System.Text.Json;
using KopiQueue.Serialization;

namespace KopiQueue.Testing;

/// <summary>
/// One job that <see cref="KopiClientAssertions.RequireManyInsertedAsync"/> expects. Create it with <see cref="Of{TArgs}"/>.
/// </summary>
public sealed class ExpectedJob
{
    private readonly Func<IJobArgsSerializer, JobRow, bool>? _matches;

    private ExpectedJob(string kind, Func<IJobArgsSerializer, JobRow, bool>? matches)
    {
        Kind = kind;
        _matches = matches;
    }

    /// <summary>The job's kind.</summary>
    public string Kind { get; }

    /// <summary>Expects a job of <typeparamref name="TArgs"/>'s kind.</summary>
    /// <typeparam name="TArgs">The job's args type, with a <see cref="JobKindAttribute"/>.</typeparam>
    /// <param name="predicate">What the job must be like, such as its args or its queue. <c>null</c> accepts any job of the kind.</param>
    /// <returns>The expectation.</returns>
    /// <exception cref="KopiQueueConfigurationException"><typeparamref name="TArgs"/> has no valid <see cref="JobKindAttribute"/>.</exception>
    public static ExpectedJob Of<TArgs>(Func<Job<TArgs>, bool>? predicate = null)
        where TArgs : IJobArgs =>
        new(JobKindRegistry.GetKind<TArgs>(), predicate is null ? null : (serializer, job) => predicate(Read<TArgs>(serializer, job)));

    /// <summary>Whether <paramref name="job"/> is of the kind, and passes the predicate. Reads its args only for a predicate.</summary>
    internal bool Matches(IJobArgsSerializer serializer, JobRow job) =>
        string.Equals(job.Kind, Kind, StringComparison.Ordinal) && (_matches is null || _matches(serializer, job));

    /// <summary>Reads a job's args, as a worker's client does.</summary>
    /// <exception cref="KopiAssertionException">The stored args are not valid for <typeparamref name="TArgs"/>.</exception>
    internal static Job<TArgs> Read<TArgs>(IJobArgsSerializer serializer, JobRow job)
        where TArgs : IJobArgs
    {
        try
        {
            return new Job<TArgs>(job, (TArgs)serializer.Deserialize(job.ArgsJson, typeof(TArgs)));
        }
        catch (JsonException e)
        {
            throw new KopiAssertionException($"The args of job {job.Id} ('{job.Kind}') cannot be read as {typeof(TArgs).FullName}: {e.Message}", e);
        }
    }
}
