namespace KopiQueue.Testing;

/// <summary>An assertion of <see cref="KopiClientAssertions"/> failed. Every test framework reports it as a failed test.</summary>
public class KopiAssertionException : Exception
{
    /// <summary>Creates an exception with a default message.</summary>
    public KopiAssertionException()
    {
    }

    /// <summary>Creates an exception with <paramref name="message"/>.</summary>
    public KopiAssertionException(string? message)
        : base(message)
    {
    }

    /// <summary>Creates an exception with <paramref name="message"/> caused by <paramref name="innerException"/>.</summary>
    public KopiAssertionException(string? message, Exception? innerException)
        : base(message, innerException)
    {
    }
}
