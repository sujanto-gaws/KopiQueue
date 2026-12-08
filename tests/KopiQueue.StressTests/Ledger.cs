namespace KopiQueue.StressTests;

/// <summary>What the runner knows about a job number (<see cref="WorkArgs.N"/>).</summary>
[Flags]
internal enum NumberFlag
{
    None = 0,

    /// <summary>An inserter tried to insert it.</summary>
    Attempted = 1,

    /// <summary>Its insert, or its transaction, was seen to commit.</summary>
    Committed = 2,

    /// <summary>Rolled back on purpose, or failed before its commit: it must never exist.</summary>
    RolledBack = 4,

    /// <summary>Its insert or commit failed, so it may or may not exist.</summary>
    Ambiguous = 8,

    /// <summary>An inserter asked for its cancellation.</summary>
    CancelRequested = 16,

    /// <summary>A check found its job finished and checked it.</summary>
    Checked = 32,
}

/// <summary>
/// A byte of <see cref="NumberFlag"/> per job number, safe to set from several threads. Numbers run from 1 up, so a
/// 72-hour soak's 40 million or so take about 40 MB, where a set of them would take gigabytes.
/// </summary>
internal sealed class NumberFlags
{
    private const int ChunkShift = 14; // 16,384 ints, 65,536 numbers, per chunk
    private const int ChunkInts = 1 << ChunkShift;

    private readonly int[]?[] _chunks = new int[]?[1 << 14]; // up to a billion numbers
    private readonly long[] _counts = new long[8];

    /// <summary>Sets a flag; true if it wasn't set before.</summary>
    public bool Set(long n, NumberFlag flag)
    {
        var (chunk, index, shift) = Locate(n);
        var bits = (int)flag << shift;
        var before = Interlocked.Or(ref Chunk(chunk)[index], bits);
        if ((before & bits) != 0)
        {
            return false;
        }

        Interlocked.Increment(ref _counts[System.Numerics.BitOperations.Log2((uint)flag)]);
        return true;
    }

    public NumberFlag Get(long n)
    {
        var (chunk, index, shift) = Locate(n);
        return Volatile.Read(ref _chunks[chunk]) is { } ints ? (NumberFlag)((Volatile.Read(ref ints[index]) >> shift) & 0xFF) : NumberFlag.None;
    }

    public bool Has(long n, NumberFlag flag) => (Get(n) & flag) == flag;

    /// <summary>How many numbers have the flag.</summary>
    public long Count(NumberFlag flag) => Interlocked.Read(ref _counts[System.Numerics.BitOperations.Log2((uint)flag)]);

    /// <summary>The numbers from 1 to <paramref name="max"/> whose flags pass <paramref name="match"/>, in order.</summary>
    public IEnumerable<long> Where(long max, Func<NumberFlag, bool> match)
    {
        for (var n = 1L; n <= max; n++)
        {
            if (match(Get(n)))
            {
                yield return n;
            }
        }
    }

    private static (int Chunk, int Index, int Shift) Locate(long n)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(n);
        var word = n >> 2;
        return ((int)(word >> ChunkShift), (int)(word & (ChunkInts - 1)), (int)(n & 3) * 8);
    }

    private int[] Chunk(int chunk)
    {
        if (Volatile.Read(ref _chunks[chunk]) is { } ints)
        {
            return ints;
        }

        Interlocked.CompareExchange(ref _chunks[chunk], new int[ChunkInts], null);
        return _chunks[chunk]!;
    }
}

/// <summary>A set of job ids, a bit each: the jobs already checked. Ids grow from 1, so a soak's take a few MB. Not thread-safe.</summary>
internal sealed class IdSet
{
    private const int ChunkShift = 16; // 65,536 longs, 4 million ids, per chunk

    private readonly Dictionary<long, ulong[]> _chunks = [];

    public long Count { get; private set; }

    public bool Contains(long id) =>
        id >= 0 && _chunks.TryGetValue(id >> (ChunkShift + 6), out var words) && (words[(id >> 6) & ((1 << ChunkShift) - 1)] & (1UL << (int)(id & 63))) != 0;

    public bool Add(long id)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(id);
        if (!_chunks.TryGetValue(id >> (ChunkShift + 6), out var words))
        {
            words = new ulong[1 << ChunkShift];
            _chunks[id >> (ChunkShift + 6)] = words;
        }

        ref var word = ref words[(id >> 6) & ((1 << ChunkShift) - 1)];
        var bit = 1UL << (int)(id & 63);
        if ((word & bit) != 0)
        {
            return false;
        }

        word |= bit;
        Count++;
        return true;
    }
}
