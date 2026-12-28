using System.Buffers;
using System.Diagnostics.CodeAnalysis;
using System.Text;
using Aiursoft.ArrayDb.Consts;
using Aiursoft.ArrayDb.FilePersists.Services;

namespace Aiursoft.ArrayDb.ReadLruCache;

/// <summary>
/// Represents a service for accessing and caching file data.
/// </summary>
public class CachedFileAccessService(
    string path,
    long initialUnderlyingFileSizeIfNotExists, // 16 MB
    int cachePageSize, // 16 MB
    int maxCachedPagesCount, // 64 pages cached in memory at most (1 GB)
    int hotCacheItems) : IDisposable // most recent 16 pages are considered hot and will not be moved even they are used
{
    private readonly FileAccessService _underlyingAccessService = new(path, initialUnderlyingFileSizeIfNotExists);
    private readonly Dictionary<long, (byte[] Data, LinkedListNode<long> Node)> _cache = new();
    private readonly LinkedList<long> _lruList = new();
    private readonly ReaderWriterLockSlim _cacheLock = new();
    private long _writeVersion;
    private int _inFlightWrites;
    private int _disposed;
    public int CacheHitCount;
    public int CacheMissCount;
    public int LruUpdateCount;
    public int CacheWriteCount;
    public int RemoveFromCacheCount;
    
    [ExcludeFromCodeCoverage]
    public void ResetAllStatistics()
    {
        CacheHitCount = 0;
        CacheMissCount = 0;
        LruUpdateCount = 0;
        CacheWriteCount = 0;
        RemoveFromCacheCount = 0;
    }

    public string OutputCacheReport()
    {
        return $@"
Cache usage report:

* Cache hit count: {CacheHitCount}
* Cache miss count: {CacheMissCount}
* Page move last events count: {LruUpdateCount}
* Write to cache events count: {CacheWriteCount}
* Remove from cache events count: {RemoveFromCacheCount}

Underlying file access service statistics:
{_underlyingAccessService.OutputStatistics().AppendTabsEachLineHead()}
";
    }

    public void WriteInFile(long offset, byte[] data)
    {
        WriteInFile(offset, data.AsSpan());
    }

    public void WriteInFile(long offset, ReadOnlySpan<byte> data)
    {
        if (data.Length == 0)
        {
            _underlyingAccessService.WriteInFile(offset, data);
            return;
        }

        _cacheLock.EnterWriteLock();
        try
        {
            _inFlightWrites++;
            _writeVersion++;
            var startPage = offset / cachePageSize;
            var endPage = (offset + data.Length - 1) / cachePageSize;
            var dataOffset = 0;

            for (var page = startPage; page <= endPage; page++)
            {
                var pageStart = page == startPage ? (int)(offset % cachePageSize) : 0;
                var bytesToWrite = Math.Min(data.Length - dataOffset, cachePageSize - pageStart);

                if (_cache.TryGetValue(page, out var cachedEntry))
                {
                    Interlocked.Increment(ref CacheWriteCount);
                    data.Slice(dataOffset, bytesToWrite).CopyTo(cachedEntry.Data.AsSpan(pageStart, bytesToWrite));
                }

                dataOffset += bytesToWrite;
            }
        }
        finally
        {
            _cacheLock.ExitWriteLock();
        }

        try
        {
            _underlyingAccessService.WriteInFile(offset, data);
        }
        finally
        {
            _cacheLock.EnterWriteLock();
            try
            {
                _writeVersion++;
                _inFlightWrites--;
            }
            finally
            {
                _cacheLock.ExitWriteLock();
            }
        }
    }

    public void ReadInto(long offset, Span<byte> destination)
    {
        var remaining = destination.Length;
        var currentOffset = offset;
        var destOffset = 0;

        while (remaining > 0)
        {
            var pageOffset = currentOffset / cachePageSize;
            var pageStart = (int)(currentOffset % cachePageSize);
            var bytesToRead = Math.Min(remaining, cachePageSize - pageStart);

            var pageData = GetPageFromCache(pageOffset);
            pageData.AsSpan(pageStart, bytesToRead).CopyTo(destination.Slice(destOffset, bytesToRead));

            currentOffset += bytesToRead;
            destOffset += bytesToRead;
            remaining -= bytesToRead;
        }
    }

    public byte[] ReadInFile(long offset, int length)
    {
        if (length == 0)
        {
            return Array.Empty<byte>();
        }

        var result = new byte[length];
        ReadInto(offset, result);
        return result;
    }

    public string ReadStringUtf8(long offset, int length)
    {
        if (length < 0)
        {
            throw new ArgumentOutOfRangeException(nameof(length));
        }

        if (length == 0)
        {
            return string.Empty;
        }

        var pageOffset = offset / cachePageSize;
        var pageStart = (int)(offset % cachePageSize);
        if (pageStart + length <= cachePageSize)
        {
            var pageData = GetPageFromCache(pageOffset);
            return Encoding.UTF8.GetString(pageData, pageStart, length);
        }

        var rented = ArrayPool<byte>.Shared.Rent(length);
        try
        {
            ReadInto(offset, rented.AsSpan(0, length));
            return Encoding.UTF8.GetString(rented, 0, length);
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(rented);
        }
    }

    public TResult ReadWithBuffer<TState, TResult>(
        long offset,
        int length,
        TState state,
        Func<byte[], int, TState, TResult> reader)
    {
        if (length < 0)
        {
            throw new ArgumentOutOfRangeException(nameof(length));
        }

        if (length == 0)
        {
            return reader(Array.Empty<byte>(), 0, state);
        }

        var pageOffset = offset / cachePageSize;
        var pageStart = (int)(offset % cachePageSize);
        if (pageStart + length <= cachePageSize)
        {
            var pageData = GetPageFromCache(pageOffset);
            return reader(pageData, pageStart, state);
        }

        var rented = ArrayPool<byte>.Shared.Rent(length);
        try
        {
            ReadInto(offset, rented.AsSpan(0, length));
            return reader(rented, 0, state);
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(rented);
        }
    }

    private byte[] GetPageFromCache(long pageOffset)
    {
        long versionBefore;
        bool hadInFlightWrite;
        var needsLruPromote = false;

        _cacheLock.EnterReadLock();
        try
        {
            if (_cache.TryGetValue(pageOffset, out var entry))
            {
                if (!ShouldUpdateLru(pageOffset))
                {
                    Interlocked.Increment(ref CacheHitCount);
                    return entry.Data;
                }

                needsLruPromote = true;
                versionBefore = 0;
                hadInFlightWrite = false;
            }
            else
            {
                versionBefore = _writeVersion;
                hadInFlightWrite = _inFlightWrites > 0;
            }
        }
        finally
        {
            _cacheLock.ExitReadLock();
        }

        if (needsLruPromote)
        {
            _cacheLock.EnterWriteLock();
            try
            {
                if (_cache.TryGetValue(pageOffset, out var entry))
                {
                    if (ShouldUpdateLru(pageOffset))
                    {
                        _lruList.Remove(entry.Node);
                        _lruList.AddLast(entry.Node);
                        Interlocked.Increment(ref LruUpdateCount);
                    }

                    Interlocked.Increment(ref CacheHitCount);
                    return entry.Data;
                }

                versionBefore = _writeVersion;
                hadInFlightWrite = _inFlightWrites > 0;
            }
            finally
            {
                _cacheLock.ExitWriteLock();
            }
        }

        // Read from disk outside the lock so that cache-hit requests are not blocked.
        var pageData = _underlyingAccessService.ReadInFile(pageOffset * cachePageSize, cachePageSize);
        Interlocked.Increment(ref CacheMissCount);

        _cacheLock.EnterWriteLock();
        try
        {
            // Double-check: another thread may have loaded the same page while we were reading.
            if (_cache.TryGetValue(pageOffset, out var existing))
            {
                return existing.Data;
            }

            if (!hadInFlightWrite && _writeVersion == versionBefore)
            {
                AddToCache(pageOffset, pageData);
            }

            return pageData;
        }
        finally
        {
            _cacheLock.ExitWriteLock();
        }
    }

    private bool ShouldUpdateLru(long pageOffset)
    {
        var pointer = _lruList.Last;
        if (pointer == null)
        {
            // No item in LRU list
            return false;
        }
        for (var i = 0; i < hotCacheItems && pointer != null; i++)
        {
            if (pointer.Value == pageOffset)
            {
                return false;
            }

            pointer = pointer.Previous;
        }

        return true;
    }

    // Caller must hold _cacheLock write lock.
    private void AddToCache(long pageOffset, byte[] data)
    {
        while (_cache.Count >= maxCachedPagesCount && _lruList.Count > 0)
        {
            var oldestPage = _lruList.First!.Value;
            _lruList.RemoveFirst();
            _cache.Remove(oldestPage);
            Interlocked.Increment(ref RemoveFromCacheCount);
        }

        var node = _lruList.AddLast(pageOffset);
        _cache[pageOffset] = (data, node);
    }

    public async Task DeleteAsync()
    {
        _cacheLock.EnterWriteLock();
        try
        {
            _cache.Clear();
            _lruList.Clear();
        }
        finally
        {
            _cacheLock.ExitWriteLock();
        }

        await _underlyingAccessService.DeleteAsync();
    }

    public void Dispose()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0)
        {
            return;
        }

        _cacheLock.EnterWriteLock();
        try
        {
            _cache.Clear();
            _lruList.Clear();
        }
        finally
        {
            _cacheLock.ExitWriteLock();
        }

        _underlyingAccessService.Dispose();
        _cacheLock.Dispose();
    }
}