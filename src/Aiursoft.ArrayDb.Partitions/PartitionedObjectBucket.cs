using System.Collections.Concurrent;
using Aiursoft.ArrayDb.Consts;
using Aiursoft.ArrayDb.ObjectBucket;
using Aiursoft.ArrayDb.ObjectBucket.Abstractions.Interfaces;
using Aiursoft.ArrayDb.WriteBuffer;

namespace Aiursoft.ArrayDb.Partitions;

public class PartitionedObjectBucket<T, TK> : IAsyncDisposable, IDisposable
    where T : PartitionedBucketEntity<TK>, new()
    where TK : notnull
{
    private sealed class OpenPartitionEntry(TK partitionId, IObjectBucket<T> bucket)
    {
        public TK PartitionId { get; } = partitionId;
        public IObjectBucket<T> Bucket { get; } = bucket;
        public int ActiveOperations;
    }

    private readonly struct PartitionLease(PartitionedObjectBucket<T, TK> owner, OpenPartitionEntry entry) : IDisposable
    {
        public TK PartitionId => entry.PartitionId;
        public IObjectBucket<T> Bucket => entry.Bucket;

        public void Dispose()
        {
            owner.ReleasePartition(entry);
        }
    }

    private readonly HashSet<TK> _knownPartitions = new();
    private readonly Dictionary<TK, LinkedListNode<OpenPartitionEntry>> _openPartitions = new();
    private readonly LinkedList<OpenPartitionEntry> _lruList = new();
    private readonly Dictionary<TK, Task> _openingPartitions = new();
    private readonly Dictionary<TK, Task> _closingPartitions = new();

    private readonly object _partitionsLock = new();
    private readonly string _databaseName;
    private readonly string _databaseDirectory;
    private readonly long _initialSizeIfNotExists;
    private readonly int _cachePageSize;
    private readonly int _maxCachedPagesCount;
    private readonly int _hotCacheItems;
    private readonly int _maxSleepMilliSecondsWhenCold;
    private readonly int _writeBufferStopSleepingWhenWriteBufferItemsMoreThan;
    private readonly int _maxOpenPartitions;
    private int _disposed;

    public PartitionedObjectBucket(string databaseName,
        string databaseDirectory,
        long initialSizeIfNotExists = Consts.Consts.DefaultPhysicalFileSize,
        int cachePageSize = Consts.Consts.ReadCachePageSize,
        int maxCachedPagesCount = Consts.Consts.MaxReadCachedPagesCount,
        int hotCacheItems = Consts.Consts.ReadCacheHotCacheItems,
        int maxSleepMilliSecondsWhenCold = Consts.Consts.MaxSleepMilliSecondsWhenCold,
        int writeBufferStopSleepingWhenWriteBufferItemsMoreThan = Consts.Consts.WriteBufferStopSleepingWhenWriteBufferItemsMoreThan,
        int maxOpenPartitions = Consts.Consts.DefaultMaxOpenPartitions)
    {
        _databaseName = databaseName;
        _databaseDirectory = databaseDirectory;
        _initialSizeIfNotExists = initialSizeIfNotExists;
        _cachePageSize = cachePageSize;
        _maxCachedPagesCount = maxCachedPagesCount;
        _hotCacheItems = hotCacheItems;
        _maxSleepMilliSecondsWhenCold = maxSleepMilliSecondsWhenCold;
        _writeBufferStopSleepingWhenWriteBufferItemsMoreThan = writeBufferStopSleepingWhenWriteBufferItemsMoreThan;
        _maxOpenPartitions = maxOpenPartitions;

        // Discover existing partitions lazily by filename without opening file handles.
        if (Directory.Exists(databaseDirectory))
        {
            var prefix = $"{databaseName}_";
            const string suffix = "_structure.dat";
            var files = Directory.GetFiles(databaseDirectory);
            foreach (var file in files)
            {
                var fileName = Path.GetFileName(file);
                if (fileName.StartsWith(prefix, StringComparison.Ordinal) &&
                    fileName.EndsWith(suffix, StringComparison.Ordinal) &&
                    fileName.Length > prefix.Length + suffix.Length)
                {
                    var partitionId = fileName.Substring(prefix.Length, fileName.Length - prefix.Length - suffix.Length);
                    var partitionIdTk = (TK)Convert.ChangeType(partitionId, typeof(TK));
                    _knownPartitions.Add(partitionIdTk);
                }
            }
        }
    }

    public int PartitionsCount
    {
        get
        {
            lock (_partitionsLock)
            {
                return _knownPartitions.Count;
            }
        }
    }

    public int OpenPartitionsCount
    {
        get
        {
            lock (_partitionsLock)
            {
                return _openPartitions.Count;
            }
        }
    }

    public string OutputStatistics()
    {
        List<PartitionLease> leases;
        int totalKnownCount;
        lock (_partitionsLock)
        {
            totalKnownCount = _knownPartitions.Count;
            leases = new List<PartitionLease>(_openPartitions.Count);
            foreach (var node in _openPartitions.Values)
            {
                node.Value.ActiveOperations++;
                leases.Add(new PartitionLease(this, node.Value));
            }
        }

        try
        {
            var selfReport = $@"
Partitioned object buket with item type {typeof(T).Name} and partition key {typeof(TK).Name} statistics:

* Current partitions count: {totalKnownCount}
* Currently open partitions count: {leases.Count}

";
            foreach (var lease in leases)
            {
                selfReport += "Partition " + lease.PartitionId + " statistics:\n";
                selfReport += lease.Bucket.OutputStatistics().AppendTabsEachLineHead() + "\n";
            }

            return selfReport;
        }
        finally
        {
            foreach (var lease in leases)
            {
                lease.Dispose();
            }
        }
    }

    // ReSharper disable once MemberCanBePrivate.Global
    public IObjectBucket<T> GetPartitionById(TK partitionId)
    {
        var entry = GetOrOpenPartitionEntry(partitionId, incrementActive: false);
        return entry.Bucket;
    }

    private PartitionLease AcquirePartition(TK partitionId)
    {
        var entry = GetOrOpenPartitionEntry(partitionId, incrementActive: true);
        return new PartitionLease(this, entry);
    }

    private void ReleasePartition(OpenPartitionEntry entry)
    {
        List<(TK Key, IObjectBucket<T> Bucket, TaskCompletionSource Tcs)>? evicted = null;
        lock (_partitionsLock)
        {
            entry.ActiveOperations--;
            if (_maxOpenPartitions > 0 && _openPartitions.Count > _maxOpenPartitions)
            {
                evicted = DetachIdlePartitionsLocked(excludeKey: default, hasExcludeKey: false);
            }
        }

        CloseEvictedPartitions(evicted);
    }

    protected virtual IObjectBucket<T> CreatePartitionBucket(
        TK partitionId,
        string structureFilePath,
        string stringFilePath)
    {
        return new BufferedObjectBuckets<T>(
            new ObjectBucket<T>(
                structureFilePath,
                stringFilePath,
                _initialSizeIfNotExists,
                _cachePageSize,
                _maxCachedPagesCount,
                _hotCacheItems),
            _maxSleepMilliSecondsWhenCold,
            _writeBufferStopSleepingWhenWriteBufferItemsMoreThan);
    }

    private OpenPartitionEntry GetOrOpenPartitionEntry(TK partitionId, bool incrementActive)
    {
        while (true)
        {
            Task? waitTask = null;
            TaskCompletionSource? openTcs = null;

            lock (_partitionsLock)
            {
                ObjectDisposedException.ThrowIf(_disposed != 0, this);

                if (_closingPartitions.TryGetValue(partitionId, out var closingTask))
                {
                    waitTask = closingTask;
                }
                else if (_openingPartitions.TryGetValue(partitionId, out var openingTask))
                {
                    waitTask = openingTask;
                }
                else if (_openPartitions.TryGetValue(partitionId, out var existingNode))
                {
                    _lruList.Remove(existingNode);
                    _lruList.AddLast(existingNode);
                    var existingEntry = existingNode.Value;
                    if (incrementActive)
                    {
                        existingEntry.ActiveOperations++;
                    }

                    return existingEntry;
                }
                else
                {
                    openTcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                    _openingPartitions[partitionId] = openTcs.Task;
                }
            }

            if (waitTask != null)
            {
                waitTask.GetAwaiter().GetResult();
                continue;
            }

            IObjectBucket<T>? createdBucket = null;
            OpenPartitionEntry? entry = null;
            List<(TK Key, IObjectBucket<T> Bucket, TaskCompletionSource Tcs)>? evicted = null;
            var disposedDuringOpen = false;
            try
            {
                var structureFilePath = GetStructureFilePath(partitionId);
                var stringFilePath = GetStringFilePath(partitionId);
                createdBucket = CreatePartitionBucket(partitionId, structureFilePath, stringFilePath);

                lock (_partitionsLock)
                {
                    _openingPartitions.Remove(partitionId);
                    if (_disposed != 0)
                    {
                        disposedDuringOpen = true;
                    }
                    else
                    {
                        entry = new OpenPartitionEntry(partitionId, createdBucket);
                        if (incrementActive)
                        {
                            entry.ActiveOperations++;
                        }

                        var node = _lruList.AddLast(entry);
                        _openPartitions[partitionId] = node;
                        _knownPartitions.Add(partitionId);

                        if (_maxOpenPartitions > 0 && _openPartitions.Count > _maxOpenPartitions)
                        {
                            evicted = DetachIdlePartitionsLocked(excludeKey: partitionId, hasExcludeKey: true);
                        }
                    }
                }
            }
            catch
            {
                lock (_partitionsLock)
                {
                    _openingPartitions.Remove(partitionId);
                }

                openTcs!.TrySetResult();
                if (createdBucket != null)
                {
                    try
                    {
                        createdBucket.DisposeAsync().AsTask().GetAwaiter().GetResult();
                    }
                    catch
                    {
                        // Preserve original open exception.
                    }
                }

                throw;
            }

            openTcs!.TrySetResult();
            if (disposedDuringOpen)
            {
                createdBucket.DisposeAsync().AsTask().GetAwaiter().GetResult();
                throw new ObjectDisposedException(nameof(PartitionedObjectBucket<T, TK>));
            }

            CloseEvictedPartitions(evicted);
            return entry!;
        }
    }

    // Caller must hold _partitionsLock.
    private List<(TK Key, IObjectBucket<T> Bucket, TaskCompletionSource Tcs)>? DetachIdlePartitionsLocked(
        TK? excludeKey,
        bool hasExcludeKey)
    {
        List<(TK Key, IObjectBucket<T> Bucket, TaskCompletionSource Tcs)>? toClose = null;
        var current = _lruList.First;
        while (current != null && _openPartitions.Count > _maxOpenPartitions)
        {
            var next = current.Next;
            var candidate = current.Value;
            var isExcluded = hasExcludeKey && EqualityComparer<TK>.Default.Equals(candidate.PartitionId, excludeKey!);

            if (!isExcluded && candidate.ActiveOperations == 0)
            {
                _lruList.Remove(current);
                _openPartitions.Remove(candidate.PartitionId);
                var tcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                _closingPartitions[candidate.PartitionId] = tcs.Task;
                toClose ??= [];
                toClose.Add((candidate.PartitionId, candidate.Bucket, tcs));
            }

            current = next;
        }

        return toClose;
    }

    private void CloseEvictedPartitions(List<(TK Key, IObjectBucket<T> Bucket, TaskCompletionSource Tcs)>? evicted)
    {
        if (evicted == null || evicted.Count == 0)
        {
            return;
        }

        foreach (var (key, bucket, tcs) in evicted)
        {
            _ = Task.Run(async () =>
            {
                try
                {
                    await bucket.DisposeAsync();
                }
                catch
                {
                    // Avoid unobserved background exceptions during LRU eviction.
                }
                finally
                {
                    lock (_partitionsLock)
                    {
                        _closingPartitions.Remove(key);
                    }

                    tcs.TrySetResult();
                }
            });
        }
    }

    private string GetStructureFilePath(TK partitionId) =>
        Path.Combine(_databaseDirectory, $"{_databaseName}_{partitionId}_structure.dat");

    private string GetStringFilePath(TK partitionId) =>
        Path.Combine(_databaseDirectory, $"{_databaseName}_{partitionId}_string.dat");

    public void AddToPartition(TK partitionKey, params T[] objs)
    {
        if (objs.Length == 0)
        {
            return;
        }

        using var lease = AcquirePartition(partitionKey);
        lease.Bucket.Add(objs);
    }

    public void Add(params T[] objs)
    {
        if (objs.Length == 0)
        {
            return;
        }

        var firstKey = objs[0].PartitionId;
        if (objs.Length == 1)
        {
            AddToPartition(firstKey, objs);
            return;
        }

        var allSamePartition = true;
        var comparer = EqualityComparer<TK>.Default;
        for (var i = 1; i < objs.Length; i++)
        {
            if (!comparer.Equals(objs[i].PartitionId, firstKey))
            {
                allSamePartition = false;
                break;
            }
        }

        if (allSamePartition)
        {
            AddToPartition(firstKey, objs);
            return;
        }

        var objsByPartition = objs.GroupBy(x => x.PartitionId);
        Parallel.ForEach(objsByPartition, partition =>
        {
            using var lease = AcquirePartition(partition.Key);
            lease.Bucket.Add(partition.ToArray());
        });
    }

    public (int StartOffset, int TotalCount, T[] Items) ReadRange(TK partitionKey, int start, int take)
    {
        using var lease = AcquirePartition(partitionKey);
        var totalCount = lease.Bucket.Count;
        var clampedStart = Math.Clamp(start, 0, totalCount);
        var clampedTake = Math.Max(0, take);
        var actualTake = Math.Min(clampedTake, totalCount - clampedStart);
        if (actualTake <= 0)
        {
            return (clampedStart, totalCount, []);
        }

        var items = lease.Bucket.ReadBulk(clampedStart, actualTake);
        foreach (var item in items)
        {
            item.PartitionId = partitionKey;
        }

        return (clampedStart, totalCount, items);
    }

    public (int StartOffset, int TotalCount, T[] Items) ReadTail(TK partitionKey, int take)
    {
        using var lease = AcquirePartition(partitionKey);
        var totalCount = lease.Bucket.Count;
        var clampedTake = Math.Max(0, take);
        var start = Math.Max(0, totalCount - clampedTake);
        var actualTake = totalCount - start;
        if (actualTake <= 0)
        {
            return (totalCount, totalCount, []);
        }

        var items = lease.Bucket.ReadBulk(start, actualTake);
        foreach (var item in items)
        {
            item.PartitionId = partitionKey;
        }

        return (start, totalCount, items);
    }

    public T Read(TK partitionKey, int index)
    {
        using var lease = AcquirePartition(partitionKey);
        var item = lease.Bucket.Read(index);
        item.PartitionId = partitionKey;
        return item;
    }

    public T[] ReadBulk(TK partitionKey, int indexFrom, int count)
    {
        using var lease = AcquirePartition(partitionKey);
        var result = lease.Bucket.ReadBulk(indexFrom, count);
        foreach (var item in result)
        {
            item.PartitionId = partitionKey;
        }

        return result;
    }

    public T[] ReadAll()
    {
        TK[] keysSnapshot;
        lock (_partitionsLock)
        {
            keysSnapshot = _knownPartitions.ToArray();
        }

        var results = new ConcurrentBag<T>();
        Parallel.ForEach(keysSnapshot, key =>
        {
            using var lease = AcquirePartition(key);
            var partitionResults = lease.Bucket.ReadBulk(0, lease.Bucket.Count);
            foreach (var result in partitionResults)
            {
                result.PartitionId = key;
                results.Add(result);
            }
        });
        return results.ToArray();
    }

    public int Count()
    {
        TK[] keysSnapshot;
        lock (_partitionsLock)
        {
            keysSnapshot = _knownPartitions.ToArray();
        }

        var totalItemsCount = 0;
        foreach (var key in keysSnapshot)
        {
            using var lease = AcquirePartition(key);
            totalItemsCount += lease.Bucket.Count;
        }

        return totalItemsCount;
    }

    public int Count(TK partitionKey)
    {
        using var lease = AcquirePartition(partitionKey);
        return lease.Bucket.Count;
    }

    public async Task DeletePartitionAsync(TK partitionKey)
    {
        IObjectBucket<T>? openBucket = null;
        TaskCompletionSource? tcs = null;

        while (true)
        {
            Task? waitTask = null;
            lock (_partitionsLock)
            {
                if (_closingPartitions.TryGetValue(partitionKey, out var closingTask))
                {
                    // Wait outside lock for ongoing eviction to finish before deleting files.
                    waitTask = closingTask;
                }
                else if (_openingPartitions.TryGetValue(partitionKey, out var openingTask))
                {
                    // Wait outside lock for ongoing open to finish before deleting files.
                    waitTask = openingTask;
                }
                else if (!_knownPartitions.Contains(partitionKey))
                {
                    throw new InvalidOperationException($"Partition {partitionKey} not found!");
                }
                else
                {
                    _knownPartitions.Remove(partitionKey);
                    if (_openPartitions.TryGetValue(partitionKey, out var node))
                    {
                        _lruList.Remove(node);
                        _openPartitions.Remove(partitionKey);
                        openBucket = node.Value.Bucket;
                    }

                    tcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                    _closingPartitions[partitionKey] = tcs.Task;
                }
            }

            if (waitTask != null)
            {
                await waitTask;
                continue;
            }

            break;
        }

        try
        {
            if (openBucket != null)
            {
                await openBucket.DeleteAsync();
                await openBucket.DisposeAsync();
            }
            else
            {
                var structureFilePath = GetStructureFilePath(partitionKey);
                var stringFilePath = GetStringFilePath(partitionKey);
                if (File.Exists(structureFilePath))
                {
                    File.Delete(structureFilePath);
                }

                if (File.Exists(stringFilePath))
                {
                    File.Delete(stringFilePath);
                }
            }
        }
        finally
        {
            lock (_partitionsLock)
            {
                _closingPartitions.Remove(partitionKey);
            }

            tcs?.TrySetResult();
        }
    }

    public IEnumerable<T> AsEnumerable(TK partitionKey, int bufferedReadPageSize = Consts.Consts.AsEnumerablePageSize)
    {
        using var lease = AcquirePartition(partitionKey);
        foreach (var item in lease.Bucket.AsEnumerable(bufferedReadPageSize))
        {
            item.PartitionId = partitionKey;
            yield return item;
        }
    }

    public IEnumerable<T> AsReverseEnumerable(TK partitionKey, int bufferedReadPageSize = Consts.Consts.AsEnumerablePageSize)
    {
        using var lease = AcquirePartition(partitionKey);
        foreach (var item in lease.Bucket.AsReverseEnumerable(bufferedReadPageSize))
        {
            item.PartitionId = partitionKey;
            yield return item;
        }
    }

    public async Task SyncAsync()
    {
        List<PartitionLease> leases;
        lock (_partitionsLock)
        {
            leases = new List<PartitionLease>(_openPartitions.Count);
            foreach (var node in _openPartitions.Values)
            {
                node.Value.ActiveOperations++;
                leases.Add(new PartitionLease(this, node.Value));
            }
        }

        try
        {
            var allSyncTasks = leases.Select(lease => lease.Bucket.SyncAsync()).ToArray();
            await Task.WhenAll(allSyncTasks);
        }
        finally
        {
            foreach (var lease in leases)
            {
                lease.Dispose();
            }
        }
    }

    public async ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0)
        {
            return;
        }

        Task[] openingTasks;
        Task[] closingTasks;
        List<IObjectBucket<T>> openBuckets;
        lock (_partitionsLock)
        {
            openingTasks = _openingPartitions.Values.ToArray();
            closingTasks = _closingPartitions.Values.ToArray();
            openBuckets = _openPartitions.Values.Select(node => node.Value.Bucket).ToList();
            _openPartitions.Clear();
            _lruList.Clear();
        }

        if (openingTasks.Length > 0)
        {
            await Task.WhenAll(openingTasks);
        }

        if (closingTasks.Length > 0)
        {
            await Task.WhenAll(closingTasks);
        }

        if (openBuckets.Count > 0)
        {
            await Task.WhenAll(openBuckets.Select(bucket => bucket.DisposeAsync().AsTask()));
        }
    }

    public void Dispose()
    {
        DisposeAsync().AsTask().GetAwaiter().GetResult();
    }
}
