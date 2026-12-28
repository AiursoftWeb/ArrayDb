using System.Collections.Concurrent;
using System.Diagnostics.CodeAnalysis;
using System.Runtime.ExceptionServices;
using Aiursoft.ArrayDb.Consts;
using Aiursoft.ArrayDb.ObjectBucket.Abstractions.Interfaces;
using Aiursoft.ArrayDb.WriteBuffer.Core;

namespace Aiursoft.ArrayDb.WriteBuffer;

/// <summary>
/// Represents a class for managing buffered objects in buckets.
/// </summary>
/// <typeparam name="T">The type of objects to be stored in the buckets.</typeparam>
/// <param name="innerBucket">The underlying object bucket to store the objects.</param>
public class BufferedObjectBuckets<T>(
    IObjectBucket<T> innerBucket,
    int maxSleepMilliSecondsWhenCold = Consts.Consts.MaxSleepMilliSecondsWhenCold,
    int stopSleepingWhenWriteBufferItemsMoreThan = Consts.Consts.WriteBufferStopSleepingWhenWriteBufferItemsMoreThan)
    : IObjectBucket<T> where T : new()
{
    private Task _engine = Task.CompletedTask;
    private Task _coolDownEngine = Task.CompletedTask;
    private bool _isWriting;
    private bool _isCoolingDown;
    private ExceptionDispatchInfo? _lastBackgroundException;
    private readonly CancellationTokenSource _disposeCts = new();
    private int _disposed;
    private readonly ReaderWriterLockSlim _bufferLock = new();

    /// <summary>
    /// This lock protects from swapping the active and secondary buffers at the same time.
    /// </summary>
    private readonly object _bufferWriteSwapLock = new();

    /// <summary>
    /// This lock protects from switching the engine status at the same time.
    /// </summary>
    private readonly object _engineStatusSwitchLock = new();

    private ConcurrentQueue<T> _activeBuffer = new();
    private ConcurrentQueue<T> _secondaryBuffer = new();
    private T[] _flushingBuffer = Array.Empty<T>();
    private int _flushingBaseCount;

    public bool IsCold
    {
        get
        {
            lock (_engineStatusSwitchLock)
            {
                return !_isWriting && !_isCoolingDown;
            }
        }
    }

    public bool IsHot => !IsCold;

    public Exception? LastWriteException
    {
        get
        {
            lock (_engineStatusSwitchLock)
            {
                return _lastBackgroundException?.SourceException;
            }
        }
    }

    public int Count
    {
        get
        {
            _bufferLock.EnterReadLock(); // Get the buffer in a thread-safe way.
            try
            {
                var flushing = _flushingBuffer;
                var baseCount = flushing.Length > 0 ? _flushingBaseCount + flushing.Length : innerBucket.Count;
                return baseCount + _activeBuffer.Count;
            }
            finally
            {
                _bufferLock.ExitReadLock();
            }
        }
    }

    // Statistics
    public int WriteTimesCount;
    public int WriteItemsCount;
    public int ActualWriteTimesCount;
    public int ActualWriteItemsCount;
    public int CoolDownEventsCount;

    public int BufferedItemsCount
    {
        get
        {
            _bufferLock.EnterReadLock();
            try
            {
                lock (_bufferWriteSwapLock)
                {
                    return _flushingBuffer.Length + _activeBuffer.Count;
                }
            }
            finally
            {
                _bufferLock.ExitReadLock();
            }
        }
    }

    [ExcludeFromCodeCoverage]
    public void ResetAllStatistics()
    {
        WriteTimesCount = 0;
        WriteItemsCount = 0;
        ActualWriteTimesCount = 0;
        ActualWriteItemsCount = 0;
        CoolDownEventsCount = 0;
    }

    public string OutputStatistics()
    {
        return $@"
Buffered object repository with item type {typeof(T).Name} statistics:

* Current instance status: {(IsHot ? "Hot" : "Cold")}
* Is cooling down: {!_coolDownEngine.IsCompleted}
* Is writing: {!_engine.IsCompleted}
* Buffered items count: {BufferedItemsCount}
* Write times count: {WriteTimesCount}
* Write items count: {WriteItemsCount}
* Actual write events count: {ActualWriteTimesCount}
* Actual write items count: {ActualWriteItemsCount}
* Cool down events count: {CoolDownEventsCount}

Underlying object bucket statistics:
{innerBucket.OutputStatistics().AppendTabsEachLineHead()}
";
    }

    public void Add(params T[] objs)
    {
        // This method provides a way to add object without blocking the thread.
        // Just add to buffer, and wake the engine to write them. Engine works in another thread.

        // Update statistics
        Interlocked.Increment(ref WriteTimesCount);
        Interlocked.Add(ref WriteItemsCount, objs.Length);

        lock (_bufferWriteSwapLock)
        {
            foreach (var obj in objs)
            {
                _activeBuffer.Enqueue(obj);
            }
        }

        if (objs.Length == 0)
        {
            return;
        }

        // Wake the write engine under the status lock to prevent lost wakeups.
        lock (_engineStatusSwitchLock)
        {
            if (_isWriting || _isCoolingDown)
            {
                return;
            }

            _isWriting = true;
            _engine = Task.Run(WriteBuffered);
        }
    }

    private void WriteBuffered() // Only executed by one background worker at a time.
    {
        try
        {
            T[] dataToWrite;
            _bufferLock.EnterWriteLock();
            try
            {
                ConcurrentQueue<T> bufferToPersist;
                lock (_bufferWriteSwapLock)
                {
                    // Swap active and secondary buffers
                    bufferToPersist = _activeBuffer;
                    _activeBuffer = _secondaryBuffer;
                    _secondaryBuffer = new ConcurrentQueue<T>();
                }

                dataToWrite = bufferToPersist.ToArray();

                // Release the buffer to avoid memory leak.
                bufferToPersist.Clear();

                if (dataToWrite.Length > 0)
                {
                    _flushingBaseCount = innerBucket.Count;
                    _flushingBuffer = dataToWrite;
                }
            }
            finally
            {
                _bufferLock.ExitWriteLock();
            }

            if (dataToWrite.Length > 0)
            {
                try
                {
                    // Update statistics
                    Interlocked.Add(ref ActualWriteItemsCount, dataToWrite.Length);
                    Interlocked.Increment(ref ActualWriteTimesCount);

                    // Persist outside _bufferLock so readers stay unblocked during disk I/O.
                    innerBucket.Add(dataToWrite);
                }
                finally
                {
                    _bufferLock.EnterWriteLock();
                    try
                    {
                        _flushingBuffer = Array.Empty<T>();
                        _flushingBaseCount = 0;
                    }
                    finally
                    {
                        _bufferLock.ExitWriteLock();
                    }
                }
            }
        }
        catch (Exception ex)
        {
            lock (_engineStatusSwitchLock)
            {
                _lastBackgroundException = ExceptionDispatchInfo.Capture(ex);
                _isWriting = false;
            }

            throw;
        }

        // Transition engine state under _engineStatusSwitchLock so concurrent Add() calls cannot miss a wakeup.
        lock (_engineStatusSwitchLock)
        {
            if (!_activeBuffer.IsEmpty)
            {
                _isWriting = false;
                _isCoolingDown = true;
                _coolDownEngine = Task.Run(async () =>
                {
                    var sleepTime = TimeExtensions.CalculateSleepTime(
                        maxSleepMilliSecondsWhenCold,
                        stopSleepingWhenWriteBufferItemsMoreThan,
                        _activeBuffer.Count);
                    try
                    {
                        await Task.Delay(sleepTime, _disposeCts.Token);
                    }
                    catch (OperationCanceledException)
                    {
                        // Dispose requested: skip remaining cooldown and flush buffered items immediately.
                    }

                    lock (_engineStatusSwitchLock)
                    {
                        _isCoolingDown = false;
                        _isWriting = true;
                        _engine = Task.Run(WriteBuffered);
                    }
                });
            }
            else
            {
                _isWriting = false;
                Interlocked.Increment(ref CoolDownEventsCount);
            }
        }
    }

    public async Task SyncAsync()
    {
        while (true)
        {
            Task engineTask;
            Task coolDownTask;
            lock (_engineStatusSwitchLock)
            {
                engineTask = _engine;
                coolDownTask = _coolDownEngine;
            }

            await engineTask;
            await coolDownTask;

            lock (_engineStatusSwitchLock)
            {
                if (_lastBackgroundException != null)
                {
                    _lastBackgroundException.Throw();
                }

                if (!_isWriting && !_isCoolingDown && _activeBuffer.IsEmpty)
                {
                    break;
                }
            }
        }
    }

    public T Read(int index)
    {
        if (index < 0)
        {
            throw new ArgumentOutOfRangeException(nameof(index), "Index is out of range.");
        }

        _bufferLock.EnterReadLock(); // Get the buffer in a thread-safe way.
        try
        {
            var flushing = _flushingBuffer;
            var innerCount = flushing.Length > 0 ? _flushingBaseCount : innerBucket.Count;
            if (index < innerCount)
            {
                return innerBucket.Read(index);
            }

            var flushingIndex = index - innerCount;
            if (flushingIndex < flushing.Length)
            {
                return flushing[flushingIndex];
            }

            var bufferSnapshot = _activeBuffer.ToArray();
            var bufferIndex = flushingIndex - flushing.Length;
            if (bufferIndex < bufferSnapshot.Length)
            {
                return bufferSnapshot[bufferIndex];
            }

            throw new ArgumentOutOfRangeException(nameof(index), "Index is out of range.");
        }
        finally
        {
            _bufferLock.ExitReadLock();
        }
    }

    public T[] ReadBulk(int indexFrom, int readItemsCount)
    {
        _bufferLock.EnterReadLock(); // Get the buffer in a thread-safe way.
        try
        {
            if (readItemsCount < 0)
            {
                throw new ArgumentOutOfRangeException(nameof(readItemsCount), "Read items count must be greater than zero.");
            }

            if (readItemsCount == 0)
            {
                return Array.Empty<T>();
            }

            // Total items available for reading
            var flushing = _flushingBuffer;
            var innerCount = flushing.Length > 0 ? _flushingBaseCount : innerBucket.Count;
            var flushingEnd = innerCount + flushing.Length;
            var activeBufferItems = _activeBuffer.ToArray(); // Create a snapshot to prevent inconsistency during read
            var totalItemsAvailable = flushingEnd + activeBufferItems.Length;

            if (indexFrom < 0 || indexFrom >= totalItemsAvailable)
            {
                throw new ArgumentOutOfRangeException(nameof(indexFrom), "Index is out of range.");
            }

            // Check if the read range is valid
            if (indexFrom + readItemsCount > totalItemsAvailable)
            {
                throw new ArgumentOutOfRangeException(nameof(readItemsCount), "Read range exceeds available items.");
            }

            var result = new T[readItemsCount];
            var resultIndex = 0;

            // Case 1: Reading from innerBucket
            if (indexFrom < innerCount)
            {
                var itemsFromInner = Math.Min(readItemsCount, innerCount - indexFrom);
                var innerItems = innerBucket.ReadBulk(indexFrom, itemsFromInner);
                Array.Copy(innerItems, 0, result, 0, innerItems.Length);
                resultIndex = innerItems.Length;
            }

            // Case 2: Reading from flushing buffer
            if (resultIndex < readItemsCount && indexFrom + resultIndex < flushingEnd)
            {
                var flushingStartIndex = Math.Max(0, indexFrom - innerCount);
                var itemsFromFlushing = Math.Min(readItemsCount - resultIndex, flushing.Length - flushingStartIndex);
                Array.Copy(flushing, flushingStartIndex, result, resultIndex, itemsFromFlushing);
                resultIndex += itemsFromFlushing;
            }

            // Case 3: Reading from active buffer
            if (resultIndex < readItemsCount)
            {
                var bufferStartIndex = Math.Max(0, indexFrom - flushingEnd);
                var itemsFromBuffer = readItemsCount - resultIndex;
                Array.Copy(activeBufferItems, bufferStartIndex, result, resultIndex, itemsFromBuffer);
            }

            return result;
        }
        finally
        {
            _bufferLock.ExitReadLock();
        }
    }

    public async Task DeleteAsync()
    {
        await SyncAsync(); // Sync to make sure all data is written to disk. Or delete will fail.
        await innerBucket.DeleteAsync();
        _activeBuffer.Clear();
        _secondaryBuffer.Clear();
        _flushingBuffer = Array.Empty<T>();
        _flushingBaseCount = 0;
    }

    public async ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0)
        {
            return;
        }

        await _disposeCts.CancelAsync();

        try
        {
            await SyncAsync();
        }
        finally
        {
            await innerBucket.DisposeAsync();
            _bufferLock.Dispose();
            _disposeCts.Dispose();
        }
    }

    public void Dispose()
    {
        DisposeAsync().AsTask().GetAwaiter().GetResult();
    }
}
