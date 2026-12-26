using System.Collections.Concurrent;
using System.Runtime.ExceptionServices;
using Aiursoft.ArrayDb.Consts;
using Aiursoft.ArrayDb.ObjectBucket.Abstractions.Interfaces;
using Aiursoft.ArrayDb.ObjectBucket.Abstractions.Models;
using Aiursoft.ArrayDb.ObjectBucket.Dynamic;
using Aiursoft.ArrayDb.WriteBuffer.Core;

namespace Aiursoft.ArrayDb.WriteBuffer.Dynamic;

public class BufferedDynamicObjectBucket(
    DynamicObjectBucket innerBucket,
    int maxSleepMilliSecondsWhenCold = Consts.Consts.MaxSleepMilliSecondsWhenCold,
    int stopSleepingWhenWriteBufferItemsMoreThan = Consts.Consts.WriteBufferStopSleepingWhenWriteBufferItemsMoreThan)
    : IDynamicObjectBucket
{
    private Task _engine = Task.CompletedTask;
    private Task _coolDownEngine = Task.CompletedTask;
    private bool _isWriting;
    private bool _isCoolingDown;
    private ExceptionDispatchInfo? _lastBackgroundException;
    private readonly CancellationTokenSource _disposeCts = new();
    private int _disposed;
    private readonly ReaderWriterLockSlim _bufferLock = new();
    private readonly object _bufferWriteSwapLock = new();
    private readonly object _engineStatusSwitchLock = new();
    private ConcurrentQueue<BucketItem> _activeBuffer = new();
    private ConcurrentQueue<BucketItem> _secondaryBuffer = new();

    public int WriteTimesCount;
    public int WriteItemsCount;
    public int ActualWriteTimesCount;
    public int ActualWriteItemsCount;
    public int CoolDownEventsCount;

    public int Count
    {
        get
        {
            _bufferLock.EnterReadLock();
            try
            {
                return innerBucket.Count + _activeBuffer.Count;
            }
            finally
            {
                _bufferLock.ExitReadLock();
            }
        }
    }

    public void Add(params BucketItem[] objs)
    {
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

    private void WriteBuffered()
    {
        try
        {
            _bufferLock.EnterWriteLock();
            try
            {
                ConcurrentQueue<BucketItem> bufferToPersist;
                lock (_bufferWriteSwapLock)
                {
                    bufferToPersist = _activeBuffer;
                    _activeBuffer = _secondaryBuffer;
                    _secondaryBuffer = new ConcurrentQueue<BucketItem>();
                }

                var dataToWrite = bufferToPersist.ToArray();

                bufferToPersist.Clear();

                if (dataToWrite.Length > 0)
                {
                    Interlocked.Add(ref ActualWriteItemsCount, dataToWrite.Length);
                    Interlocked.Increment(ref ActualWriteTimesCount);

                    innerBucket.Add(dataToWrite);
                }
            }
            finally
            {
                _bufferLock.ExitWriteLock();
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

    public BucketItem Read(int index)
    {
        _bufferLock.EnterReadLock();
        try
        {
            var innerCount = innerBucket.Count;
            if (index < innerCount)
            {
                return innerBucket.Read(index);
            }

            var bufferSnapshot = _activeBuffer.ToArray();
            var bufferIndex = index - innerCount;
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

    public BucketItem[] ReadBulk(int indexFrom, int take)
    {
        _bufferLock.EnterReadLock();
        try
        {
            if (take <= 0)
            {
                throw new ArgumentOutOfRangeException(nameof(take), "读取数量必须大于0。");
            }

            var totalItemsAvailable = innerBucket.Count + _activeBuffer.Count;

            if (indexFrom < 0 || indexFrom >= totalItemsAvailable)
            {
                throw new ArgumentOutOfRangeException(nameof(indexFrom), "索引超出范围。");
            }

            if (indexFrom + take > totalItemsAvailable)
            {
                throw new ArgumentOutOfRangeException(nameof(take), "读取范围超出可用项。");
            }

            if (indexFrom < innerBucket.Count)
            {
                var itemsToTakeFromInnerBucket = Math.Min(take, innerBucket.Count - indexFrom);
                var fromInnerBucket = innerBucket.ReadBulk(indexFrom, itemsToTakeFromInnerBucket);
                var remainingItemsToTake = take - itemsToTakeFromInnerBucket;

                if (remainingItemsToTake <= 0)
                    return fromInnerBucket;

                var fromActiveBuffer = _activeBuffer.Take(remainingItemsToTake).ToArray();
                return fromInnerBucket.Concat(fromActiveBuffer).ToArray();
            }

            var bufferIndex = indexFrom - innerBucket.Count;
            return _activeBuffer.Skip(bufferIndex).Take(take).ToArray();
        }
        finally
        {
            _bufferLock.ExitReadLock();
        }
    }

    public async Task DeleteAsync()
    {
        await SyncAsync();
        await innerBucket.DeleteAsync();
        _activeBuffer.Clear();
        _secondaryBuffer.Clear();
    }

    public string OutputStatistics()
    {
        return $@"
Buffered dynamic object bucket statistics:

* Current instance status: {(IsHot ? "Hot" : "Cold")}
* Is cooling down: {!_coolDownEngine.IsCompleted}
* Is writing: {!_engine.IsCompleted}
* Buffered items count: {BufferedItemsCount}
* Write times count: {WriteTimesCount}
* Write items count: {WriteItemsCount}
* Actual write events count: {ActualWriteTimesCount}
* Actual write items count: {ActualWriteItemsCount}
* Cool down events count: {CoolDownEventsCount}

Underlying dynamic object bucket statistics:
{innerBucket.OutputStatistics().AppendTabsEachLineHead()}
";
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

    public int BufferedItemsCount
    {
        get
        {
            lock (_bufferWriteSwapLock)
            {
                return _activeBuffer.Count;
            }
        }
    }
}