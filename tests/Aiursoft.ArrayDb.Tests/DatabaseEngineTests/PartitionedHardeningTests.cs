using Aiursoft.ArrayDb.ObjectBucket;
using Aiursoft.ArrayDb.ObjectBucket.Abstractions.Interfaces;
using Aiursoft.ArrayDb.ObjectBucket.Abstractions.Models;
using Aiursoft.ArrayDb.ObjectBucket.Dynamic;
using Aiursoft.ArrayDb.Partitions;
using Aiursoft.ArrayDb.Tests.Base.Models;
using Aiursoft.ArrayDb.WriteBuffer;
using Aiursoft.ArrayDb.WriteBuffer.Dynamic;

namespace Aiursoft.ArrayDb.Tests.DatabaseEngineTests;

[TestClass]
public class PartitionedHardeningTests
{
    private const long SmallFileSize = 64 * 1024;
    private const int SmallPageSize = 64 * 1024;
    private readonly string _testPath = Path.Combine(Path.GetTempPath(), $"arraydb-hardening-{Guid.NewGuid():N}");

    [TestInitialize]
    public void Init()
    {
        if (Directory.Exists(_testPath))
        {
            Directory.Delete(_testPath, true);
        }

        Directory.CreateDirectory(_testPath);
    }

    [TestCleanup]
    public void Clean()
    {
        if (Directory.Exists(_testPath))
        {
            Directory.Delete(_testPath, true);
        }
    }

    [TestMethod]
    public async Task TestLazyLoadingOpensZeroHandlesAtStartup()
    {
        await using (var db = new PartitionedObjectBucket<DataWithDefaultPartition, int>(
                         "lazy-db",
                         _testPath,
                         initialSizeIfNotExists: SmallFileSize,
                         cachePageSize: SmallPageSize,
                         maxCachedPagesCount: 4,
                         maxOpenPartitions: 16))
        {
            for (var p = 0; p < 10; p++)
            {
                db.Add(new DataWithDefaultPartition
                {
                    Id = p,
                    PartitionId = p,
                    Message = $"Hello partition {p}"
                });
            }
        }

        await using var reopened = new PartitionedObjectBucket<DataWithDefaultPartition, int>(
            "lazy-db",
            _testPath,
            initialSizeIfNotExists: SmallFileSize,
            cachePageSize: SmallPageSize,
            maxCachedPagesCount: 4,
            maxOpenPartitions: 16);

        Assert.AreEqual(10, reopened.PartitionsCount, "All existing partitions should be discovered by filename.");
        Assert.AreEqual(0, reopened.OpenPartitionsCount, "No partition file handles should be opened until accessed.");

        var item = reopened.Read(3, 0);
        Assert.AreEqual("Hello partition 3", item.Message);
        Assert.AreEqual(1, reopened.OpenPartitionsCount, "Only the accessed partition should be opened.");
    }

    [TestMethod]
    public async Task TestLruEvictionAndTransparentReopen()
    {
        const int totalPartitions = 12;
        const int maxOpen = 3;

        await using var db = new PartitionedObjectBucket<DataWithDefaultPartition, int>(
            "lru-db",
            _testPath,
            initialSizeIfNotExists: SmallFileSize,
            cachePageSize: SmallPageSize,
            maxCachedPagesCount: 4,
            maxSleepMilliSecondsWhenCold: 20,
            maxOpenPartitions: maxOpen);

        for (var p = 0; p < totalPartitions; p++)
        {
            for (var m = 0; m < 5; m++)
            {
                db.Add(new DataWithDefaultPartition
                {
                    Id = p * 100 + m,
                    PartitionId = p,
                    Message = $"P{p}-M{m}"
                });
            }

            Assert.IsLessThanOrEqualTo(maxOpen, db.OpenPartitionsCount,
                $"Open partitions ({db.OpenPartitionsCount}) must not exceed maxOpenPartitions ({maxOpen}).");
        }

        Assert.AreEqual(totalPartitions, db.PartitionsCount);

        // Read all partitions back (forces eviction and transparent reopening)
        for (var p = 0; p < totalPartitions; p++)
        {
            var items = db.ReadBulk(p, 0, 5);
            Assert.HasCount(5, items);
            for (var m = 0; m < 5; m++)
            {
                Assert.AreEqual($"P{p}-M{m}", items[m].Message);
            }

            Assert.IsLessThanOrEqualTo(maxOpen, db.OpenPartitionsCount);
        }

        // Delete a partition that was evicted and is currently closed on disk
        await db.DeletePartitionAsync(0);
        Assert.AreEqual(totalPartitions - 1, db.PartitionsCount);
        Assert.IsFalse(File.Exists(Path.Combine(_testPath, "lru-db_0_structure.dat")));
        Assert.IsFalse(File.Exists(Path.Combine(_testPath, "lru-db_0_string.dat")));
    }

    [TestMethod]
    public async Task TestDisposeAsyncFlushesPendingWritesAndIsIdempotent()
    {
        var db = new PartitionedObjectBucket<DataWithDefaultPartition, int>(
            "dispose-db",
            _testPath,
            initialSizeIfNotExists: SmallFileSize,
            cachePageSize: SmallPageSize,
            maxCachedPagesCount: 4,
            maxSleepMilliSecondsWhenCold: 2000,
            maxOpenPartitions: 8);

        for (var i = 0; i < 40; i++)
        {
            db.Add(new DataWithDefaultPartition
            {
                Id = i,
                PartitionId = i % 4,
                Message = $"Buffered-{i}"
            });
        }

        // Do not call SyncAsync() manually; DisposeAsync must flush everything cleanly.
        await db.DisposeAsync();
        await db.DisposeAsync(); // Idempotent

        Assert.ThrowsExactly<ObjectDisposedException>(() => db.Read(0, 0));

        await using var reopened = new PartitionedObjectBucket<DataWithDefaultPartition, int>(
            "dispose-db",
            _testPath,
            initialSizeIfNotExists: SmallFileSize,
            cachePageSize: SmallPageSize,
            maxCachedPagesCount: 4,
            maxOpenPartitions: 8);

        Assert.AreEqual(4, reopened.PartitionsCount);
        Assert.AreEqual(40, reopened.Count());
        var all = reopened.ReadAll();
        Assert.HasCount(40, all);
    }

    [TestMethod]
    public async Task TestConcurrentPartitionsAccessSyncAndDelete()
    {
        var db = new PartitionedObjectBucket<DataWithDefaultPartition, int>(
            "concurrent-db",
            _testPath,
            initialSizeIfNotExists: SmallFileSize,
            cachePageSize: SmallPageSize,
            maxCachedPagesCount: 4,
            maxSleepMilliSecondsWhenCold: 10,
            maxOpenPartitions: 4);
        try
        {
            // Seed some partitions that will be deleted concurrently
            for (var p = 100; p < 105; p++)
            {
                db.Add(new DataWithDefaultPartition { Id = p, PartitionId = p, Message = $"Temp-{p}" });
            }

            await db.SyncAsync();

            var writerTasks = Enumerable.Range(0, 8).Select(worker => Task.Run(() =>
            {
                for (var i = 0; i < 20; i++)
                {
                    var partitionId = (worker * 3 + i) % 12;
                    db.Add(new DataWithDefaultPartition
                    {
                        Id = worker * 1000 + i,
                        PartitionId = partitionId,
                        Message = $"W{worker}-I{i}"
                    });
                }
            }));

            var readerTasks = Enumerable.Range(0, 4).Select(readerIndex => Task.Run(async () =>
            {
                _ = readerIndex;
                for (var i = 0; i < 15; i++)
                {
                    _ = db.Count();
                    _ = db.OutputStatistics();
                    await db.SyncAsync();
                }
            }));

            var deleteTask = Task.Run(async () =>
            {
                for (var p = 100; p < 105; p++)
                {
                    await db.DeletePartitionAsync(p);
                }
            });

            await Task.WhenAll(writerTasks.Concat(readerTasks).Append(deleteTask));
            await db.SyncAsync();

            Assert.AreEqual(160, db.Count(), "All 160 written items across 12 partitions must be preserved.");
            Assert.IsLessThanOrEqualTo(4, db.OpenPartitionsCount);
        }
        finally
        {
            await db.DisposeAsync();
        }
    }

    [TestMethod]
    public async Task TestBufferedBucketNoLostWakeupUnderBurstWrites()
    {
        var structurePath = Path.Combine(_testPath, "burst_structure.dat");
        var stringPath = Path.Combine(_testPath, "burst_string.dat");

        var bucket = new BufferedObjectBuckets<SampleData>(
            new ObjectBucket<SampleData>(structurePath, stringPath, SmallFileSize, SmallPageSize, 4),
            maxSleepMilliSecondsWhenCold: 5);
        try
        {
            const int workers = 6;
            const int itemsPerWorker = 40;

            var tasks = Enumerable.Range(0, workers).Select(w => Task.Run(async () =>
            {
                for (var i = 0; i < itemsPerWorker; i++)
                {
                    bucket.Add(new SampleData
                    {
                        MyNumber1 = w * 1000 + i,
                        MyString1 = $"Burst-{w}-{i}"
                    });
                    if (i % 5 == 0)
                    {
                        await Task.Delay(1);
                    }
                }
            }));

            await Task.WhenAll(tasks);
            await bucket.SyncAsync();

            Assert.AreEqual(workers * itemsPerWorker, bucket.Count);
            Assert.AreEqual(0, bucket.BufferedItemsCount);
            Assert.IsNull(bucket.LastWriteException);
        }
        finally
        {
            await bucket.DisposeAsync();
        }
    }

    [TestMethod]
    public async Task TestBufferedDynamicBucketDisposeFlushesData()
    {
        var structurePath = Path.Combine(_testPath, "dyn_structure.dat");
        var stringPath = Path.Combine(_testPath, "dyn_string.dat");
        var def = new BucketItemTypeDefinition
        {
            Properties = new Dictionary<string, BucketItemPropertyType>
            {
                ["Id"] = BucketItemPropertyType.Int32,
                ["Text"] = BucketItemPropertyType.String
            }
        };

        await using (var dynamicBucket = new BufferedDynamicObjectBucket(
                         new DynamicObjectBucket(def, structurePath, stringPath, SmallFileSize, SmallPageSize, 4),
                         maxSleepMilliSecondsWhenCold: 1000))
        {
            for (var i = 0; i < 15; i++)
            {
                var item = new BucketItem();
                item.Properties["Id"] = new BucketItemPropertyValue { Value = i, Type = BucketItemPropertyType.Int32 };
                item.Properties["Text"] = new BucketItemPropertyValue { Value = $"Dyn-{i}", Type = BucketItemPropertyType.String };
                dynamicBucket.Add(item);
            }
        }

        await using var verify = new DynamicObjectBucket(def, structurePath, stringPath, SmallFileSize, SmallPageSize, 4);
        Assert.AreEqual(15, verify.Count);
        Assert.AreEqual("Dyn-14", verify.Read(14).Properties["Text"].Value);
    }

    [TestMethod]
    public async Task TestLruEvictionDoesNotBlockCallerOnLongCooldown()
    {
        var sw = System.Diagnostics.Stopwatch.StartNew();
        await using (var db = new PartitionedObjectBucket<DataWithDefaultPartition, int>(
                         "async-evict-db",
                         _testPath,
                         initialSizeIfNotExists: SmallFileSize,
                         cachePageSize: SmallPageSize,
                         maxCachedPagesCount: 4,
                         maxSleepMilliSecondsWhenCold: 2000,
                         maxOpenPartitions: 2))
        {
            for (var p = 0; p < 3; p++)
            {
                for (var m = 0; m < 10; m++)
                {
                    db.Add(new DataWithDefaultPartition
                    {
                        Id = p * 100 + m,
                        PartitionId = p,
                        Message = $"Async-{p}-{m}"
                    });
                }
            }

            sw.Stop();
            Assert.IsLessThan(1000, sw.ElapsedMilliseconds,
                $"LRU eviction must return immediately without blocking on cooldown (took {sw.ElapsedMilliseconds}ms).");
            Assert.IsLessThanOrEqualTo(2, db.OpenPartitionsCount);
        }

        await using var reopened = new PartitionedObjectBucket<DataWithDefaultPartition, int>(
            "async-evict-db",
            _testPath,
            initialSizeIfNotExists: SmallFileSize,
            cachePageSize: SmallPageSize,
            maxCachedPagesCount: 4,
            maxOpenPartitions: 4);
        Assert.AreEqual(30, reopened.Count());
        Assert.AreEqual("Async-0-9", reopened.Read(0, 9).Message);
        Assert.AreEqual("Async-2-9", reopened.Read(2, 9).Message);
    }

    [TestMethod]
    public async Task TestDynamicBucketRecoversFromMidWritePowerLoss()
    {
        var structurePath = Path.Combine(_testPath, "crash_structure.dat");
        var stringPath = Path.Combine(_testPath, "crash_string.dat");
        var def = new BucketItemTypeDefinition
        {
            Properties = new Dictionary<string, BucketItemPropertyType>
            {
                ["Id"] = BucketItemPropertyType.Int32,
                ["Text"] = BucketItemPropertyType.String
            }
        };

        await using (var bucket = new DynamicObjectBucket(def, structurePath, stringPath, SmallFileSize, SmallPageSize, 4))
        {
            for (var i = 0; i < 5; i++)
            {
                var item = new BucketItem();
                item.Properties["Id"] = new BucketItemPropertyValue { Value = i, Type = BucketItemPropertyType.Int32 };
                item.Properties["Text"] = new BucketItemPropertyValue { Value = $"Safe-{i}", Type = BucketItemPropertyType.String };
                bucket.Add(item);
            }
        }

        // Simulate power loss between writing SpaceProvisionedItemsCount (8) and ArchivedItemsCount (5)
        await using (var fs = new FileStream(structurePath, FileMode.Open, FileAccess.ReadWrite))
        {
            fs.Position = 0;
            fs.Write(BitConverter.GetBytes(8));
        }

        await using (var recovered = new DynamicObjectBucket(def, structurePath, stringPath, SmallFileSize, SmallPageSize, 4))
        {
            Assert.IsTrue(recovered.RecoveredFromCrash);
            Assert.AreEqual(5, recovered.Count);
            Assert.AreEqual(5, recovered.SpaceProvisionedItemsCount);
            Assert.AreEqual("Safe-4", recovered.Read(4).Properties["Text"].Value);

            var extra = new BucketItem();
            extra.Properties["Id"] = new BucketItemPropertyValue { Value = 5, Type = BucketItemPropertyType.Int32 };
            extra.Properties["Text"] = new BucketItemPropertyValue { Value = "Safe-5", Type = BucketItemPropertyType.String };
            recovered.Add(extra);
        }

        await using var clean = new DynamicObjectBucket(def, structurePath, stringPath, SmallFileSize, SmallPageSize, 4);
        Assert.IsFalse(clean.RecoveredFromCrash);
        Assert.AreEqual(6, clean.Count);
        Assert.AreEqual("Safe-5", clean.Read(5).Properties["Text"].Value);
    }

    private sealed class PausingPartitionedBucket(
        string databaseName,
        string databaseDirectory,
        int pausedPartitionId,
        ManualResetEventSlim openStarted,
        ManualResetEventSlim allowFinish,
        int maxOpenPartitions = 16)
        : PartitionedObjectBucket<DataWithDefaultPartition, int>(
            databaseName,
            databaseDirectory,
            initialSizeIfNotExists: SmallFileSize,
            cachePageSize: SmallPageSize,
            maxCachedPagesCount: 4,
            maxSleepMilliSecondsWhenCold: 10,
            maxOpenPartitions: maxOpenPartitions)
    {
        public int CreateCallsForPaused;

        protected override IObjectBucket<DataWithDefaultPartition> CreatePartitionBucket(
            int partitionId,
            string structureFilePath,
            string stringFilePath)
        {
            if (partitionId == pausedPartitionId)
            {
                Interlocked.Increment(ref CreateCallsForPaused);
                openStarted.Set();
                Assert.IsTrue(allowFinish.Wait(TimeSpan.FromSeconds(10)), "Timed out waiting for cold open release.");
            }

            return base.CreatePartitionBucket(partitionId, structureFilePath, stringFilePath);
        }
    }

    [TestMethod]
    public async Task TestColdPartitionOpenDoesNotBlockHotPartitionAccess()
    {
        using var openStarted = new ManualResetEventSlim(false);
        using var allowFinish = new ManualResetEventSlim(false);

        var db = new PausingPartitionedBucket(
            "lockfree-open-db",
            _testPath,
            pausedPartitionId: 99,
            openStarted,
            allowFinish);
        try
        {
            // Warm hot partition 1 first
            db.AddToPartition(1, new DataWithDefaultPartition { Id = 1, PartitionId = 1, Message = "hot-0" });

            // Start opening cold partition 99 (will stall outside _partitionsLock)
            var coldOpen1 = Task.Run(() => db.AddToPartition(99, new DataWithDefaultPartition { Id = 99, PartitionId = 99, Message = "cold-0" }));
            Assert.IsTrue(openStarted.Wait(TimeSpan.FromSeconds(5)));

            // Start a second concurrent caller targeting the same cold partition 99 (must singleflight)
            var coldOpen2 = Task.Run(() => db.Count(99));

            // While partition 99 is stalled inside CreatePartitionBucket, hot partition 1 must remain completely unblocked
            for (var i = 1; i <= 200; i++)
            {
                db.AddToPartition(1, new DataWithDefaultPartition { Id = i + 1, PartitionId = 1, Message = $"hot-{i}" });
                var read = db.Read(1, i);
                Assert.AreEqual($"hot-{i}", read.Message);
            }

            // Release cold partition open and confirm singleflight ran CreatePartitionBucket exactly once
            allowFinish.Set();
            await Task.WhenAll(coldOpen1, coldOpen2);

            Assert.AreEqual(1, Volatile.Read(ref db.CreateCallsForPaused));
            Assert.AreEqual(201, db.Count(1));
            Assert.AreEqual(1, db.Count(99));
            Assert.AreEqual("cold-0", db.Read(99, 0).Message);
        }
        finally
        {
            await db.DisposeAsync();
        }
    }

    [TestMethod]
    public async Task TestSinglePartitionAddFastPathAndMultiPartitionBatch()
    {
        await using var db = new PartitionedObjectBucket<DataWithDefaultPartition, int>(
            "fastpath-add-db",
            _testPath,
            initialSizeIfNotExists: SmallFileSize,
            cachePageSize: SmallPageSize,
            maxCachedPagesCount: 4,
            maxOpenPartitions: 16);

        // Empty batch no-op
        db.Add();
        db.AddToPartition(1);
        Assert.AreEqual(0, db.PartitionsCount);

        // Single-item fast path
        db.Add(new DataWithDefaultPartition { Id = 1, PartitionId = 10, Message = "one" });

        // Multi-item same-partition fast path
        db.Add(
            new DataWithDefaultPartition { Id = 2, PartitionId = 10, Message = "two" },
            new DataWithDefaultPartition { Id = 3, PartitionId = 10, Message = "three" });

        // Explicit AddToPartition
        db.AddToPartition(
            10,
            new DataWithDefaultPartition { Id = 4, PartitionId = 10, Message = "four" },
            new DataWithDefaultPartition { Id = 5, PartitionId = 10, Message = "five" });

        // Multi-partition batch fallback
        db.Add(
            new DataWithDefaultPartition { Id = 6, PartitionId = 10, Message = "six" },
            new DataWithDefaultPartition { Id = 7, PartitionId = 20, Message = "twenty-a" },
            new DataWithDefaultPartition { Id = 8, PartitionId = 20, Message = "twenty-b" });

        await db.SyncAsync();
        Assert.AreEqual(6, db.Count(10));
        Assert.AreEqual(2, db.Count(20));
        Assert.AreEqual("six", db.Read(10, 5).Message);
        Assert.AreEqual("twenty-b", db.Read(20, 1).Message);
    }

    [TestMethod]
    public async Task TestAtomicReadRangeAndReadTail()
    {
        await using var db = new PartitionedObjectBucket<DataWithDefaultPartition, int>(
            "atomic-range-db",
            _testPath,
            initialSizeIfNotExists: SmallFileSize,
            cachePageSize: SmallPageSize,
            maxCachedPagesCount: 4,
            maxOpenPartitions: 16);

        // Empty partition
        var emptyTail = db.ReadTail(5, 10);
        Assert.AreEqual(0, emptyTail.StartOffset);
        Assert.AreEqual(0, emptyTail.TotalCount);
        Assert.IsEmpty(emptyTail.Items);

        var items = Enumerable.Range(0, 20)
            .Select(i => new DataWithDefaultPartition { Id = i, PartitionId = 5, Message = $"M-{i}" })
            .ToArray();
        db.AddToPartition(5, items);

        // Middle slice
        var mid = db.ReadRange(5, 4, 6);
        Assert.AreEqual(4, mid.StartOffset);
        Assert.AreEqual(20, mid.TotalCount);
        Assert.HasCount(6, mid.Items);
        Assert.AreEqual("M-4", mid.Items[0].Message);
        Assert.AreEqual("M-9", mid.Items[5].Message);
        Assert.IsTrue(mid.Items.All(x => x.PartitionId == 5));

        // Clamping: negative start/take, start beyond end
        var neg = db.ReadRange(5, -5, 3);
        Assert.AreEqual(0, neg.StartOffset);
        Assert.AreEqual(20, neg.TotalCount);
        Assert.HasCount(3, neg.Items);

        var zeroTake = db.ReadRange(5, 5, 0);
        Assert.AreEqual(5, zeroTake.StartOffset);
        Assert.AreEqual(20, zeroTake.TotalCount);
        Assert.IsEmpty(zeroTake.Items);

        var pastEnd = db.ReadRange(5, 100, 10);
        Assert.AreEqual(20, pastEnd.StartOffset);
        Assert.AreEqual(20, pastEnd.TotalCount);
        Assert.IsEmpty(pastEnd.Items);

        // ReadTail: last 5, larger than count, zero
        var tail5 = db.ReadTail(5, 5);
        Assert.AreEqual(15, tail5.StartOffset);
        Assert.AreEqual(20, tail5.TotalCount);
        Assert.HasCount(5, tail5.Items);
        Assert.AreEqual("M-15", tail5.Items[0].Message);
        Assert.AreEqual("M-19", tail5.Items[4].Message);

        var tailAll = db.ReadTail(5, 100);
        Assert.AreEqual(0, tailAll.StartOffset);
        Assert.AreEqual(20, tailAll.TotalCount);
        Assert.HasCount(20, tailAll.Items);

        var tailZero = db.ReadTail(5, 0);
        Assert.AreEqual(20, tailZero.StartOffset);
        Assert.AreEqual(20, tailZero.TotalCount);
        Assert.IsEmpty(tailZero.Items);
    }

    [TestMethod]
    public async Task TestDeleteAndDisposeCoordinateWithInFlightOpen()
    {
        // Case 1: DeletePartitionAsync waits for in-flight open, then deletes cleanly
        using (var openStarted = new ManualResetEventSlim(false))
        using (var allowFinish = new ManualResetEventSlim(false))
        {
            var db = new PausingPartitionedBucket("del-race-db", _testPath, pausedPartitionId: 99, openStarted, allowFinish);
            try
            {
                var openTask = Task.Run(() => db.AddToPartition(99, new DataWithDefaultPartition { Id = 1, PartitionId = 99, Message = "temp" }));
                Assert.IsTrue(openStarted.Wait(TimeSpan.FromSeconds(5)));

                var deleteTask = db.DeletePartitionAsync(99);
                Assert.IsFalse(deleteTask.IsCompleted);

                allowFinish.Set();
                await openTask;
                await deleteTask;

                Assert.AreEqual(0, db.PartitionsCount);
                Assert.AreEqual(0, db.OpenPartitionsCount);
                Assert.IsFalse(File.Exists(Path.Combine(_testPath, "del-race-db_99_structure.dat")));
            }
            finally
            {
                await db.DisposeAsync();
            }
        }

        // Case 2: DisposeAsync waits for in-flight open and throws ObjectDisposedException cleanly in opener
        using (var openStarted = new ManualResetEventSlim(false))
        using (var allowFinish = new ManualResetEventSlim(false))
        {
            var db = new PausingPartitionedBucket("disp-race-db", _testPath, pausedPartitionId: 100, openStarted, allowFinish);
            var openTask = Task.Run(() => db.AddToPartition(100, new DataWithDefaultPartition { Id = 1, PartitionId = 100, Message = "mid-dispose" }));
            Assert.IsTrue(openStarted.Wait(TimeSpan.FromSeconds(5)));

            var disposeTask = db.DisposeAsync().AsTask();
            Assert.IsFalse(disposeTask.IsCompleted);

            allowFinish.Set();
            await Assert.ThrowsExactlyAsync<ObjectDisposedException>(() => openTask);
            await disposeTask;
            Assert.AreEqual(0, db.OpenPartitionsCount);
        }
    }
}
