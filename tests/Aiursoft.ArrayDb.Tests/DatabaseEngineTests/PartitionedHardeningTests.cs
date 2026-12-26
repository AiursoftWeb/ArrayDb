using Aiursoft.ArrayDb.ObjectBucket;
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
}
