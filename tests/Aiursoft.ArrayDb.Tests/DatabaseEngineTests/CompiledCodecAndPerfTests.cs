using System.Collections.Concurrent;
using Aiursoft.ArrayDb.ObjectBucket;
using Aiursoft.ArrayDb.ObjectBucket.Abstractions.Attributes;
using Aiursoft.ArrayDb.ObjectBucket.Abstractions.Interfaces;
using Aiursoft.ArrayDb.ObjectBucket.Abstractions.Models;
using Aiursoft.ArrayDb.ObjectBucket.Dynamic;
using Aiursoft.ArrayDb.Tests.Base;
using Aiursoft.ArrayDb.Tests.Base.Models;
using Aiursoft.ArrayDb.WriteBuffer;

namespace Aiursoft.ArrayDb.Tests.DatabaseEngineTests;

public enum SampleIntEnum
{
    Alpha = 0,
    Beta = 7,
    Gamma = 42
}

public enum SampleLongEnum : long
{
    Small = 1L,
    Huge = 1_000_000_000_007L
}

public class AllTypesEntity
{
    public bool BoolProp { get; set; }
    public DateTime DateProp { get; set; }
    public double DoubleProp { get; set; }

    [FixedLengthString(BytesLength = 32)]
    public byte[]? FixedBytesProp { get; set; } = new byte[32];

    public float FloatProp { get; set; }
    public Guid GuidProp { get; set; }
    public int IntProp { get; set; }
    public long LongProp { get; set; }
    public string? StringProp { get; set; } = string.Empty;
    public TimeSpan TimeSpanProp { get; set; }
}

public class EnumEntity
{
    public SampleIntEnum IntEnum { get; set; }
    public SampleLongEnum LongEnum { get; set; }
    public string Label { get; set; } = string.Empty;
}

public class EmptyEntity;

internal sealed class BlockingFakeObjectBucket : IObjectBucket<SampleData>
{
    private readonly List<SampleData> _items;
    private readonly object _itemsLock = new();
    private readonly ManualResetEventSlim _enteredAdd;
    private readonly ManualResetEventSlim _allowAddToFinish;

    public BlockingFakeObjectBucket(
        IEnumerable<SampleData> seed,
        ManualResetEventSlim enteredAdd,
        ManualResetEventSlim allowAddToFinish)
    {
        _items = seed.ToList();
        _enteredAdd = enteredAdd;
        _allowAddToFinish = allowAddToFinish;
    }

    public int Count
    {
        get
        {
            lock (_itemsLock)
            {
                return _items.Count;
            }
        }
    }

    public void Add(params SampleData[] objs)
    {
        _enteredAdd.Set();
        _allowAddToFinish.Wait();
        lock (_itemsLock)
        {
            _items.AddRange(objs);
        }
    }

    public SampleData Read(int index)
    {
        lock (_itemsLock)
        {
            return _items[index];
        }
    }

    public SampleData[] ReadBulk(int indexFrom, int take)
    {
        lock (_itemsLock)
        {
            return _items.Skip(indexFrom).Take(take).ToArray();
        }
    }

    public Task DeleteAsync() => Task.CompletedTask;
    public string OutputStatistics() => "BlockingFakeObjectBucket";
    public Task SyncAsync() => Task.CompletedTask;
    public void Dispose() { }
    public ValueTask DisposeAsync() => ValueTask.CompletedTask;
}

[TestClass]
[DoNotParallelize]
public class CompiledCodecAndPerfTests : ArrayDbTestBase
{
    private static BucketItemTypeDefinition BuildAllTypesDefinition()
    {
        var properties = new Dictionary<string, BucketItemPropertyType>();
        var fixedLengths = new Dictionary<string, int>();

        foreach (var prop in typeof(AllTypesEntity).GetPropertiesShouldPersistOnDisk())
        {
            if (prop.PropertyType == typeof(bool)) properties[prop.Name] = BucketItemPropertyType.Boolean;
            else if (prop.PropertyType == typeof(DateTime)) properties[prop.Name] = BucketItemPropertyType.DateTime;
            else if (prop.PropertyType == typeof(double)) properties[prop.Name] = BucketItemPropertyType.Double;
            else if (prop.PropertyType == typeof(byte[]))
            {
                properties[prop.Name] = BucketItemPropertyType.FixedSizeByteArray;
                fixedLengths[prop.Name] = 32;
            }
            else if (prop.PropertyType == typeof(float)) properties[prop.Name] = BucketItemPropertyType.Single;
            else if (prop.PropertyType == typeof(Guid)) properties[prop.Name] = BucketItemPropertyType.Guid;
            else if (prop.PropertyType == typeof(int)) properties[prop.Name] = BucketItemPropertyType.Int32;
            else if (prop.PropertyType == typeof(long)) properties[prop.Name] = BucketItemPropertyType.Int64;
            else if (prop.PropertyType == typeof(string)) properties[prop.Name] = BucketItemPropertyType.String;
            else if (prop.PropertyType == typeof(TimeSpan)) properties[prop.Name] = BucketItemPropertyType.TimeSpan;
            else throw new InvalidOperationException($"Unexpected property: {prop.Name}");
        }

        return new BucketItemTypeDefinition
        {
            Properties = properties,
            FixedByteArrayLengths = fixedLengths
        };
    }

    private static AllTypesEntity CreateSampleEntity(int i)
    {
        string? str = (i % 4) switch
        {
            0 => null,
            1 => string.Empty,
            2 => $"你好世界 🚀 item-{i}",
            _ => $"ASCII-{i}"
        };

        byte[]? fixedBytes = (i % 4) switch
        {
            0 => null,
            1 => [],
            2 => [(byte)(i & 0xFF), 0x42, 0x7F],
            _ => Enumerable.Range(0, 32).Select(b => (byte)((i + b) & 0xFF)).ToArray()
        };

        return new AllTypesEntity
        {
            BoolProp = i % 2 == 0,
            DateProp = new DateTime(2026, 12, 28, 10, 0, 0, DateTimeKind.Utc).AddSeconds(i),
            DoubleProp = i * 3.1415926535,
            FixedBytesProp = fixedBytes,
            FloatProp = i * 1.25f,
            GuidProp = Guid.Parse($"{i:D8}-1234-5678-9abc-def012345678"),
            IntProp = i * 17 - 100,
            LongProp = 10_000_000_000L + i * 9999L,
            StringProp = str,
            TimeSpanProp = TimeSpan.FromMilliseconds(i * 1234L)
        };
    }

    private static BucketItem ToDynamicItem(AllTypesEntity e) => new()
    {
        Properties = new Dictionary<string, BucketItemPropertyValue>
        {
            ["BoolProp"] = new() { Type = BucketItemPropertyType.Boolean, Value = e.BoolProp },
            ["DateProp"] = new() { Type = BucketItemPropertyType.DateTime, Value = e.DateProp },
            ["DoubleProp"] = new() { Type = BucketItemPropertyType.Double, Value = e.DoubleProp },
            ["FixedBytesProp"] = new() { Type = BucketItemPropertyType.FixedSizeByteArray, Value = e.FixedBytesProp },
            ["FloatProp"] = new() { Type = BucketItemPropertyType.Single, Value = e.FloatProp },
            ["GuidProp"] = new() { Type = BucketItemPropertyType.Guid, Value = e.GuidProp },
            ["IntProp"] = new() { Type = BucketItemPropertyType.Int32, Value = e.IntProp },
            ["LongProp"] = new() { Type = BucketItemPropertyType.Int64, Value = e.LongProp },
            ["StringProp"] = new() { Type = BucketItemPropertyType.String, Value = e.StringProp },
            ["TimeSpanProp"] = new() { Type = BucketItemPropertyType.TimeSpan, Value = e.TimeSpanProp }
        }
    };

    private static void AssertEntityMatches(AllTypesEntity expected, AllTypesEntity actual, int index)
    {
        Assert.AreEqual(expected.BoolProp, actual.BoolProp, $"BoolProp mismatch at {index}");
        Assert.AreEqual(expected.DateProp.Ticks, actual.DateProp.Ticks, $"DateProp mismatch at {index}");
        Assert.AreEqual(expected.DoubleProp, actual.DoubleProp, $"DoubleProp mismatch at {index}");
        Assert.AreEqual(expected.FloatProp, actual.FloatProp, $"FloatProp mismatch at {index}");
        Assert.AreEqual(expected.GuidProp, actual.GuidProp, $"GuidProp mismatch at {index}");
        Assert.AreEqual(expected.IntProp, actual.IntProp, $"IntProp mismatch at {index}");
        Assert.AreEqual(expected.LongProp, actual.LongProp, $"LongProp mismatch at {index}");
        Assert.AreEqual(expected.StringProp ?? string.Empty, actual.StringProp, $"StringProp mismatch at {index}");
        Assert.AreEqual(expected.TimeSpanProp, actual.TimeSpanProp, $"TimeSpanProp mismatch at {index}");

        var expectedBytes = new byte[32];
        if (expected.FixedBytesProp != null)
        {
            Array.Copy(expected.FixedBytesProp, expectedBytes, expected.FixedBytesProp.Length);
        }

        CollectionAssert.AreEqual(expectedBytes, actual.FixedBytesProp, $"FixedBytesProp mismatch at {index}");
    }

    private static void AssertDynamicItemMatches(AllTypesEntity expected, BucketItem actual, int index)
    {
        Assert.AreEqual(expected.BoolProp, actual.Properties["BoolProp"].Value, $"BoolProp mismatch at {index}");
        Assert.AreEqual(expected.DateProp.Ticks, ((DateTime)actual.Properties["DateProp"].Value!).Ticks, $"DateProp mismatch at {index}");
        Assert.AreEqual(expected.DoubleProp, actual.Properties["DoubleProp"].Value, $"DoubleProp mismatch at {index}");
        Assert.AreEqual(expected.FloatProp, actual.Properties["FloatProp"].Value, $"FloatProp mismatch at {index}");
        Assert.AreEqual(expected.GuidProp, actual.Properties["GuidProp"].Value, $"GuidProp mismatch at {index}");
        Assert.AreEqual(expected.IntProp, actual.Properties["IntProp"].Value, $"IntProp mismatch at {index}");
        Assert.AreEqual(expected.LongProp, actual.Properties["LongProp"].Value, $"LongProp mismatch at {index}");
        Assert.AreEqual(expected.StringProp ?? string.Empty, actual.Properties["StringProp"].Value, $"StringProp mismatch at {index}");
        Assert.AreEqual(expected.TimeSpanProp, actual.Properties["TimeSpanProp"].Value, $"TimeSpanProp mismatch at {index}");

        var expectedBytes = new byte[32];
        if (expected.FixedBytesProp != null)
        {
            Array.Copy(expected.FixedBytesProp, expectedBytes, expected.FixedBytesProp.Length);
        }

        CollectionAssert.AreEqual(expectedBytes, (byte[])actual.Properties["FixedBytesProp"].Value!, $"FixedBytesProp mismatch at {index}");
    }

    [TestMethod]
    public void CompiledCodecAndDynamicBucket_AreBinaryInteroperable_BothDirections()
    {
        var definition = BuildAllTypesDefinition();

        // 1. Write via ObjectBucket (both sequential < 8 and parallel >= 8 batches), read via DynamicObjectBucket
        var smallBatch = Enumerable.Range(0, 4).Select(CreateSampleEntity).ToArray();
        var largeBatch = Enumerable.Range(4, 16).Select(CreateSampleEntity).ToArray();
        var allWritten = smallBatch.Concat(largeBatch).ToArray();

        using (var typedBucket = new ObjectBucket<AllTypesEntity>(TestFilePath, TestFilePathStrings))
        {
            typedBucket.Add(); // Empty Add no-op
            Assert.AreEqual(0, typedBucket.Count);
            Assert.AreEqual(0, typedBucket.ReadBulk(0, 0).Length);

            typedBucket.Add(smallBatch);
            typedBucket.Add(largeBatch);
            Assert.AreEqual(allWritten.Length, typedBucket.Count);
        }

        using (var dynamicReader = new DynamicObjectBucket(definition, TestFilePath, TestFilePathStrings))
        {
            Assert.AreEqual(allWritten.Length, dynamicReader.Count);
            var readItems = dynamicReader.ReadBulk(0, allWritten.Length);
            for (var i = 0; i < allWritten.Length; i++)
            {
                AssertDynamicItemMatches(allWritten[i], readItems[i], i);
            }
        }

        // 2. Clean files, write via DynamicObjectBucket, read via ObjectBucket (both Read and ReadBulk)
        File.Delete(TestFilePath);
        File.Delete(TestFilePathStrings);

        using (var dynamicWriter = new DynamicObjectBucket(definition, TestFilePath, TestFilePathStrings))
        {
            dynamicWriter.Add(allWritten.Select(ToDynamicItem).ToArray());
        }

        using (var typedReader = new ObjectBucket<AllTypesEntity>(TestFilePath, TestFilePathStrings))
        {
            Assert.AreEqual(allWritten.Length, typedReader.Count);
            for (var i = 0; i < 4; i++)
            {
                AssertEntityMatches(allWritten[i], typedReader.Read(i), i);
            }

            var smallRead = typedReader.ReadBulk(0, 4);
            for (var i = 0; i < 4; i++)
            {
                AssertEntityMatches(allWritten[i], smallRead[i], i);
            }

            var fullRead = typedReader.ReadBulk(0, allWritten.Length);
            for (var i = 0; i < allWritten.Length; i++)
            {
                AssertEntityMatches(allWritten[i], fullRead[i], i);
            }
        }
    }

    [TestMethod]
    public void PooledBufferWrite_ZeroPadsFixedByteArraysWithoutLeakingPriorBytes()
    {
        using var bucket = new ObjectBucket<AllTypesEntity>(TestFilePath, TestFilePathStrings);

        // Repeatedly write filled 32-byte payloads followed by short/empty/null payloads to exercise ArrayPool reuse.
        var fullBytes = Enumerable.Repeat((byte)0xFF, 32).ToArray();
        for (var round = 0; round < 10; round++)
        {
            bucket.Add(new AllTypesEntity
            {
                IntProp = round * 4,
                FixedBytesProp = fullBytes,
                StringProp = string.Empty
            });
            bucket.Add(new AllTypesEntity
            {
                IntProp = round * 4 + 1,
                FixedBytesProp = [0x0A, 0x0B],
                StringProp = null
            });
            bucket.Add(new AllTypesEntity
            {
                IntProp = round * 4 + 2,
                FixedBytesProp = [],
                StringProp = string.Empty
            });
            bucket.Add(new AllTypesEntity
            {
                IntProp = round * 4 + 3,
                FixedBytesProp = null,
                StringProp = string.Empty
            });
        }

        var read = bucket.ReadBulk(0, 40);
        for (var round = 0; round < 10; round++)
        {
            var baseIdx = round * 4;
            CollectionAssert.AreEqual(fullBytes, read[baseIdx].FixedBytesProp);

            var expectedShort = new byte[32];
            expectedShort[0] = 0x0A;
            expectedShort[1] = 0x0B;
            CollectionAssert.AreEqual(expectedShort, read[baseIdx + 1].FixedBytesProp);

            CollectionAssert.AreEqual(new byte[32], read[baseIdx + 2].FixedBytesProp);
            CollectionAssert.AreEqual(new byte[32], read[baseIdx + 3].FixedBytesProp);
            Assert.AreEqual(string.Empty, read[baseIdx + 1].StringProp);
        }
    }

    [TestMethod]
    public void CompiledCodec_SupportsInitOnlyEnumsStringlessAndEmptyEntities()
    {
        var enumStruct = TestFilePath + ".enum";
        var enumStr = TestFilePathStrings + ".enum";
        var emptyStruct = TestFilePath + ".empty";
        var emptyStr = TestFilePathStrings + ".empty";
        try
        {
            using (var enumBucket = new ObjectBucket<EnumEntity>(enumStruct, enumStr))
            {
                enumBucket.Add(
                    new EnumEntity { IntEnum = SampleIntEnum.Beta, LongEnum = SampleLongEnum.Huge, Label = "first" },
                    new EnumEntity { IntEnum = SampleIntEnum.Gamma, LongEnum = SampleLongEnum.Small, Label = "second" });
                var items = enumBucket.ReadBulk(0, 2);
                Assert.AreEqual(SampleIntEnum.Beta, items[0].IntEnum);
                Assert.AreEqual(SampleLongEnum.Huge, items[0].LongEnum);
                Assert.AreEqual("first", items[0].Label);
                Assert.AreEqual(SampleIntEnum.Gamma, items[1].IntEnum);
                Assert.AreEqual(SampleLongEnum.Small, items[1].LongEnum);
                Assert.AreEqual("second", items[1].Label);
            }

            using (var emptyBucket = new ObjectBucket<EmptyEntity>(emptyStruct, emptyStr))
            {
                emptyBucket.Add(new EmptyEntity(), new EmptyEntity());
                Assert.AreEqual(2, emptyBucket.Count);
                Assert.HasCount(2, emptyBucket.ReadBulk(0, 2));
            }

            using (var bytesBucket = new ObjectBucket<BytesData>(TestFilePath, TestFilePathStrings))
            {
                bytesBucket.Add(new BytesData { AdeId = 7, BytesText = [1, 2, 3], ZdexId = 9 });
                var read = bytesBucket.Read(0);
                Assert.AreEqual(7, read.AdeId);
                Assert.AreEqual(9, read.ZdexId);
                Assert.AreEqual((byte)1, read.BytesText[0]);
                Assert.AreEqual((byte)3, read.BytesText[2]);
                Assert.AreEqual((byte)0, read.BytesText[3]);
            }
        }
        finally
        {
            foreach (var f in new[] { enumStruct, enumStr, emptyStruct, emptyStr })
            {
                if (File.Exists(f)) File.Delete(f);
            }
        }
    }

    [TestMethod]
    public async Task BufferedObjectBuckets_ReadsDoNotBlockDuringBackgroundFlush()
    {
        using var enteredAdd = new ManualResetEventSlim(false);
        using var allowAddToFinish = new ManualResetEventSlim(false);

        var seed = Enumerable.Range(0, 10).Select(i => new SampleData
        {
            MyNumber1 = i,
            MyString1 = $"Inner-{i}"
        });
        var flushingItems = Enumerable.Range(10, 10).Select(i => new SampleData
        {
            MyNumber1 = i,
            MyString1 = $"Flushing-{i}"
        }).ToArray();
        var activeItems = Enumerable.Range(20, 10).Select(i => new SampleData
        {
            MyNumber1 = i,
            MyString1 = $"Active-{i}"
        }).ToArray();

        var fakeInner = new BlockingFakeObjectBucket(seed, enteredAdd, allowAddToFinish);
        await using var buffer = new BufferedObjectBuckets<SampleData>(fakeInner, maxSleepMilliSecondsWhenCold: 5);

        buffer.Add(flushingItems);
        Assert.IsTrue(enteredAdd.Wait(TimeSpan.FromSeconds(5)), "Background flush did not enter innerBucket.Add.");

        // Add a third tier of items while innerBucket.Add is still blocked.
        buffer.Add(activeItems);

        // Verify Count, BufferedItemsCount, single Read across all 3 tiers, and spanning ReadBulk return immediately.
        Assert.AreEqual(30, buffer.Count);
        Assert.AreEqual(20, buffer.BufferedItemsCount);
        Assert.AreEqual(5, buffer.Read(5).MyNumber1);
        Assert.AreEqual("Inner-5", buffer.Read(5).MyString1);
        Assert.AreEqual(15, buffer.Read(15).MyNumber1);
        Assert.AreEqual("Flushing-15", buffer.Read(15).MyString1);
        Assert.AreEqual(25, buffer.Read(25).MyNumber1);
        Assert.AreEqual("Active-25", buffer.Read(25).MyString1);

        var spanning = buffer.ReadBulk(5, 25);
        Assert.HasCount(25, spanning);
        for (var i = 0; i < 25; i++)
        {
            Assert.AreEqual(5 + i, spanning[i].MyNumber1, $"Spanning read mismatch at offset {i}");
        }

        // Release blocked flush and verify consistency after sync.
        allowAddToFinish.Set();
        await buffer.SyncAsync();

        Assert.AreEqual(30, buffer.Count);
        Assert.AreEqual(0, buffer.BufferedItemsCount);
        var afterSync = buffer.ReadBulk(0, 30);
        Assert.HasCount(30, afterSync);
        for (var i = 0; i < 30; i++)
        {
            Assert.AreEqual(i, afterSync[i].MyNumber1);
        }
    }

    [TestMethod]
    public async Task BufferedObjectBuckets_ConcurrentReadersDuringFrequentFlushesSeeNoGaps()
    {
        var bucket = new ObjectBucket<SampleData>(TestFilePath, TestFilePathStrings, 64 * 1024, 64 * 1024, 4);
        var buffer = new BufferedObjectBuckets<SampleData>(bucket, maxSleepMilliSecondsWhenCold: 1);
        var cts = new CancellationTokenSource();
        try
        {
            var initial = Enumerable.Range(0, 50).Select(i => new SampleData { MyNumber1 = i, MyString1 = $"S-{i}" }).ToArray();
            buffer.Add(initial);
            await buffer.SyncAsync();

            var errors = new ConcurrentBag<Exception>();
            var token = cts.Token;

            var writer = Task.Run(() =>
            {
                for (var i = 50; i < 550; i++)
                {
                    buffer.Add(new SampleData { MyNumber1 = i, MyString1 = $"S-{i}" });
                    if (i % 10 == 0) Thread.Yield();
                }
            });

            var readers = Enumerable.Range(0, 4).Select(_ => Task.Run(() =>
            {
                try
                {
                    while (!token.IsCancellationRequested)
                    {
                        var count = buffer.Count;
                        var sample = buffer.ReadBulk(0, count);
                        for (var i = 0; i < sample.Length; i++)
                        {
                            if (sample[i].MyNumber1 != i)
                            {
                                throw new InvalidOperationException($"Expected {i} but got {sample[i].MyNumber1} at index {i} (count={count}).");
                            }
                        }
                    }
                }
                catch (Exception ex)
                {
                    errors.Add(ex);
                }
            })).ToArray();

            await writer;
            await buffer.SyncAsync();
            await cts.CancelAsync();
            await Task.WhenAll(readers);

            Assert.AreEqual(0, errors.Count, string.Join("; ", errors.Select(e => e.Message)));
            Assert.AreEqual(550, buffer.Count);
        }
        finally
        {
            cts.Dispose();
            await buffer.DisposeAsync();
            await bucket.DisposeAsync();
        }
    }

    [TestMethod]
    public void ZeroCopyObjectBucket_ReadsAcross64KbPageBoundariesInStructureAndStringFiles()
    {
        const int count = 600;
        var items = Enumerable.Range(0, count).Select(i =>
        {
            var e = CreateSampleEntity(i);
            e.StringProp = $"跨页零拷贝-{i}-{new string('字', 120)}";
            return e;
        }).ToArray();

        using var bucket = new ObjectBucket<AllTypesEntity>(
            TestFilePath,
            TestFilePathStrings,
            initialSizeIfNotExists: 64 * 1024,
            cachePageSize: 64 * 1024,
            maxCachedPagesCount: 8,
            hotCacheItems: 2);

        bucket.Add(items);

        // Single reads across multiple 64 KB pages
        for (var i = 0; i < count; i += 7)
        {
            AssertEntityMatches(items[i], bucket.Read(i), i);
        }

        // Full bulk read spans multiple 64 KB pages (cross-page pooled buffer path)
        var bulk = bucket.ReadBulk(0, count);
        Assert.HasCount(count, bulk);
        for (var i = 0; i < count; i++)
        {
            AssertEntityMatches(items[i], bulk[i], i);
        }
    }
}
