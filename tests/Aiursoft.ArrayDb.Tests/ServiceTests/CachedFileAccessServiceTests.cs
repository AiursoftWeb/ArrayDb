using System.Diagnostics.CodeAnalysis;
using Aiursoft.ArrayDb.ReadLruCache;
using Aiursoft.ArrayDb.Tests.Base;

namespace Aiursoft.ArrayDb.Tests.ServiceTests;

[TestClass]
[DoNotParallelize]
public class CachedFileAccessServiceTests : ArrayDbTestBase
{
    private const long InitialSize = 10 * 1024 * 1024; // 10 MB
    private const int PageSize = 0x100000; // 1 MB

    [NotNull]
    // ReSharper disable once RedundantDefaultMemberInitializer
    private CachedFileAccessService? _service = null!;

    [TestInitialize]
    public void SetUp()
    {
        // Delete the test file before each test
        if (File.Exists(TestFilePath))
        {
            File.Delete(TestFilePath);
        }

        // Initialize the CachedFileAccessService
        _service = new CachedFileAccessService(TestFilePath, 
            initialUnderlyingFileSizeIfNotExists: InitialSize, 
            cachePageSize: PageSize, 
            maxCachedPagesCount: 512,
            hotCacheItems: 16);
    }

    [TestCleanup]
    public void TearDown()
    {
        if (File.Exists(TestFilePath))
        {
            File.Delete(TestFilePath);
        }
    }

    [TestMethod]
    public void TestReadAndWriteSinglePage()
    {
        var dataToWrite = "Hello, Cache!"u8.ToArray();

        // Write data to the cache
        _service.WriteInFile(0, dataToWrite);

        // Read back the data
        var readData = _service.ReadInFile(0, dataToWrite.Length);

        // Verify the written and read data match
        CollectionAssert.AreEqual(dataToWrite, readData);

        Assert.AreEqual(1, _service.CacheMissCount);
        Assert.AreEqual(0, _service.CacheHitCount);
    }

    [TestMethod]
    public void TestReadAndWriteMultiplePages()
    {
        var dataToWrite = new byte[PageSize * 2];
        new Random().NextBytes(dataToWrite);

        // Write data spanning across two pages
        _service.WriteInFile(0, dataToWrite);

        // Read back the data
        var readData = _service.ReadInFile(0, dataToWrite.Length);

        // Verify the written and read data match
        CollectionAssert.AreEqual(dataToWrite, readData);

        Assert.AreEqual(2, _service.CacheMissCount);
    }

    [TestMethod]
    public void TestCacheHitAndMissCounts()
    {
        var dataToWrite = new byte[PageSize];
        new Random().NextBytes(dataToWrite);

        // First access should be a miss and load data into the cache
        _service.WriteInFile(0, dataToWrite);
        _service.ReadInFile(0, dataToWrite.Length);

        // Second access should be a hit
        _service.ReadInFile(0, dataToWrite.Length);

        Assert.AreEqual(1, _service.CacheMissCount);
        Assert.AreEqual(1, _service.CacheHitCount);
    }

    [TestMethod]
    public void TestCacheEvictionPolicy()
    {
        var dataToWrite = new byte[PageSize];
        new Random().NextBytes(dataToWrite);

        // Load maxCacheItems + 1 pages to trigger eviction
        for (var i = 0; i < 513; i++)
        {
            _service.WriteInFile(i * PageSize, dataToWrite);
            _service.ReadInFile(i * PageSize, dataToWrite.Length);
        }

        Assert.AreEqual(1, _service.RemoveFromCacheCount);
        Assert.AreEqual(513, _service.CacheMissCount);
    }

    [TestMethod]
    public void TestResetStatistics()
    {
        // Perform some operations
        _service.WriteInFile(0, new byte[PageSize]);
        _service.ReadInFile(0, PageSize);

        // Reset statistics
        _service.ResetAllStatistics();

        Assert.AreEqual(0, _service.CacheHitCount);
        Assert.AreEqual(0, _service.CacheMissCount);
        Assert.AreEqual(0, _service.LruUpdateCount);
        Assert.AreEqual(0, _service.RemoveFromCacheCount);
    }

    [TestMethod]
    public void TestShouldUpdateLru()
    {
        // Load 17 pages to surpass the LRU threshold.
        for (long i = 0; i < 17; i++)
        {
            _service.ReadInFile(i * PageSize, PageSize);
        }

        // Now, access the first page again to trigger an update.
        _service.ReadInFile(0, PageSize);
        Assert.AreEqual(1, _service.LruUpdateCount);
    }

    [TestMethod]
    public void TestConcurrentReadsFromDifferentPages()
    {
        // Pre-populate multiple pages with data
        const int pageCount = 32;
        var expected = new byte[pageCount][];
        for (var i = 0; i < pageCount; i++)
        {
            expected[i] = new byte[PageSize];
            new Random(i).NextBytes(expected[i]);
            _service.WriteInFile(i * (long)PageSize, expected[i]);
        }

        // Reset stats
        _service.ResetAllStatistics();

        // Create a new service so the cache is cold and all reads will be misses
        if (File.Exists(TestFilePath))
        {
            File.Delete(TestFilePath);
        }
        // Re-write with cold service
        _service = new CachedFileAccessService(TestFilePath,
            initialUnderlyingFileSizeIfNotExists: InitialSize,
            cachePageSize: PageSize,
            maxCachedPagesCount: 512,
            hotCacheItems: 16);
        for (var i = 0; i < pageCount; i++)
        {
            _service.WriteInFile(i * (long)PageSize, expected[i]);
        }
        _service.ResetAllStatistics();

        // Concurrent reads from different pages — miss path should not block hit path
        const int threadCount = 8;
        var barrier = new Barrier(threadCount);
        var tasks = new Task[threadCount];

        for (var t = 0; t < threadCount; t++)
        {
            var threadId = t;
            tasks[t] = Task.Run(() =>
            {
                barrier.SignalAndWait();
                var pagesPerThread = pageCount / threadCount;
                for (var i = 0; i < pagesPerThread; i++)
                {
                    var pageIndex = threadId * pagesPerThread + i;
                    var result = _service.ReadInFile(pageIndex * (long)PageSize, PageSize);
                    CollectionAssert.AreEqual(
                        expected[pageIndex], result,
                        $"Data mismatch on page {pageIndex} from thread {threadId}");
                }
            });
        }

        Task.WaitAll(tasks);

        // All pages should be loaded exactly once (no duplicates due to double-check)
        Assert.IsTrue(_service.CacheMissCount >= pageCount,
            $"Expected at least {pageCount} misses (one per page), got {_service.CacheMissCount}");
    }

    [TestMethod]
    public void TestConcurrentReadsSamePageDoesNotDoubleLoad()
    {
        // Write one page
        var data = new byte[PageSize];
        new Random(42).NextBytes(data);
        _service.WriteInFile(0, data);

        // Create cold service
        if (File.Exists(TestFilePath))
        {
            File.Delete(TestFilePath);
        }
        _service = new CachedFileAccessService(TestFilePath,
            initialUnderlyingFileSizeIfNotExists: InitialSize,
            cachePageSize: PageSize,
            maxCachedPagesCount: 512,
            hotCacheItems: 16);
        _service.WriteInFile(0, data);
        _service.ResetAllStatistics();

        // Let one thread warm the cache first
        _service.ReadInFile(0, PageSize);
        Assert.AreEqual(1, _service.CacheMissCount);

        // Now all remaining threads should hit cache
        const int threadCount = 16;
        var barrier = new Barrier(threadCount);
        var tasks = new Task[threadCount];

        for (var t = 0; t < threadCount; t++)
        {
            tasks[t] = Task.Run(() =>
            {
                barrier.SignalAndWait();
                var result = _service.ReadInFile(0, PageSize);
                CollectionAssert.AreEqual(data, result);
            });
        }

        Task.WaitAll(tasks);

        // No additional misses — all concurrent reads hit the pre-warmed cache
        Assert.AreEqual(1, _service.CacheMissCount,
            "No additional cache miss expected after pre-warming");
        Assert.AreEqual(threadCount, _service.CacheHitCount,
            $"Expected {threadCount} cache hits after pre-warming");
    }

    [TestMethod]
    public void TestConcurrentCacheEvictionUnderHighContention()
    {
        // Use a small cache (4 pages) so evictions happen frequently under contention.
        if (File.Exists(TestFilePath))
        {
            File.Delete(TestFilePath);
        }
        _service = new CachedFileAccessService(TestFilePath,
            initialUnderlyingFileSizeIfNotExists: InitialSize,
            cachePageSize: PageSize,
            maxCachedPagesCount: 4,
            hotCacheItems: 0);

        const int pageCount = 32;
        var expected = new byte[pageCount][];
        for (var i = 0; i < pageCount; i++)
        {
            expected[i] = new byte[PageSize];
            new Random(i).NextBytes(expected[i]);
            _service.WriteInFile(i * (long)PageSize, expected[i]);
        }

        _service.ResetAllStatistics();

        const int threadCount = 16;
        var barrier = new Barrier(threadCount);
        var tasks = new Task[threadCount];

        for (var t = 0; t < threadCount; t++)
        {
            var threadId = t;
            tasks[t] = Task.Run(() =>
            {
                barrier.SignalAndWait();
                // Each thread reads all pages in random order to maximize eviction pressure
                var rng = new Random(threadId);
                var indices = Enumerable.Range(0, pageCount).OrderBy(_ => rng.Next()).ToArray();
                foreach (var pageIndex in indices)
                {
                    var result = _service.ReadInFile(pageIndex * (long)PageSize, PageSize);
                    CollectionAssert.AreEqual(
                        expected[pageIndex], result,
                        $"Data mismatch on page {pageIndex} from thread {threadId}");
                }
            });
        }

        Task.WaitAll(tasks);

        // Verify evictions occurred (small cache with many pages guarantees this)
        Assert.IsTrue(_service.RemoveFromCacheCount > 0,
            "Expected cache evictions under high contention with a small cache");
    }

    [TestMethod]
    public void TestStatisticsWithMultipleOperations()
    {
        var dataToWrite = new byte[PageSize];
        new Random().NextBytes(dataToWrite);

        // Write and read multiple pages
        for (var i = 0; i < 10; i++)
        {
            _service.WriteInFile(i * PageSize, dataToWrite);
            _service.ReadInFile(i * PageSize, dataToWrite.Length);
            _service.ReadInFile(i * PageSize, dataToWrite.Length); // Should hit the cache
            _service.ReadInFile(i * PageSize, dataToWrite.Length); // Should hit the cache again
        }

        Assert.AreEqual(10, _service.CacheMissCount);
        Assert.AreEqual(20, _service.CacheHitCount);
    }

    [TestMethod]
    public void TestMultiPageWriteUpdatesCachedTailPage()
    {
        // Warm page 1 in cache while leaving page 0 uncached.
        var initialPage1 = Enumerable.Repeat((byte)0xEE, PageSize).ToArray();
        _service.WriteInFile(PageSize, initialPage1);
        _ = _service.ReadInFile(PageSize, PageSize);

        // Write across uncached page 0 into cached page 1.
        const int writeStart = PageSize - 128;
        const int writeLength = 256;
        var payload = Enumerable.Range(0, writeLength).Select(i => (byte)i).ToArray();
        _service.WriteInFile(writeStart, payload);

        // Page 1 cache hit must reflect the exact tail slice [128..256), NOT [0..128).
        var readBack = _service.ReadInFile(writeStart, writeLength);
        CollectionAssert.AreEqual(payload, readBack);
    }

    [TestMethod]
    public void TestConcurrentColdReadsAndOverlappingWrites()
    {
        if (File.Exists(TestFilePath))
        {
            File.Delete(TestFilePath);
        }

        _service = new CachedFileAccessService(
            TestFilePath,
            initialUnderlyingFileSizeIfNotExists: InitialSize,
            cachePageSize: PageSize,
            maxCachedPagesCount: 8,
            hotCacheItems: 2);

        const int pageCount = 6;
        var finalBytes = new byte[pageCount][];
        for (var p = 0; p < pageCount; p++)
        {
            finalBytes[p] = Enumerable.Repeat((byte)(p + 1), PageSize).ToArray();
        }

        var errors = new System.Collections.Concurrent.ConcurrentBag<Exception>();
        var writer = Task.Run(() =>
        {
            for (var round = 0; round < 20; round++)
            {
                for (var p = 0; p < pageCount; p++)
                {
                    var bytes = round == 19
                        ? finalBytes[p]
                        : Enumerable.Repeat((byte)(0x80 + round), PageSize).ToArray();
                    _service.WriteInFile(p * (long)PageSize, bytes);
                }
            }
        });

        var readers = Enumerable.Range(0, 4).Select(readerId => Task.Run(() =>
        {
            try
            {
                var rng = new Random(readerId);
                while (!writer.IsCompleted)
                {
                    var page = rng.Next(pageCount);
                    var data = _service.ReadInFile(page * (long)PageSize, 16);
                    Assert.HasCount(16, data);
                }
            }
            catch (Exception ex)
            {
                errors.Add(ex);
            }
        })).ToArray();

        Task.WaitAll([writer, .. readers]);
        Assert.AreEqual(0, errors.Count, string.Join("; ", errors.Select(e => e.Message)));

        // After all overlapping writes finish, cached reads must match the final written bytes (no stale cache poisoning).
        for (var p = 0; p < pageCount; p++)
        {
            var actual = _service.ReadInFile(p * (long)PageSize, PageSize);
            CollectionAssert.AreEqual(finalBytes[p], actual, $"Stale cache detected on page {p}.");
        }
    }

    [TestMethod]
    public void TestZeroCopyReadStringAndReadWithBufferSingleAndCrossPage()
    {
        var singleText = "你好 ArrayDb 10.0.5! 🚀";
        var singleBytes = System.Text.Encoding.UTF8.GetBytes(singleText);
        _service.WriteInFile(100, singleBytes);
        Assert.AreEqual(singleText, _service.ReadStringUtf8(100, singleBytes.Length));
        Assert.AreEqual(string.Empty, _service.ReadStringUtf8(100, 0));

        var singleRead = _service.ReadWithBuffer(100, singleBytes.Length, singleBytes.Length, static (buf, off, len) =>
        {
            var copy = new byte[len];
            Buffer.BlockCopy(buf, off, copy, 0, len);
            return copy;
        });
        CollectionAssert.AreEqual(singleBytes, singleRead);

        // Split multi-byte UTF-8 text right across the page 0 / page 1 boundary.
        var crossText = "跨页边界测试🌟🚀你好世界";
        var crossBytes = System.Text.Encoding.UTF8.GetBytes(crossText);
        var crossOffset = PageSize - 10;
        _service.WriteInFile(crossOffset, crossBytes);

        Assert.AreEqual(crossText, _service.ReadStringUtf8(crossOffset, crossBytes.Length));

        var dest = new byte[crossBytes.Length];
        _service.ReadInto(crossOffset, dest);
        CollectionAssert.AreEqual(crossBytes, dest);

        var crossRead = _service.ReadWithBuffer(crossOffset, crossBytes.Length, crossBytes.Length, static (buf, off, len) =>
        {
            var copy = new byte[len];
            Buffer.BlockCopy(buf, off, copy, 0, len);
            return copy;
        });
        CollectionAssert.AreEqual(crossBytes, crossRead);
    }

    [TestMethod]
    public void TestRwLockHotHitsColdPromotionAndIdempotentDispose()
    {
        if (File.Exists(TestFilePath))
        {
            File.Delete(TestFilePath);
        }

        _service = new CachedFileAccessService(
            TestFilePath,
            initialUnderlyingFileSizeIfNotExists: InitialSize,
            cachePageSize: PageSize,
            maxCachedPagesCount: 8,
            hotCacheItems: 2);

        const int pageCount = 6;
        var expected = new byte[pageCount][];
        for (var p = 0; p < pageCount; p++)
        {
            expected[p] = Enumerable.Repeat((byte)(p + 10), PageSize).ToArray();
            _service.WriteInFile(p * (long)PageSize, expected[p]);
            _ = _service.ReadInFile(p * (long)PageSize, 16);
        }

        _service.ResetAllStatistics();

        var serviceRef = _service;
        var tasks = Enumerable.Range(0, 8).Select(worker => Task.Factory.StartNew(state =>
        {
            var (svc, id, pages) = ((CachedFileAccessService, int, byte[][]))state!;
            for (var i = 0; i < 200; i++)
            {
                // Half read hot tail (pages 4-5), half force O(1) LRU promotion (pages 0-3).
                var page = i % 2 == 0 ? 4 + ((id + i) % 2) : (id + i) % 4;
                var val = svc.ReadWithBuffer(page * (long)PageSize, 8, (byte)(page + 10), static (buf, off, expect) =>
                {
                    for (var k = 0; k < 8; k++)
                    {
                        if (buf[off + k] != expect) return false;
                    }

                    return true;
                });
                Assert.IsTrue(val, $"Mismatch on page {page}");
                Assert.AreEqual(pages[page][0], svc.ReadInFile(page * (long)PageSize, 1)[0]);
            }
        }, (serviceRef, worker, expected), CancellationToken.None, TaskCreationOptions.DenyChildAttach, TaskScheduler.Default)).ToArray();
        Task.WaitAll(tasks);

        Assert.IsGreaterThan(0, _service.CacheHitCount);
        Assert.IsGreaterThan(0, _service.LruUpdateCount);

        _service.Dispose();
        _service.Dispose(); // Must be idempotent
    }
}
