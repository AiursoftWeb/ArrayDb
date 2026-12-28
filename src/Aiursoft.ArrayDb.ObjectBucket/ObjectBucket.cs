using System.Buffers;
using System.Diagnostics.CodeAnalysis;
using System.Reflection;
using Aiursoft.ArrayDb.ObjectBucket.Abstractions.Interfaces;
using Aiursoft.ArrayDb.ObjectBucket.Abstractions.Models;
using Aiursoft.ArrayDb.ObjectBucket.Dynamic;

namespace Aiursoft.ArrayDb.ObjectBucket;

// Strong typed.
/// <summary>
/// The ObjectPersistOnDiskService class provides methods to serialize and deserialize objects to and from disk. Making the disk can be accessed as an array of objects.
/// </summary>
/// <typeparam name="T"></typeparam>
public class ObjectBucket<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicProperties | DynamicallyAccessedMemberTypes.PublicParameterlessConstructor)] T> : IObjectBucket<T>
    where T : new()
{
    private readonly DynamicObjectBucket _dynamicBucket;
    private readonly CompiledObjectCodec<T> _codec;

    [DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicProperties)]
    private static readonly PropertyInfo[] _persistedProperties = typeof(T).GetPropertiesShouldPersistOnDisk();

    private static readonly Lazy<CompiledObjectCodec<T>> _compiledCodec = new(
        () => CompiledObjectCodec<T>.Build(_persistedProperties),
        LazyThreadSafetyMode.ExecutionAndPublication);

    public int Count => _dynamicBucket.Count;
    public int SpaceProvisionedItemsCount => _dynamicBucket.SpaceProvisionedItemsCount;
    public int ArchivedItemsCount => _dynamicBucket.ArchivedItemsCount;

    /// <summary>
    /// Initializes a new instance of the ObjectBucket class.
    /// </summary>
    /// <param name="structureFilePath">The path to the file that stores the structure of the objects.</param>
    /// <param name="stringFilePath">The path to the file that stores the string data.</param>
    /// <param name="initialSizeIfNotExists">The initial size of the file if it does not exist.</param>
    /// <param name="cachePageSize">The size of the cache page.</param>
    /// <param name="maxCachedPagesCount">The maximum number of pages cached in memory.</param>
    /// <param name="hotCacheItems">The number of most recent pages that are considered hot and will not be moved even if they are used.</param>
    public ObjectBucket(
        string structureFilePath,
        string stringFilePath,
        long initialSizeIfNotExists = Consts.Consts.DefaultPhysicalFileSize,
        int cachePageSize = Consts.Consts.ReadCachePageSize,
        int maxCachedPagesCount = Consts.Consts.MaxReadCachedPagesCount,
        int hotCacheItems = Consts.Consts.ReadCacheHotCacheItems)
    {
        _codec = _compiledCodec.Value;

        _dynamicBucket = new DynamicObjectBucket(
            _codec.TypeDefinition,
            structureFilePath,
            stringFilePath,
            initialSizeIfNotExists,
            cachePageSize,
            maxCachedPagesCount,
            hotCacheItems);

        if (_dynamicBucket.ItemSize != _codec.ItemSize)
        {
            throw new InvalidOperationException(
                $"Compiled codec item size ({_codec.ItemSize}) does not match DynamicObjectBucket item size ({_dynamicBucket.ItemSize}).");
        }
    }

    public void Add(params T[] objs)
    {
        if (objs.Length == 0)
        {
            return;
        }

        // Provision space for the objects. This method is thread-safe.
        var indexToWrite = _dynamicBucket.ProvisionWriteSpaceAndGetStartOffset(objs.Length);

        var stringCount = _codec.StringPropertyCount;
        PersistedString[] persistedStrings;
        if (stringCount > 0)
        {
            var extractStrings = _codec.ExtractStrings!;
            var encodedStrings = new byte[objs.Length * stringCount][];
            if (objs.Length >= Consts.Consts.ParallelSerializeThreshold)
            {
                Parallel.For(0, objs.Length, i => extractStrings(objs[i], encodedStrings, i * stringCount));
            }
            else
            {
                for (var i = 0; i < objs.Length; i++)
                {
                    extractStrings(objs[i], encodedStrings, i * stringCount);
                }
            }

            persistedStrings = _dynamicBucket.StringRepository.BulkWriteStringContentAndGetOffsets(encodedStrings);
        }
        else
        {
            persistedStrings = Array.Empty<PersistedString>();
        }

        var itemSize = _codec.ItemSize;
        var totalBytes = itemSize * objs.Length;
        var rentedBuffer = ArrayPool<byte>.Shared.Rent(totalBytes);
        try
        {
            var serialize = _codec.Serialize;
            if (objs.Length >= Consts.Consts.ParallelSerializeThreshold)
            {
                Parallel.For(0, objs.Length, i => serialize(objs[i], rentedBuffer, itemSize * i, persistedStrings, i * stringCount));
            }
            else
            {
                try
                {
                    for (var i = 0; i < objs.Length; i++)
                    {
                        serialize(objs[i], rentedBuffer, itemSize * i, persistedStrings, i * stringCount);
                    }
                }
                catch (Exception ex)
                {
                    throw new AggregateException(ex);
                }
            }

            _dynamicBucket.WriteSerializedItems(indexToWrite, rentedBuffer.AsSpan(0, totalBytes));
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(rentedBuffer);
        }

        // Set the archived count as the provisioned count.
        _dynamicBucket.SetArchivedAsProvisioned();
    }

    public T Read(int index)
    {
        var data = _dynamicBucket.ReadSerializedItem(index);
        return _codec.Deserialize(data, 0, _dynamicBucket.StringRepository);
    }

    public T[] ReadBulk(int indexFrom, int take)
    {
        var data = _dynamicBucket.ReadSerializedItemsBulk(indexFrom, take);
        if (take == 0)
        {
            return [];
        }

        var result = new T[take];
        var itemSize = _codec.ItemSize;
        var deserialize = _codec.Deserialize;
        var stringRepository = _dynamicBucket.StringRepository;

        if (take >= Consts.Consts.ParallelSerializeThreshold)
        {
            Parallel.For(0, take, i => result[i] = deserialize(data, itemSize * i, stringRepository));
        }
        else
        {
            try
            {
                for (var i = 0; i < take; i++)
                {
                    result[i] = deserialize(data, itemSize * i, stringRepository);
                }
            }
            catch (Exception ex)
            {
                throw new AggregateException(ex);
            }
        }

        return result;
    }

    public async Task DeleteAsync()
    {
        await _dynamicBucket.DeleteAsync();
    }

    public string OutputStatistics()
    {
        return _dynamicBucket.OutputStatistics();
    }

    public Task SyncAsync()
    {
        return _dynamicBucket.SyncAsync();
    }

    public void Dispose()
    {
        _dynamicBucket.Dispose();
    }

    public ValueTask DisposeAsync()
    {
        return _dynamicBucket.DisposeAsync();
    }
}