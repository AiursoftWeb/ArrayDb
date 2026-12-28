using System.Globalization;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using System.Text;
using Aiursoft.ArrayDb.Consts;
using Aiursoft.ArrayDb.ObjectBucket.Abstractions.Interfaces;
using Aiursoft.ArrayDb.ObjectBucket.Abstractions.Models;
using Aiursoft.ArrayDb.ReadLruCache;

namespace Aiursoft.ArrayDb.ObjectBucket.Dynamic;

public class DynamicObjectBucket : IDynamicObjectBucket
{
    public int Count => ArchivedItemsCount;
    public int SpaceProvisionedItemsCount { get; private set; }
    public int ArchivedItemsCount { get; private set; }
    public bool RecoveredFromCrash { get; }

    private const int CountMarkerSize = sizeof(int) + sizeof(int);
    private readonly object _expandLengthLock = new();

    public readonly CachedFileAccessService StructureFileAccess;
    public readonly StringRepository.ObjectStorage.StringRepository StringRepository;

    // Statistics
    public int SingleAppendCount;
    public int BulkAppendCount;
    public int ReadCount;
    public int ReadBulkCount;

    private readonly BucketItemTypeDefinition _itemTypeDefinition;
    private readonly int _itemSize;
    internal int ItemSize => _itemSize;

    public DynamicObjectBucket(
        BucketItemTypeDefinition itemTypeDefinition,
        string structureFilePath,
        string stringFilePath,
        long initialSizeIfNotExists = Consts.Consts.DefaultPhysicalFileSize,
        int cachePageSize = Consts.Consts.ReadCachePageSize,
        int maxCachedPagesCount = Consts.Consts.MaxReadCachedPagesCount,
        int hotCacheItems = Consts.Consts.ReadCacheHotCacheItems)
    {
        _itemTypeDefinition = itemTypeDefinition;

        StructureFileAccess = new(
            path: structureFilePath,
            initialUnderlyingFileSizeIfNotExists: initialSizeIfNotExists,
            cachePageSize: cachePageSize,
            maxCachedPagesCount: maxCachedPagesCount,
            hotCacheItems: hotCacheItems);
        StringRepository = new(
            stringFilePath: stringFilePath,
            initialUnderlyingFileSizeIfNotExists: initialSizeIfNotExists,
            cachePageSize: cachePageSize,
            maxCachedPagesCount: maxCachedPagesCount,
            hotCacheItems: hotCacheItems);

        (SpaceProvisionedItemsCount, ArchivedItemsCount) = GetItemsCount();
        if (SpaceProvisionedItemsCount > ArchivedItemsCount && ArchivedItemsCount >= 0)
        {
            SpaceProvisionedItemsCount = ArchivedItemsCount;
            SaveCount(SpaceProvisionedItemsCount, ArchivedItemsCount);
            RecoveredFromCrash = true;
        }
        else if (SpaceProvisionedItemsCount != ArchivedItemsCount || ArchivedItemsCount < 0)
        {
            throw new Exception($"The space provisioned items count and archived items count are invalid. The file may be corrupted. (SpaceProvisionedItemsCount: {SpaceProvisionedItemsCount}, ArchivedItemsCount: {ArchivedItemsCount})");
        }

        _itemSize = GetItemSize();
    }

    private (int provisioned, int archived) GetItemsCount()
    {
        Span<byte> provisionedAndArchived = stackalloc byte[CountMarkerSize];
        StructureFileAccess.ReadInto(0, provisionedAndArchived);
        var provisioned = BitConverter.ToInt32(provisionedAndArchived);
        var archived = BitConverter.ToInt32(provisionedAndArchived[sizeof(int)..]);
        return (provisioned, archived);
    }

    private void SaveCount(int provisioned, int archived)
    {
        Span<byte> buffer = stackalloc byte[CountMarkerSize];
        BitConverter.TryWriteBytes(buffer, provisioned);
        BitConverter.TryWriteBytes(buffer[sizeof(int)..], archived);
        StructureFileAccess.WriteInFile(0, buffer);
    }

    internal long ProvisionWriteSpaceAndGetStartOffset(int itemsCount)
    {
        long writeOffset;
        lock (_expandLengthLock)
        {
            writeOffset = SpaceProvisionedItemsCount;
            SpaceProvisionedItemsCount += itemsCount;
            SaveCount(SpaceProvisionedItemsCount, ArchivedItemsCount);
        }

        return writeOffset;
    }

    internal void SetArchivedAsProvisioned()
    {
        lock (_expandLengthLock)
        {
            ArchivedItemsCount = SpaceProvisionedItemsCount;
            SaveCount(SpaceProvisionedItemsCount, ArchivedItemsCount);
        }
    }

    internal void WriteSerializedItems(long startItemIndex, ReadOnlySpan<byte> buffer)
    {
        StructureFileAccess.WriteInFile(_itemSize * startItemIndex + CountMarkerSize, buffer);
        Interlocked.Increment(ref BulkAppendCount);
    }

    internal TResult ReadSerializedItem<TResult>(
        int index,
        Func<byte[], int, StringRepository.ObjectStorage.StringRepository, TResult> deserializer)
    {
        if (index < 0 || index >= ArchivedItemsCount)
        {
            throw new ArgumentOutOfRangeException(nameof(index));
        }

        var result = StructureFileAccess.ReadWithBuffer(
            (long)_itemSize * index + CountMarkerSize,
            _itemSize,
            StringRepository,
            deserializer);
        Interlocked.Increment(ref ReadCount);
        return result;
    }

    internal TResult[] ReadSerializedItemsBulk<TResult>(
        int indexFrom,
        int take,
        Func<byte[], int, StringRepository.ObjectStorage.StringRepository, TResult> deserializer)
    {
        if (take < 0)
        {
            throw new ArgumentOutOfRangeException(nameof(take));
        }

        if (indexFrom < 0 || indexFrom + take > ArchivedItemsCount)
        {
            throw new ArgumentOutOfRangeException(nameof(indexFrom));
        }

        if (take == 0)
        {
            return [];
        }

        var result = StructureFileAccess.ReadWithBuffer(
            (long)_itemSize * indexFrom + CountMarkerSize,
            _itemSize * take,
            (Take: take, ItemSize: _itemSize, Repo: StringRepository, Deserializer: deserializer),
            static (buffer, baseOffset, state) =>
            {
                var items = new TResult[state.Take];
                if (state.Take >= Consts.Consts.ParallelSerializeThreshold)
                {
                    Parallel.For(0, state.Take, i =>
                        items[i] = state.Deserializer(buffer, baseOffset + state.ItemSize * i, state.Repo));
                }
                else
                {
                    try
                    {
                        for (var i = 0; i < state.Take; i++)
                        {
                            items[i] = state.Deserializer(buffer, baseOffset + state.ItemSize * i, state.Repo);
                        }
                    }
                    catch (Exception ex)
                    {
                        throw new AggregateException(ex);
                    }
                }

                return items;
            });

        Interlocked.Increment(ref ReadBulkCount);
        return result;
    }

    public int GetItemSize()
    {
        var size = 0;
        foreach (var prop in _itemTypeDefinition.Properties)
        {
            var propertyName = prop.Key;
            var propertyType = prop.Value;

            switch (propertyType)
            {
                case BucketItemPropertyType.Int32:
                    size += sizeof(int);
                    break;
                case BucketItemPropertyType.Boolean:
                    size += sizeof(bool);
                    break;
                case BucketItemPropertyType.String:
                    size += sizeof(long) + sizeof(int); // Offset as long and Length as int.
                    break;
                case BucketItemPropertyType.DateTime:
                    size += sizeof(long); // DateTime.Ticks is stored as long.
                    break;
                case BucketItemPropertyType.Int64:
                    size += sizeof(long);
                    break;
                case BucketItemPropertyType.Single:
                    size += sizeof(float);
                    break;
                case BucketItemPropertyType.Double:
                    size += sizeof(double);
                    break;
                case BucketItemPropertyType.TimeSpan:
                    size += sizeof(long); // TimeSpan.Ticks is stored as long.
                    break;
                case BucketItemPropertyType.Guid:
                    size += 16; // Guid occupies 16 bytes.
                    break;
                case BucketItemPropertyType.FixedSizeByteArray:
                    if (_itemTypeDefinition.FixedByteArrayLengths.TryGetValue(propertyName, out var length))
                    {
                        size += length;
                    }
                    else
                    {
                        throw new Exception($"The FixedSizeByteArray property '{propertyName}' must have a defined length.");
                    }
                    break;
                default:
                    throw new Exception($"Unsupported property type: {propertyType}");
            }
        }

        return size;
    }

    private BucketItemWithPersistedStrings[] SaveObjectStrings(BucketItem[] objs)
    {
        // Get the list of string property names
        var stringPropertyNames = _itemTypeDefinition.Properties
            .Where(p => p.Value == BucketItemPropertyType.String)
            .Select(p => p.Key)
            .ToArray();

        var stringsCount = stringPropertyNames.Length;

        // Collect all strings
        var strings = new byte[objs.Length * stringsCount][];

        Parallel.For(0, objs.Length, i =>
        {
            var obj = objs[i];
            for (var j = 0; j < stringsCount; j++)
            {
                var propertyName = stringPropertyNames[j];
                if (obj.Properties.TryGetValue(propertyName, out var property) && property.Value is string str)
                {
                    strings[i * stringsCount + j] = Encoding.UTF8.GetBytes(str);
                }
                else
                {
                    strings[i * stringsCount + j] = Array.Empty<byte>();
                }
            }
        });

        // Save strings and get offsets
        var savedStrings = StringRepository.BulkWriteStringContentAndGetOffsets(strings);

        // Create ObjectWithPersistedStrings array
        var result = new BucketItemWithPersistedStrings[objs.Length];

        Parallel.For(0, objs.Length, i =>
        {
            var objWithStrings = new BucketItemWithPersistedStrings
            {
                Object = objs[i],
                Strings = savedStrings.Skip(i * stringsCount).Take(stringsCount)
            };
            result[i] = objWithStrings;
        });

        return result;
    }

    private void SerializeBytes(BucketItemWithPersistedStrings objWithStrings, byte[] buffer, int offset)
    {
        var obj = objWithStrings.Object;
        using var stringsEnumerator = objWithStrings.Strings.GetEnumerator();
        stringsEnumerator.MoveNext();

        foreach (var propDef in _itemTypeDefinition.Properties)
        {
            var propertyName = propDef.Key;
            var propertyType = propDef.Value;
            var propertyValue = obj.Properties.TryGetValue(propertyName, out var property) ? property.Value : null;

            switch (propertyType)
            {
                case BucketItemPropertyType.Int32:
                    Unsafe.WriteUnaligned(ref buffer[offset], Convert.ToInt32(propertyValue));
                    offset += sizeof(int);
                    break;
                case BucketItemPropertyType.Boolean:
                    Unsafe.WriteUnaligned(ref buffer[offset], Convert.ToBoolean(propertyValue) ? (byte)1 : (byte)0);
                    offset += sizeof(bool);
                    break;
                case BucketItemPropertyType.String:
                    // For string, write the offset and length from savedStrings
                    var savedString = stringsEnumerator.Current;
                    stringsEnumerator.MoveNext();

                    Unsafe.WriteUnaligned(ref buffer[offset], savedString.Offset);
                    offset += sizeof(long);
                    Unsafe.WriteUnaligned(ref buffer[offset], savedString.Length);
                    offset += sizeof(int);
                    break;
                case BucketItemPropertyType.DateTime:
                    var dateTimeTicks = propertyValue != null ? ((DateTime)propertyValue).Ticks : 0L;
                    Unsafe.WriteUnaligned(ref buffer[offset], dateTimeTicks);
                    offset += sizeof(long);
                    break;
                case BucketItemPropertyType.Int64:
                    Unsafe.WriteUnaligned(ref buffer[offset], Convert.ToInt64(propertyValue));
                    offset += sizeof(long);
                    break;
                case BucketItemPropertyType.Single:
                    Unsafe.WriteUnaligned(ref buffer[offset], Convert.ToSingle(propertyValue, CultureInfo.CurrentCulture));
                    offset += sizeof(float);
                    break;
                case BucketItemPropertyType.Double:
                    Unsafe.WriteUnaligned(ref buffer[offset], Convert.ToDouble(propertyValue, CultureInfo.CurrentCulture));
                    offset += sizeof(double);
                    break;
                case BucketItemPropertyType.TimeSpan:
                    var timeSpanTicks = propertyValue != null ? ((TimeSpan)propertyValue).Ticks : 0L;
                    Unsafe.WriteUnaligned(ref buffer[offset], timeSpanTicks);
                    offset += sizeof(long);
                    break;
                case BucketItemPropertyType.Guid:
                    var guid = propertyValue != null ? (Guid)propertyValue : Guid.Empty;
                    MemoryMarshal.Write(buffer.AsSpan(offset, 16), in guid);
                    offset += 16;
                    break;
                case BucketItemPropertyType.FixedSizeByteArray:
                    if (_itemTypeDefinition.FixedByteArrayLengths.TryGetValue(propertyName, out var length))
                    {
                        var bytes = propertyValue as byte[] ?? Array.Empty<byte>();
                        if (bytes.Length > length)
                        {
                            throw new Exception($"The byte[] property '{propertyName}' is too long.");
                        }
                        Array.Copy(bytes, 0, buffer, offset, bytes.Length);
                        offset += length;
                    }
                    else
                    {
                        throw new Exception($"The FixedSizeByteArray property '{propertyName}' must have a defined length.");
                    }
                    break;
                default:
                    throw new Exception($"Unsupported property type: {propertyType}");
            }
        }
    }

    private BucketItem DeserializeBytes(byte[] buffer, int offset = 0)
    {
        var obj = new BucketItem
        {
            Properties = new Dictionary<string, BucketItemPropertyValue>()
        };

        var stringsToLoad = new List<(string PropertyName, long Offset, int Length)>();

        foreach (var propDef in _itemTypeDefinition.Properties)
        {
            var propertyName = propDef.Key;
            var propertyType = propDef.Value;

            switch (propertyType)
            {
                case BucketItemPropertyType.Int32:
                    var intValue = Unsafe.ReadUnaligned<int>(ref buffer[offset]);
                    obj.Properties[propertyName] = new BucketItemPropertyValue
                    {
                        Value = intValue,
                        Type = propertyType
                    };
                    offset += sizeof(int);
                    break;
                case BucketItemPropertyType.Boolean:
                    var boolValue = Unsafe.ReadUnaligned<byte>(ref buffer[offset]) != 0;
                    obj.Properties[propertyName] = new BucketItemPropertyValue
                    {
                        Value = boolValue,
                        Type = propertyType
                    };
                    offset += sizeof(bool);
                    break;
                case BucketItemPropertyType.String:
                    var strOffset = Unsafe.ReadUnaligned<long>(ref buffer[offset]);
                    offset += sizeof(long);
                    var strLength = Unsafe.ReadUnaligned<int>(ref buffer[offset]);
                    offset += sizeof(int);

                    // Defer loading the string until after we have processed all properties
                    stringsToLoad.Add((propertyName, strOffset, strLength));
                    break;
                case BucketItemPropertyType.DateTime:
                    var dateTimeTicks = Unsafe.ReadUnaligned<long>(ref buffer[offset]);
                    obj.Properties[propertyName] = new BucketItemPropertyValue
                    {
                        Value = new DateTime(dateTimeTicks),
                        Type = propertyType
                    };
                    offset += sizeof(long);
                    break;
                case BucketItemPropertyType.Int64:
                    var longValue = Unsafe.ReadUnaligned<long>(ref buffer[offset]);
                    obj.Properties[propertyName] = new BucketItemPropertyValue
                    {
                        Value = longValue,
                        Type = propertyType
                    };
                    offset += sizeof(long);
                    break;
                case BucketItemPropertyType.Single:
                    var floatValue = Unsafe.ReadUnaligned<float>(ref buffer[offset]);
                    obj.Properties[propertyName] = new BucketItemPropertyValue
                    {
                        Value = floatValue,
                        Type = propertyType
                    };
                    offset += sizeof(float);
                    break;
                case BucketItemPropertyType.Double:
                    var doubleValue = Unsafe.ReadUnaligned<double>(ref buffer[offset]);
                    obj.Properties[propertyName] = new BucketItemPropertyValue
                    {
                        Value = doubleValue,
                        Type = propertyType
                    };
                    offset += sizeof(double);
                    break;
                case BucketItemPropertyType.TimeSpan:
                    var timeSpanTicks = Unsafe.ReadUnaligned<long>(ref buffer[offset]);
                    obj.Properties[propertyName] = new BucketItemPropertyValue
                    {
                        Value = new TimeSpan(timeSpanTicks),
                        Type = propertyType
                    };
                    offset += sizeof(long);
                    break;
                case BucketItemPropertyType.Guid:
                    var guidValue = MemoryMarshal.Read<Guid>(new ReadOnlySpan<byte>(buffer, offset, 16));
                    obj.Properties[propertyName] = new BucketItemPropertyValue
                    {
                        Value = guidValue,
                        Type = propertyType
                    };
                    offset += 16;
                    break;
                case BucketItemPropertyType.FixedSizeByteArray:
                    if (_itemTypeDefinition.FixedByteArrayLengths.TryGetValue(propertyName, out var length))
                    {
                        var bytes = new byte[length];
                        Array.Copy(buffer, offset, bytes, 0, length);
                        obj.Properties[propertyName] = new BucketItemPropertyValue
                        {
                            Value = bytes,
                            Type = propertyType
                        };
                        offset += length;
                    }
                    else
                    {
                        throw new Exception($"The FixedSizeByteArray property '{propertyName}' must have a defined length.");
                    }
                    break;
                default:
                    throw new Exception($"Unsupported property type: {propertyType}");
            }
        }

        // Now load the strings. Use parallel loading when multiple strings need fetching
        // to exploit concurrent cache reads across different cache pages.
        if (stringsToLoad.Count > 1)
        {
            var loadedStrings = new string[stringsToLoad.Count];
            Parallel.For(0, stringsToLoad.Count, i =>
            {
                loadedStrings[i] = StringRepository.LoadStringContent(
                    stringsToLoad[i].Offset,
                    stringsToLoad[i].Length);
            });
            for (var i = 0; i < stringsToLoad.Count; i++)
            {
                obj.Properties[stringsToLoad[i].PropertyName] = new BucketItemPropertyValue
                {
                    Value = loadedStrings[i],
                    Type = BucketItemPropertyType.String
                };
            }
        }
        else if (stringsToLoad.Count == 1)
        {
            var strInfo = stringsToLoad[0];
            var str = StringRepository.LoadStringContent(strInfo.Offset, strInfo.Length);
            obj.Properties[strInfo.PropertyName] = new BucketItemPropertyValue
            {
                Value = str,
                Type = BucketItemPropertyType.String
            };
        }

        return obj;
    }

    public void Add(params BucketItem[] objs)
    {
        // Provision space for the objects. This method is thread-safe.
        var indexToWrite = ProvisionWriteSpaceAndGetStartOffset(objs.Length);
        
        // Save the strings.
        var objWithStrings = SaveObjectStrings(objs);

        // Allocate buffer for the objects.
        var buffer = new byte[_itemSize * objs.Length];

        // Serialize objects.
        if (objs.Length >= Consts.Consts.ParallelSerializeThreshold)
            Parallel.For(0, objs.Length, i => SerializeBytes(objWithStrings[i], buffer, _itemSize * i));
        else
        {
            try
            {
                for (var i = 0; i < objs.Length; i++)
                    SerializeBytes(objWithStrings[i], buffer, _itemSize * i);
            }
            catch (Exception ex)
            {
                throw new AggregateException(ex);
            }
        }

        // Write binary data to disk.
        StructureFileAccess.WriteInFile(_itemSize * indexToWrite + CountMarkerSize, buffer);
        
        // Update statistics.
        Interlocked.Increment(ref BulkAppendCount);
        
        // Set the archived count as the provisioned count.
        SetArchivedAsProvisioned();
    }

    public BucketItem Read(int index)
    {
        if (index < 0 || index >= ArchivedItemsCount)
        {
            throw new ArgumentOutOfRangeException(nameof(index));
        }

        var result = StructureFileAccess.ReadWithBuffer(
            (long)_itemSize * index + CountMarkerSize,
            _itemSize,
            this,
            static (buffer, offset, self) => self.DeserializeBytes(buffer, offset));
        Interlocked.Increment(ref ReadCount);
        return result;
    }

    public BucketItem[] ReadBulk(int indexFrom, int take)
    {
        if (indexFrom < 0 || indexFrom + take > ArchivedItemsCount)
        {
            throw new ArgumentOutOfRangeException(nameof(indexFrom));
        }
        
        if (take == 0)
        {
            return [];
        }

        var result = StructureFileAccess.ReadWithBuffer(
            (long)_itemSize * indexFrom + CountMarkerSize,
            _itemSize * take,
            (Self: this, Take: take),
            static (buffer, baseOffset, state) =>
            {
                var items = new BucketItem[state.Take];
                if (state.Take >= Consts.Consts.ParallelSerializeThreshold)
                    Parallel.For(0, state.Take, i => items[i] = state.Self.DeserializeBytes(buffer, baseOffset + state.Self._itemSize * i));
                else
                {
                    try
                    {
                        for (var i = 0; i < state.Take; i++)
                            items[i] = state.Self.DeserializeBytes(buffer, baseOffset + state.Self._itemSize * i);
                    }
                    catch (Exception ex)
                    {
                        throw new AggregateException(ex);
                    }
                }

                return items;
            });
        Interlocked.Increment(ref ReadBulkCount);
        return result;
    }

    public async Task DeleteAsync()
    {
        await StructureFileAccess.DeleteAsync();
        await StringRepository.DeleteAsync();
    }

    public string OutputStatistics()
    {
        long spaceProvisionedItemsCount;
        lock (_expandLengthLock)
        {
            spaceProvisionedItemsCount = SpaceProvisionedItemsCount;
        }
        // ReSharper disable once InconsistentlySynchronizedField
        return $@"
Object repository with dynamic item type statistics:

* Space provisioned items count: {spaceProvisionedItemsCount}
* Archived items count: {ArchivedItemsCount}
* Consumed actual storage space: {_itemSize * spaceProvisionedItemsCount} bytes
* Single append events count: {SingleAppendCount}
* Bulk   append events count: {BulkAppendCount}
* Read      events count: {ReadCount}
* Read bulk events count: {ReadBulkCount}

Underlying structure file access service statistics:
{StructureFileAccess.OutputCacheReport().AppendTabsEachLineHead()}

Underlying string repository statistics:
{StringRepository.OutputStatistics().AppendTabsEachLineHead()}
";
    }

    public Task SyncAsync()
    {
        // You don't need to sync the string repository, because the string repository is always in sync with the structure file.
        return Task.CompletedTask;
    }

    public void Dispose()
    {
        StructureFileAccess.Dispose();
        StringRepository.Dispose();
    }

    public ValueTask DisposeAsync()
    {
        Dispose();
        return ValueTask.CompletedTask;
    }
}