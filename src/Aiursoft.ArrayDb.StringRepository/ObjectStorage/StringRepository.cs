using System.Buffers;
using System.Diagnostics.CodeAnalysis;
using System.Text;
using Aiursoft.ArrayDb.Consts;
using Aiursoft.ArrayDb.ObjectBucket.Abstractions.Models;
using Aiursoft.ArrayDb.ReadLruCache;

namespace Aiursoft.ArrayDb.StringRepository.ObjectStorage;

/// <summary>
/// StringRepository is a class designed to handle the storage and retrieval of string data within a specified file.
/// It manages the strings' offsets in the file and provides methods to save new strings and retrieve existing ones.
/// </summary>
public class StringRepository : IDisposable
{
    // Save the offset.
    public long FileEndOffset;
    private const int EndOffsetSize = sizeof(long);
    private readonly object _expandSizeLock = new();
    
    // Underlying storage
    private readonly CachedFileAccessService _fileAccess;
    
    // Statistics
    public int RequestWriteSpaceCount;
    public int LoadStringContentCount;
    public int BulkWriteStringsCount;
    
    [ExcludeFromCodeCoverage]
    public void ResetAllStatistics()
    {
        RequestWriteSpaceCount = 0;
        LoadStringContentCount = 0;
        BulkWriteStringsCount = 0;
    }
    
    public string OutputStatistics()
    {
        return $@"
String repository statistics:

* Logical file end offset (in MB): {FileEndOffset / 1024 / 1024}
* Request write space events count: {RequestWriteSpaceCount}
* Load string content events count: {LoadStringContentCount}
* Bulk write strings events count: {BulkWriteStringsCount}

Underlying cached file access service statistics:
{_fileAccess.OutputCacheReport().AppendTabsEachLineHead()}
";
    }

    /// <summary>
    /// StringRepository is a class designed to handle the storage and retrieval of string data within a specified file.
    /// It manages the strings' offsets in the file and provides methods to save new strings and retrieve existing ones.
    /// </summary>
    public StringRepository(
        string stringFilePath, 
        long initialUnderlyingFileSizeIfNotExists, 
        int cachePageSize, 
        int maxCachedPagesCount,
        int hotCacheItems)
    {
        _fileAccess = new(
            path: stringFilePath,
            initialUnderlyingFileSizeIfNotExists: initialUnderlyingFileSizeIfNotExists,
            cachePageSize: cachePageSize,
            maxCachedPagesCount: maxCachedPagesCount,
            hotCacheItems: hotCacheItems);
        FileEndOffset = GetStringFileEndOffset();
    }

    private long GetStringFileEndOffset()
    {
        var buffer = _fileAccess.ReadInFile(0, EndOffsetSize);
        var offSet = BitConverter.ToInt64(buffer, 0);
        // When initially the file is empty, we need to reserve the first 8 bytes for EndOffset
        return offSet <= EndOffsetSize ? EndOffsetSize : offSet;
    }
    
    private long RequestWriteSpaceAndGetStartOffset(int length)
    {
        long writeOffset;
        lock (_expandSizeLock)
        {
            writeOffset = FileEndOffset;
            var newEndOffset = writeOffset + length;
            Volatile.Write(ref FileEndOffset, newEndOffset);
            Span<byte> offsetBytes = stackalloc byte[sizeof(long)];
            BitConverter.TryWriteBytes(offsetBytes, newEndOffset);
            _fileAccess.WriteInFile(0, offsetBytes);
        }
        Interlocked.Increment(ref RequestWriteSpaceCount);
        return writeOffset;
    }

    /// <summary>
    /// BulkWriteStringContentAndGetOffsets method is used for writing multiple strings' content into a file and retrieving their offsets within the file.
    /// It writes the processed strings in parallel for improved performance and thread safety.
    ///
    /// This method is thread-safe. You can call it from multiple threads simultaneously.
    /// </summary>
    /// <param name="processedStrings">An array of byte arrays representing the processed strings to be written.</param>
    /// <returns>An array of SavedString objects containing the offsets and lengths of each processed string in the file.</returns>
    public PersistedString[] BulkWriteStringContentAndGetOffsets(byte[][] processedStrings) // Multi-thread safe
    {
        if (processedStrings.Length == 0)
        {
            return Array.Empty<PersistedString>();
        }

        var totalLength = 0;
        for (var i = 0; i < processedStrings.Length; i++)
        {
            totalLength += processedStrings[i].Length;
        }

        if (totalLength == 0)
        {
            var currentEnd = Volatile.Read(ref FileEndOffset);
            var emptyResult = new PersistedString[processedStrings.Length];
            for (var index = 0; index < processedStrings.Length; index++)
            {
                emptyResult[index] = new PersistedString { Offset = currentEnd, Length = 0 };
            }

            Interlocked.Increment(ref BulkWriteStringsCount);
            return emptyResult;
        }

        var rentedBuffer = ArrayPool<byte>.Shared.Rent(totalLength);
        try
        {
            var pos = 0;
            foreach (var s in processedStrings)
            {
                s.CopyTo(rentedBuffer, pos);
                pos += s.Length;
            }

            var writeOffset = RequestWriteSpaceAndGetStartOffset(totalLength);
            _fileAccess.WriteInFile(writeOffset, rentedBuffer.AsSpan(0, totalLength));
            var offset = writeOffset;
            var result = new PersistedString[processedStrings.Length];
            for (var index = 0; index < processedStrings.Length; index++)
            {
                result[index] = new PersistedString { Offset = offset, Length = processedStrings[index].Length };
                offset += processedStrings[index].Length;
            }

            Interlocked.Increment(ref BulkWriteStringsCount);
            return result;
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(rentedBuffer);
        }
    }

    /// <summary>
    /// LoadStringContent method is used for loading a string's content from a file based on its offset and length.
    /// It reads the string content from the file and returns it as a string.
    ///
    /// This method is thread-safe. You can call it from multiple threads simultaneously.
    /// </summary>
    /// <param name="offset">The offset of the string in the file.</param>
    /// <param name="length">The length of the string in bytes.</param>
    /// <returns>The string content of the specified offset and length.</returns>
    public string LoadStringContent(long offset, int length)
    {
        Interlocked.Increment(ref LoadStringContentCount);
        if (length == 0)
        {
            return string.Empty;
        }

        var stringBytes = _fileAccess.ReadInFile(offset, length);
        return Encoding.UTF8.GetString(stringBytes);
    }

    public async Task DeleteAsync()
    {
        await _fileAccess.DeleteAsync();
    }

    public void Dispose()
    {
        _fileAccess.Dispose();
    }
}