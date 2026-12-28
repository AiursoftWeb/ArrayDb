using System.Diagnostics.CodeAnalysis;
using System.Runtime.InteropServices;
using Microsoft.Win32.SafeHandles;

namespace Aiursoft.ArrayDb.FilePersists.Services;

public class FileAccessService : IDisposable
{
    public readonly string Path;
    public int SeekWriteCount;
    public int SeekReadCount;
    public int ExpandSizeCount;
    private long _currentSize;
    private readonly object _expandSizeLock = new();
    private readonly long _initialSizeIfNotExists;
    private readonly long _maxExpandStep;
    private SafeFileHandle _fileHandle;
    private bool _disposed;

    [ExcludeFromCodeCoverage]
    public void ResetAllStatistics()
    {
        SeekWriteCount = 0;
        SeekReadCount = 0;
        ExpandSizeCount = 0;
    }

    public string OutputStatistics()
    {
        lock (_expandSizeLock)
        {
            return $@"
File access service statistics:

* File path: {Path}
* Initial size if not exists (in MB): {_initialSizeIfNotExists / 1024 / 1024}
* Actual Seek write events count: {SeekWriteCount}
* Actual Seek read  events count: {SeekReadCount}
* Expand physical file size events count: {ExpandSizeCount}
* Current physical file size (in MB): {Volatile.Read(ref _currentSize) / 1024 / 1024}
";
        }
    }

    public FileAccessService(
        string path,
        long initialSizeIfNotExists,
        long maxExpandStep = Consts.Consts.MaxPhysicalFileExpandStep)
    {
        Path = path;
        _initialSizeIfNotExists = initialSizeIfNotExists;
        _maxExpandStep = Math.Max(maxExpandStep, 4096);
        if (!File.Exists(path))
        {
            using var fs = File.Create(path);
            fs.SetLength(initialSizeIfNotExists);
        }

        _fileHandle = File.OpenHandle(path, FileMode.Open, FileAccess.ReadWrite, GetFileShare(), FileOptions.RandomAccess);
        _currentSize = RandomAccess.GetLength(_fileHandle);
    }

    public void WriteInFile(long offset, byte[] data)
    {
        ExpandFileIfNeededThreadSafe(offset, data.Length);
        RandomAccess.Write(_fileHandle, data, offset);
        Interlocked.Increment(ref SeekWriteCount);
    }

    public void WriteInFile(long offset, ReadOnlySpan<byte> data)
    {
        ExpandFileIfNeededThreadSafe(offset, data.Length);
        RandomAccess.Write(_fileHandle, data, offset);
        Interlocked.Increment(ref SeekWriteCount);
    }

    public byte[] ReadInFile(long offset, int length)
    {
        ExpandFileIfNeededThreadSafe(offset, length);
        var buffer = new byte[length];
        var read = RandomAccess.Read(_fileHandle, buffer, offset);
        Interlocked.Increment(ref SeekReadCount);
        if (read != length)
        {
            throw new Exception("Failed to read the expected length of data");
        }

        return buffer;
    }

    public async Task DeleteAsync()
    {
        _fileHandle.Close();
        await Task.Run(() =>
        {
            lock (_expandSizeLock)
            {
                File.Delete(Path);
            }
        });
    }

    public void Dispose()
    {
        if (_disposed) return;
        _fileHandle.Close();
        _disposed = true;
    }

    private void ExpandFileIfNeededThreadSafe(long offset, int dataLength)
    {
        // For most cases, we don't need to expand the file
        // Make it true statement in if to make CPU branch prediction faster
        if (offset + dataLength <= Volatile.Read(ref _currentSize)) return;

        lock (_expandSizeLock)
        {
            var previousSize = Volatile.Read(ref _currentSize);
            var requiredSize = offset + dataLength;
            if (requiredSize > previousSize)
            {
                var minStep = Math.Max(_initialSizeIfNotExists, 4096);
                var sizeToAdjust = previousSize;
                while (requiredSize > sizeToAdjust)
                {
                    var step = Math.Max(Math.Min(sizeToAdjust, _maxExpandStep), minStep);
                    sizeToAdjust += step;
                }

                RandomAccess.SetLength(_fileHandle, sizeToAdjust);
                Volatile.Write(ref _currentSize, sizeToAdjust);
                Interlocked.Increment(ref ExpandSizeCount);
            }
        }
    }

    private static FileShare GetFileShare()
    {
        // If Windows, return FileShare.ReadWrite. If Linux, return FileShare.Read
        return RuntimeInformation.IsOSPlatform(OSPlatform.Windows) ? FileShare.ReadWrite : FileShare.Read;
    }
}
