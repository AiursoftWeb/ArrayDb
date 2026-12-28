using System.Diagnostics.CodeAnalysis;
using System.Linq.Expressions;
using System.Reflection;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using System.Text;
using Aiursoft.ArrayDb.ObjectBucket.Abstractions.Attributes;
using Aiursoft.ArrayDb.ObjectBucket.Abstractions.Models;

namespace Aiursoft.ArrayDb.ObjectBucket;

internal static class CompiledObjectCodecHelpers
{
    internal static readonly MethodInfo EncodeUtf8Method = ((Func<string?, byte[]>)EncodeUtf8).Method;
    internal static readonly MethodInfo WriteInt32Method = ((Action<byte[], int, int>)WriteInt32).Method;
    internal static readonly MethodInfo WriteBooleanMethod = ((Action<byte[], int, bool>)WriteBoolean).Method;
    internal static readonly MethodInfo WritePersistedStringMethod = ((Action<byte[], int, PersistedString[], int>)WritePersistedString).Method;
    internal static readonly MethodInfo WriteDateTimeMethod = ((Action<byte[], int, DateTime>)WriteDateTime).Method;
    internal static readonly MethodInfo WriteInt64Method = ((Action<byte[], int, long>)WriteInt64).Method;
    internal static readonly MethodInfo WriteSingleMethod = ((Action<byte[], int, float>)WriteSingle).Method;
    internal static readonly MethodInfo WriteDoubleMethod = ((Action<byte[], int, double>)WriteDouble).Method;
    internal static readonly MethodInfo WriteTimeSpanMethod = ((Action<byte[], int, TimeSpan>)WriteTimeSpan).Method;
    internal static readonly MethodInfo WriteGuidMethod = ((Action<byte[], int, Guid>)WriteGuid).Method;
    internal static readonly MethodInfo WriteFixedBytesMethod = ((Action<byte[], int, byte[]?, int, string>)WriteFixedBytes).Method;

    internal static readonly MethodInfo ReadInt32Method = ((Func<byte[], int, int>)ReadInt32).Method;
    internal static readonly MethodInfo ReadBooleanMethod = ((Func<byte[], int, bool>)ReadBoolean).Method;
    internal static readonly MethodInfo ReadStringMethod = ((Func<byte[], int, StringRepository.ObjectStorage.StringRepository, string>)ReadString).Method;
    internal static readonly MethodInfo ReadDateTimeMethod = ((Func<byte[], int, DateTime>)ReadDateTime).Method;
    internal static readonly MethodInfo ReadInt64Method = ((Func<byte[], int, long>)ReadInt64).Method;
    internal static readonly MethodInfo ReadSingleMethod = ((Func<byte[], int, float>)ReadSingle).Method;
    internal static readonly MethodInfo ReadDoubleMethod = ((Func<byte[], int, double>)ReadDouble).Method;
    internal static readonly MethodInfo ReadTimeSpanMethod = ((Func<byte[], int, TimeSpan>)ReadTimeSpan).Method;
    internal static readonly MethodInfo ReadGuidMethod = ((Func<byte[], int, Guid>)ReadGuid).Method;
    internal static readonly MethodInfo ReadFixedBytesMethod = ((Func<byte[], int, int, byte[]>)ReadFixedBytes).Method;

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static byte[] EncodeUtf8(string? value)
    {
        return string.IsNullOrEmpty(value) ? Array.Empty<byte>() : Encoding.UTF8.GetBytes(value);
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static void WriteInt32(byte[] buffer, int offset, int value)
    {
        Unsafe.WriteUnaligned(ref buffer[offset], value);
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static void WriteBoolean(byte[] buffer, int offset, bool value)
    {
        Unsafe.WriteUnaligned(ref buffer[offset], value ? (byte)1 : (byte)0);
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static void WritePersistedString(byte[] buffer, int offset, PersistedString[] persistedStrings, int stringIndex)
    {
        var savedString = persistedStrings[stringIndex];
        Unsafe.WriteUnaligned(ref buffer[offset], savedString.Offset);
        Unsafe.WriteUnaligned(ref buffer[offset + sizeof(long)], savedString.Length);
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static void WriteDateTime(byte[] buffer, int offset, DateTime value)
    {
        Unsafe.WriteUnaligned(ref buffer[offset], value.Ticks);
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static void WriteInt64(byte[] buffer, int offset, long value)
    {
        Unsafe.WriteUnaligned(ref buffer[offset], value);
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static void WriteSingle(byte[] buffer, int offset, float value)
    {
        Unsafe.WriteUnaligned(ref buffer[offset], value);
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static void WriteDouble(byte[] buffer, int offset, double value)
    {
        Unsafe.WriteUnaligned(ref buffer[offset], value);
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static void WriteTimeSpan(byte[] buffer, int offset, TimeSpan value)
    {
        Unsafe.WriteUnaligned(ref buffer[offset], value.Ticks);
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static void WriteGuid(byte[] buffer, int offset, Guid value)
    {
        MemoryMarshal.Write(buffer.AsSpan(offset, 16), in value);
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static void WriteFixedBytes(byte[] buffer, int offset, byte[]? value, int declaredLength, string propertyName)
    {
        if (value == null || value.Length == 0)
        {
            buffer.AsSpan(offset, declaredLength).Clear();
            return;
        }

        if (value.Length > declaredLength)
        {
            throw new Exception($"The byte[] property '{propertyName}' is too long.");
        }

        Buffer.BlockCopy(value, 0, buffer, offset, value.Length);
        if (value.Length < declaredLength)
        {
            buffer.AsSpan(offset + value.Length, declaredLength - value.Length).Clear();
        }
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static int ReadInt32(byte[] buffer, int offset)
    {
        return Unsafe.ReadUnaligned<int>(ref buffer[offset]);
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static bool ReadBoolean(byte[] buffer, int offset)
    {
        return Unsafe.ReadUnaligned<byte>(ref buffer[offset]) != 0;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static string ReadString(
        byte[] buffer,
        int offset,
        StringRepository.ObjectStorage.StringRepository stringRepository)
    {
        var strOffset = Unsafe.ReadUnaligned<long>(ref buffer[offset]);
        var strLength = Unsafe.ReadUnaligned<int>(ref buffer[offset + sizeof(long)]);
        return strLength == 0 ? string.Empty : stringRepository.LoadStringContent(strOffset, strLength);
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static DateTime ReadDateTime(byte[] buffer, int offset)
    {
        return new DateTime(Unsafe.ReadUnaligned<long>(ref buffer[offset]));
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static long ReadInt64(byte[] buffer, int offset)
    {
        return Unsafe.ReadUnaligned<long>(ref buffer[offset]);
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static float ReadSingle(byte[] buffer, int offset)
    {
        return Unsafe.ReadUnaligned<float>(ref buffer[offset]);
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static double ReadDouble(byte[] buffer, int offset)
    {
        return Unsafe.ReadUnaligned<double>(ref buffer[offset]);
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static TimeSpan ReadTimeSpan(byte[] buffer, int offset)
    {
        return new TimeSpan(Unsafe.ReadUnaligned<long>(ref buffer[offset]));
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static Guid ReadGuid(byte[] buffer, int offset)
    {
        return MemoryMarshal.Read<Guid>(new ReadOnlySpan<byte>(buffer, offset, 16));
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static byte[] ReadFixedBytes(byte[] buffer, int offset, int declaredLength)
    {
        var bytes = new byte[declaredLength];
        Buffer.BlockCopy(buffer, offset, bytes, 0, declaredLength);
        return bytes;
    }
}

internal sealed class CompiledObjectCodec<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicParameterlessConstructor)] T>
    where T : new()
{
    public BucketItemTypeDefinition TypeDefinition { get; }
    public int ItemSize { get; }
    public int StringPropertyCount { get; }
    public Action<T, byte[][], int>? ExtractStrings { get; }
    public Action<T, byte[], int, PersistedString[], int> Serialize { get; }
    public Func<byte[], int, StringRepository.ObjectStorage.StringRepository, T> Deserialize { get; }

    private CompiledObjectCodec(
        BucketItemTypeDefinition typeDefinition,
        int itemSize,
        int stringPropertyCount,
        Action<T, byte[][], int>? extractStrings,
        Action<T, byte[], int, PersistedString[], int> serialize,
        Func<byte[], int, StringRepository.ObjectStorage.StringRepository, T> deserialize)
    {
        TypeDefinition = typeDefinition;
        ItemSize = itemSize;
        StringPropertyCount = stringPropertyCount;
        ExtractStrings = extractStrings;
        Serialize = serialize;
        Deserialize = deserialize;
    }

    public static CompiledObjectCodec<T> Build(PropertyInfo[] persistedProperties)
    {
        var properties = new Dictionary<string, BucketItemPropertyType>(persistedProperties.Length);
        var fixedByteArrayLengths = new Dictionary<string, int>();

        var objParam = Expression.Parameter(typeof(T), "obj");
        var encodedStringsParam = Expression.Parameter(typeof(byte[][]), "encodedStrings");
        var baseStringIndexParam = Expression.Parameter(typeof(int), "baseStringIndex");
        var bufferParam = Expression.Parameter(typeof(byte[]), "buffer");
        var baseOffsetParam = Expression.Parameter(typeof(int), "baseOffset");
        var persistedStringsParam = Expression.Parameter(typeof(PersistedString[]), "persistedStrings");
        var stringRepoParam = Expression.Parameter(typeof(StringRepository.ObjectStorage.StringRepository), "stringRepo");
        var resultVar = Expression.Variable(typeof(T), "result");

        var extractExpressions = new List<Expression>();
        var serializeExpressions = new List<Expression>();
        var deserializeExpressions = new List<Expression>
        {
            Expression.Assign(resultVar, Expression.New(typeof(T)))
        };

        var fieldOffset = 0;
        var stringIndex = 0;

        foreach (var prop in persistedProperties)
        {
            var getter = prop.GetGetMethod(nonPublic: true)
                ?? throw new InvalidOperationException($"Property '{prop.Name}' on '{typeof(T).Name}' must have a getter.");
            var setter = prop.GetSetMethod(nonPublic: true)
                ?? throw new InvalidOperationException($"Property '{prop.Name}' on '{typeof(T).Name}' must have a setter.");

            var offsetExpr = fieldOffset == 0
                ? (Expression)baseOffsetParam
                : Expression.Add(baseOffsetParam, Expression.Constant(fieldOffset));

            var getValueExpr = Expression.Call(objParam, getter);

            BucketItemPropertyType propertyType;
            switch (Type.GetTypeCode(prop.PropertyType))
            {
                case TypeCode.Int32:
                {
                    propertyType = BucketItemPropertyType.Int32;
                    var writeVal = prop.PropertyType == typeof(int)
                        ? (Expression)getValueExpr
                        : Expression.Convert(getValueExpr, typeof(int));
                    serializeExpressions.Add(Expression.Call(
                        CompiledObjectCodecHelpers.WriteInt32Method,
                        bufferParam,
                        offsetExpr,
                        writeVal));

                    var readCall = Expression.Call(CompiledObjectCodecHelpers.ReadInt32Method, bufferParam, offsetExpr);
                    var assignVal = prop.PropertyType == typeof(int)
                        ? (Expression)readCall
                        : Expression.Convert(readCall, prop.PropertyType);
                    deserializeExpressions.Add(Expression.Call(resultVar, setter, assignVal));
                    fieldOffset += sizeof(int);
                    break;
                }
                case TypeCode.Boolean:
                {
                    propertyType = BucketItemPropertyType.Boolean;
                    serializeExpressions.Add(Expression.Call(
                        CompiledObjectCodecHelpers.WriteBooleanMethod,
                        bufferParam,
                        offsetExpr,
                        getValueExpr));
                    deserializeExpressions.Add(Expression.Call(
                        resultVar,
                        setter,
                        Expression.Call(CompiledObjectCodecHelpers.ReadBooleanMethod, bufferParam, offsetExpr)));
                    fieldOffset += sizeof(bool);
                    break;
                }
                case TypeCode.String:
                {
                    propertyType = BucketItemPropertyType.String;
                    var stringIndexExpr = stringIndex == 0
                        ? (Expression)baseStringIndexParam
                        : Expression.Add(baseStringIndexParam, Expression.Constant(stringIndex));

                    extractExpressions.Add(Expression.Assign(
                        Expression.ArrayAccess(encodedStringsParam, stringIndexExpr),
                        Expression.Call(CompiledObjectCodecHelpers.EncodeUtf8Method, getValueExpr)));

                    serializeExpressions.Add(Expression.Call(
                        CompiledObjectCodecHelpers.WritePersistedStringMethod,
                        bufferParam,
                        offsetExpr,
                        persistedStringsParam,
                        stringIndexExpr));

                    deserializeExpressions.Add(Expression.Call(
                        resultVar,
                        setter,
                        Expression.Call(
                            CompiledObjectCodecHelpers.ReadStringMethod,
                            bufferParam,
                            offsetExpr,
                            stringRepoParam)));

                    fieldOffset += sizeof(long) + sizeof(int);
                    stringIndex++;
                    break;
                }
                case TypeCode.DateTime:
                {
                    propertyType = BucketItemPropertyType.DateTime;
                    serializeExpressions.Add(Expression.Call(
                        CompiledObjectCodecHelpers.WriteDateTimeMethod,
                        bufferParam,
                        offsetExpr,
                        getValueExpr));
                    deserializeExpressions.Add(Expression.Call(
                        resultVar,
                        setter,
                        Expression.Call(CompiledObjectCodecHelpers.ReadDateTimeMethod, bufferParam, offsetExpr)));
                    fieldOffset += sizeof(long);
                    break;
                }
                case TypeCode.Int64:
                {
                    propertyType = BucketItemPropertyType.Int64;
                    var writeVal = prop.PropertyType == typeof(long)
                        ? (Expression)getValueExpr
                        : Expression.Convert(getValueExpr, typeof(long));
                    serializeExpressions.Add(Expression.Call(
                        CompiledObjectCodecHelpers.WriteInt64Method,
                        bufferParam,
                        offsetExpr,
                        writeVal));

                    var readCall = Expression.Call(CompiledObjectCodecHelpers.ReadInt64Method, bufferParam, offsetExpr);
                    var assignVal = prop.PropertyType == typeof(long)
                        ? (Expression)readCall
                        : Expression.Convert(readCall, prop.PropertyType);
                    deserializeExpressions.Add(Expression.Call(resultVar, setter, assignVal));
                    fieldOffset += sizeof(long);
                    break;
                }
                case TypeCode.Single:
                {
                    propertyType = BucketItemPropertyType.Single;
                    serializeExpressions.Add(Expression.Call(
                        CompiledObjectCodecHelpers.WriteSingleMethod,
                        bufferParam,
                        offsetExpr,
                        getValueExpr));
                    deserializeExpressions.Add(Expression.Call(
                        resultVar,
                        setter,
                        Expression.Call(CompiledObjectCodecHelpers.ReadSingleMethod, bufferParam, offsetExpr)));
                    fieldOffset += sizeof(float);
                    break;
                }
                case TypeCode.Double:
                {
                    propertyType = BucketItemPropertyType.Double;
                    serializeExpressions.Add(Expression.Call(
                        CompiledObjectCodecHelpers.WriteDoubleMethod,
                        bufferParam,
                        offsetExpr,
                        getValueExpr));
                    deserializeExpressions.Add(Expression.Call(
                        resultVar,
                        setter,
                        Expression.Call(CompiledObjectCodecHelpers.ReadDoubleMethod, bufferParam, offsetExpr)));
                    fieldOffset += sizeof(double);
                    break;
                }
                default:
                    if (prop.PropertyType == typeof(TimeSpan))
                    {
                        propertyType = BucketItemPropertyType.TimeSpan;
                        serializeExpressions.Add(Expression.Call(
                            CompiledObjectCodecHelpers.WriteTimeSpanMethod,
                            bufferParam,
                            offsetExpr,
                            getValueExpr));
                        deserializeExpressions.Add(Expression.Call(
                            resultVar,
                            setter,
                            Expression.Call(CompiledObjectCodecHelpers.ReadTimeSpanMethod, bufferParam, offsetExpr)));
                        fieldOffset += sizeof(long);
                    }
                    else if (prop.PropertyType == typeof(Guid))
                    {
                        propertyType = BucketItemPropertyType.Guid;
                        serializeExpressions.Add(Expression.Call(
                            CompiledObjectCodecHelpers.WriteGuidMethod,
                            bufferParam,
                            offsetExpr,
                            getValueExpr));
                        deserializeExpressions.Add(Expression.Call(
                            resultVar,
                            setter,
                            Expression.Call(CompiledObjectCodecHelpers.ReadGuidMethod, bufferParam, offsetExpr)));
                        fieldOffset += 16;
                    }
                    else if (prop.PropertyType == typeof(byte[]))
                    {
                        propertyType = BucketItemPropertyType.FixedSizeByteArray;

                        var lengthAttribute = prop.GetCustomAttribute<FixedLengthStringAttribute>();
                        if (lengthAttribute == null)
                        {
                            throw new Exception(
                                $"The byte[] property '{prop.Name}' must have a FixedLengthStringAttribute.");
                        }

                        var declaredLength = lengthAttribute.BytesLength;
                        fixedByteArrayLengths[prop.Name] = declaredLength;

                        serializeExpressions.Add(Expression.Call(
                            CompiledObjectCodecHelpers.WriteFixedBytesMethod,
                            bufferParam,
                            offsetExpr,
                            getValueExpr,
                            Expression.Constant(declaredLength),
                            Expression.Constant(prop.Name)));
                        deserializeExpressions.Add(Expression.Call(
                            resultVar,
                            setter,
                            Expression.Call(
                                CompiledObjectCodecHelpers.ReadFixedBytesMethod,
                                bufferParam,
                                offsetExpr,
                                Expression.Constant(declaredLength))));
                        fieldOffset += declaredLength;
                    }
                    else
                    {
                        throw new Exception($"Unsupported property type: {prop.PropertyType}");
                    }

                    break;
            }

            properties[prop.Name] = propertyType;
        }

        deserializeExpressions.Add(resultVar);

        Action<T, byte[][], int>? extractStrings = null;
        if (extractExpressions.Count > 0)
        {
            extractStrings = Expression.Lambda<Action<T, byte[][], int>>(
                Expression.Block(extractExpressions),
                objParam,
                encodedStringsParam,
                baseStringIndexParam).Compile();
        }

        var serializeBody = serializeExpressions.Count > 0
            ? (Expression)Expression.Block(serializeExpressions)
            : Expression.Empty();
        var serialize = Expression.Lambda<Action<T, byte[], int, PersistedString[], int>>(
            serializeBody,
            objParam,
            bufferParam,
            baseOffsetParam,
            persistedStringsParam,
            baseStringIndexParam).Compile();

        var deserialize = Expression.Lambda<Func<byte[], int, StringRepository.ObjectStorage.StringRepository, T>>(
            Expression.Block([resultVar], deserializeExpressions),
            bufferParam,
            baseOffsetParam,
            stringRepoParam).Compile();

        return new CompiledObjectCodec<T>(
            new BucketItemTypeDefinition
            {
                Properties = properties,
                FixedByteArrayLengths = fixedByteArrayLengths
            },
            fieldOffset,
            stringIndex,
            extractStrings,
            serialize,
            deserialize);
    }
}
