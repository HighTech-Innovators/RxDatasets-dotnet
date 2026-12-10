namespace RxDatasets.Abstractions;

/// <summary>
/// A precondition on one change of a conditional
/// <see cref="IDatasetWriter{T}.PutOrDeleteMany(IAsyncEnumerable{ValueTuple{string, byte[], string, DateTimeOffset?, WriteCondition}}, CancellationToken)"/>.
/// The default is no condition.
/// </summary>
/// <param name="IfMatch">Write only if the stored entity has this etag (<c>DatasetHelper.ETag</c> of its bytes).</param>
/// <param name="IfNotExists">Put only if no entity with this name is stored.</param>
public readonly record struct WriteCondition(string? IfMatch = null, bool IfNotExists = false)
{
    public bool IsSet => !string.IsNullOrEmpty(IfMatch) || IfNotExists;
}

/// <summary>
/// A conditional write found a precondition that does not hold. Nothing of the write is stored.
/// </summary>
public class WriteConditionFailedException(IReadOnlyList<string> names)
    : Exception($"Precondition failed for {string.Join(", ", names)}")
{
    /// <summary>The entities whose precondition failed.</summary>
    public IReadOnlyList<string> Names { get; } = names;
}
