namespace RxDatasets.Abstractions;

public interface IDatasetWriter<T>
{
    record struct WriteResponse(ulong NewDatasetVersion, uint NumAddedEntities, uint NumUpdatedEntities, uint NumDeletedEntities);
    Task<WriteResponse> Delete(string name, string? trackingId, DateTimeOffset? slaTimestamp, CancellationToken ct = default);
    Task<WriteResponse> DeleteMany(IAsyncEnumerable<(string name, string? trackingId, DateTimeOffset? slaTimestamp)> names, CancellationToken ct = default);
    Task<WriteResponse> DeleteChildren(string ancestor, string? trackingId, DateTimeOffset? slaTimestamp, CancellationToken ct = default);
    Task<WriteResponse> Put(string name, byte[] entityBytes, string? trackingId, DateTimeOffset? slaTimestamp, CancellationToken ct = default);
    /// <summary>
    /// Puts the entities and deletes every entity of the dataset that is not in the stream. These implicit deletes
    /// carry the earliest <c>slaTimestamp</c> of the stream and the tracking id of that same write. Writes without an
    /// SLA count as least urgent; if none has one, the deletes have no SLA and the first tracking id that is set.
    /// </summary>
    Task<WriteResponse> PutAll(IAsyncEnumerable<(string name, byte[] entityBytes, string? trackingId, DateTimeOffset? slaTimestamp)> entities, CancellationToken ct = default);
    Task<WriteResponse> PutMany(IAsyncEnumerable<(string name, byte[] entityBytes, string? trackingId, DateTimeOffset? slaTimestamp)> entities, CancellationToken ct = default);
    /// <summary>
    /// Puts the entities and, for each parent in the stream, deletes its children that are not in the stream. A
    /// parent's implicit deletes carry the earliest <c>slaTimestamp</c> of the stream's writes under that parent and
    /// the tracking id of that same write. Writes without an SLA count as least urgent; if none under the parent has
    /// one, the deletes have no SLA and the first tracking id under that parent that is set.
    /// </summary>
    Task<WriteResponse> PutAllChildren(IAsyncEnumerable<(string name, byte[] entityBytes, string? trackingId, DateTimeOffset? slaTimestamp)> entities, CancellationToken ct = default);
    /// <summary>
    /// Performs a mix of put and delete operations in a single transactional delta. If <c>entityBytes</c> is null the item is treated as a delete.
    /// Deleting a non-existent (or already deleted) entity is ignored.
    /// Puts that don't change bytes are ignored (like <see cref="PutMany"/> logic).
    /// No implicit deletes are performed (unlike <see cref="PutAll"/> / <see cref="PutAllChildren"/>).
    /// </summary>
    Task<WriteResponse> PutOrDeleteMany(IAsyncEnumerable<(string name, byte[]? entityBytes, string? trackingId, DateTimeOffset? slaTimestamp)> changes, CancellationToken ct = default);

    /// <summary>
    /// <see cref="PutOrDeleteMany(IAsyncEnumerable{ValueTuple{string, byte[], string, DateTimeOffset?}}, CancellationToken)"/>
    /// where each change may carry a <see cref="WriteCondition"/>, checked atomically with the write (optimistic concurrency).
    /// A change that is a no-op (a put of the stored bytes, a delete of an absent entity) passes whatever its condition,
    /// so a retried write succeeds. Otherwise <c>IfMatch</c> needs a stored entity with that etag and <c>IfNotExists</c>
    /// needs no stored entity. Any failed condition throws <see cref="WriteConditionFailedException"/> and nothing is written.
    /// </summary>
    /// <exception cref="ArgumentException">A change sets both conditions, a delete sets <c>IfNotExists</c>, or a name with a
    /// condition appears more than once.</exception>
    /// <exception cref="NotSupportedException">This writer has no conditional writes and a change sets a condition.</exception>
    Task<WriteResponse> PutOrDeleteMany(IAsyncEnumerable<(string name, byte[]? entityBytes, string? trackingId, DateTimeOffset? slaTimestamp, WriteCondition condition)> changes, CancellationToken ct = default)
        => PutOrDeleteMany(changes.Select(c => c.condition.IsSet
            ? throw new NotSupportedException($"{GetType().Name} does not support conditional writes")
            : (c.name, c.entityBytes, c.trackingId, c.slaTimestamp)), ct);

    [Obsolete("Use Delete(name, trackingId, slaTimestamp, ct) instead.")]
    Task<WriteResponse> Delete(string name, CancellationToken ct = default)
        => Delete(name, null, null, ct);

    [Obsolete("Use DeleteChildren(ancestor, trackingId, slaTimestamp, ct) instead.")]
    Task<WriteResponse> DeleteChildren(string ancestor, CancellationToken ct = default)
        => DeleteChildren(ancestor, null, null, ct);

    [Obsolete("Use Put(name, entityBytes, trackingId, slaTimestamp, ct) instead.")]
    Task<WriteResponse> Put(string name, byte[] entityBytes, CancellationToken ct = default)
        => Put(name, entityBytes, null, null, ct);

    [Obsolete("Use DeleteMany with (name, trackingId, slaTimestamp) tuples instead.")]
    Task<WriteResponse> DeleteMany(IAsyncEnumerable<string> names, CancellationToken ct = default)
        => DeleteMany(names.Select(n => (n, (string?)null, (DateTimeOffset?)null)), ct);

    [Obsolete("Use PutAll with (name, entityBytes, trackingId, slaTimestamp) tuples instead.")]
    Task<WriteResponse> PutAll(IAsyncEnumerable<(string name, byte[] entityBytes)> entities, CancellationToken ct = default)
        => PutAll(entities.Select(e => (e.name, e.entityBytes, (string?)null, (DateTimeOffset?)null)), ct);

    [Obsolete("Use PutMany with (name, entityBytes, trackingId, slaTimestamp) tuples instead.")]
    Task<WriteResponse> PutMany(IAsyncEnumerable<(string name, byte[] entityBytes)> entities, CancellationToken ct = default)
        => PutMany(entities.Select(e => (e.name, e.entityBytes, (string?)null, (DateTimeOffset?)null)), ct);

    [Obsolete("Use PutAllChildren with (name, entityBytes, trackingId, slaTimestamp) tuples instead.")]
    Task<WriteResponse> PutAllChildren(IAsyncEnumerable<(string name, byte[] entityBytes)> entities, CancellationToken ct = default)
        => PutAllChildren(entities.Select(e => (e.name, e.entityBytes, (string?)null, (DateTimeOffset?)null)), ct);

    [Obsolete("Use PutOrDeleteMany with (name, entityBytes, trackingId, slaTimestamp) tuples instead.")]
    Task<WriteResponse> PutOrDeleteMany(IAsyncEnumerable<(string name, byte[]? entityBytes)> changes, CancellationToken ct = default)
        => PutOrDeleteMany(changes.Select(e => (e.name, e.entityBytes, (string?)null, (DateTimeOffset?)null)), ct);
}
