using System.Collections.Immutable;
using FluentAssertions;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using Moq;
using RxDatasets.Abstractions;
using RxDatasets.Configs;
using RxDatasets.GenericNotifierLogic;
using RxDatasets.Models;
using RxDatasets.StorageProviders;
using RxDatasets.TestImplementations.InMemoryProvider;

namespace RxDatasets.StorageTests.SpecTests.UsingInMemoryTests;

public class ConditionalWriteTests
{
    private static readonly byte[] A = "A"u8.ToArray(), B = "BB"u8.ToArray(), C = "CCC"u8.ToArray();
    private static readonly WriteCondition None = default;

    private static async Task<DatasetWriter<object>> SetupAsync(bool enableCoalescing)
    {
        var storageConfig = Options.Create(new StorageConfig());
        var storage = new LowLevelInMemoryStorage<object>(Mock.Of<ILogger<LowLevelInMemoryStorage<object>>>());
        INotificationsHub<object> hub = new NotificationsHubSync<object>();
        var storageProvider = new ObjectStorageProvider<object>(Mock.Of<ILogger<ObjectStorageProvider<object>>>(), storageConfig,
            storage, hub, new ObjectStorageReader<object>(Mock.Of<ILogger<ObjectStorageReader<object>>>(), storageConfig, storage),
            false);
        var writer = new DatasetWriter<object>(hub, Mock.Of<ILogger<DatasetWriter<object>>>(), storageProvider,
            Options.Create(new WriterConfig { EnableWriteCoalescing = enableCoalescing }), false);
        await storageProvider.StartAsync(CancellationToken.None);
        return writer;
    }

    private static Task<IDatasetWriter<object>.WriteResponse> Write(IDatasetWriter<object> writer,
        params (string name, byte[]? entityBytes, WriteCondition condition)[] changes) =>
        writer.PutOrDeleteMany(changes.Select(c => (c.name, c.entityBytes, (string?)null, (DateTimeOffset?)null, c.condition))
            .ToAsyncEnumerable());

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task IfMatch_WritesOnlyWhenTheEtagIsCurrent(bool coalescing)
    {
        var writer = await SetupAsync(coalescing);
        await writer.Put("foo", A, null, null);

        (await Write(writer, ("foo", B, new WriteCondition(IfMatch: DatasetHelper.ETag(A)))))
            .NumUpdatedEntities.Should().Be(1);

        // Stale etag: nothing is written, also not the unconditional entry
        var stale = () => Write(writer, ("foo", C, new WriteCondition(IfMatch: DatasetHelper.ETag(A))), ("bar", A, None));
        (await stale.Should().ThrowAsync<WriteConditionFailedException>()).Which.Names.Should().Equal("foo");
        (await writer.Put("foo", B, null, null)).NumUpdatedEntities.Should().Be(0, "foo is still B");
        (await writer.Put("bar", A, null, null)).NumAddedEntities.Should().Be(1, "bar was not written");

        // A put with if_match finds no stored entity
        var missing = () => Write(writer, ("baz", A, new WriteCondition(IfMatch: DatasetHelper.ETag(A))));
        await missing.Should().ThrowAsync<WriteConditionFailedException>();
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task NoOpPassesWhateverTheCondition_SoARetrySucceeds(bool coalescing)
    {
        var writer = await SetupAsync(coalescing);
        await writer.Put("foo", A, null, null);
        await Write(writer, ("foo", B, new WriteCondition(IfMatch: DatasetHelper.ETag(A))));

        // The retry of the write above, after a timeout: its etag is stale now, but the put is a no-op
        (await Write(writer, ("foo", B, new WriteCondition(IfMatch: DatasetHelper.ETag(A)))))
            .NumUpdatedEntities.Should().Be(0);
        (await Write(writer, ("foo", B, new WriteCondition(IfNotExists: true)))).NumUpdatedEntities.Should().Be(0);
        (await Write(writer, ("gone", null, new WriteCondition(IfMatch: "whatever")))).NumDeletedEntities.Should().Be(0);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task IfNotExists_CreatesOnlyAnAbsentEntity(bool coalescing)
    {
        var writer = await SetupAsync(coalescing);

        (await Write(writer, ("foo", A, new WriteCondition(IfNotExists: true)))).NumAddedEntities.Should().Be(1);

        var exists = () => Write(writer, ("foo", B, new WriteCondition(IfNotExists: true)));
        await exists.Should().ThrowAsync<WriteConditionFailedException>();
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task DeleteWithIfMatch(bool coalescing)
    {
        var writer = await SetupAsync(coalescing);
        await writer.Put("foo", A, null, null);

        var stale = () => Write(writer, ("foo", null, new WriteCondition(IfMatch: DatasetHelper.ETag(B))));
        await stale.Should().ThrowAsync<WriteConditionFailedException>();

        (await Write(writer, ("foo", null, new WriteCondition(IfMatch: DatasetHelper.ETag(A)))))
            .NumDeletedEntities.Should().Be(1);
    }

    [Fact]
    public async Task InvalidConditionsAreRejected()
    {
        var writer = await SetupAsync(true);

        var both = () => Write(writer, ("foo", A, new WriteCondition("x", IfNotExists: true)));
        await both.Should().ThrowAsync<ArgumentException>();
        var deleteIfNotExists = () => Write(writer, ("foo", null, new WriteCondition(IfNotExists: true)));
        await deleteIfNotExists.Should().ThrowAsync<ArgumentException>();
        var repeated = () => Write(writer, ("foo", A, new WriteCondition(IfNotExists: true)), ("foo", B, None));
        await repeated.Should().ThrowAsync<ArgumentException>();
    }

    [Fact]
    public void InOneBatch_TheSecondWriteWithTheSameEtagFails_AndTheFirstIsKept()
    {
        var index = ImmutableDatasetState.FromEntities(
            ImmutableDictionary<string, ImmutableSnapshotEntity>.Empty.Add("foo",
                new ImmutableSnapshotEntity(Version: 1, Position: 0, Length: A.Length, Crc32: DatasetHelper.ComputeCrc32(A))),
            snapshotVersion: 0, latestVersion: 1);
        var etagA = new WriteCondition(IfMatch: DatasetHelper.ETag(A));
        var intents = new List<DatasetWriter<object>.WriteIntent>
        {
            new() { Operations = [("foo", B, null, null)], Conditions = [etagA], Completion = new() },
            new() { Operations = [("foo", C, null, null), ("bar", A, null, null)], Conditions = [etagA, None], Completion = new() }
        };

        var (merged, _, errors) = DatasetWriter<object>.MergeIntents(intents, index, new AliasStaging(index, [], ""));

        errors[0].Should().BeNull();
        errors[1].Should().BeOfType<WriteConditionFailedException>();
        merged.Should().ContainSingle().Which.Entity.Should().Equal(B);
    }
}
