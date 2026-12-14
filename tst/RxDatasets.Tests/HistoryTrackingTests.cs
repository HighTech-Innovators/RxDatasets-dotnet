using System.Text;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using RxDatasets.Configs;
using RxDatasets.GenericNotifierLogic;
using RxDatasets.StorageProviders;

namespace RxDatasets.Tests;

/// <summary>
/// The history returns, per change, the tracking id and SLA timestamp its write passed (VLOW-41).
/// </summary>
public class HistoryTrackingTests : IDisposable
{
    private const string Item = "t/T/items/I1/values";
    private static readonly DateTimeOffset Sla = new(2026, 10, 27, 12, 0, 0, TimeSpan.Zero);

    private readonly NotificationsHubSync<object> _hub = new();
    private readonly InMemoryStorageProvider<object> _storage;

    public HistoryTrackingTests()
    {
        _storage = new InMemoryStorageProvider<object>(NullLogger<InMemoryStorageProvider<object>>.Instance, _hub);
    }

    public void Dispose() => _hub.Dispose();

    /// <summary>
    /// Version 1 new with "A", the same bytes again with "B" (no version), version 2 changed with "C", and unless
    /// <paramref name="delete"/> is false version 3 deleted with "D".
    /// </summary>
    private async Task<DatasetReaderWriter<object>> WriteTrackedChanges(bool delete = true)
    {
        var readerWriter = new DatasetReaderWriter<object>(
            _hub, NullLogger<DatasetWriter<object>>.Instance, _storage, Options.Create(new WriterConfig()));
        await _hub.Notify(new Notifications.StorageProviderReadinessNotifcation(ServiceStatus.Ready));
        await readerWriter.Put(Item, Encoding.UTF8.GetBytes("one"), "A", Sla);
        await readerWriter.Put(Item, Encoding.UTF8.GetBytes("one"), "B", null);
        await readerWriter.Put(Item, Encoding.UTF8.GetBytes("two"), "C", null);
        if (delete)
            await readerWriter.Delete(Item, "D", Sla);
        return readerWriter;
    }

    private static readonly (string Id, ulong Version, ChangeType Change, string TrackingId, DateTimeOffset? Sla)[] Expected =
    [
        (Item, 3UL, ChangeType.Deleted, "D", Sla),
        (Item, 2UL, ChangeType.Changed, "C", null),
        (Item, 1UL, ChangeType.New, "A", Sla)
    ];

    private static IEnumerable<(string, ulong, ChangeType, string, DateTimeOffset?)> Tracked(IEnumerable<HistoryEntry> history) =>
        history.Select(h => (h.Id, h.Version, h.ChangeType, h.TrackingId, h.SlaTimestamp));

    [Fact]
    public async Task ReaderWriter_GetHistory_ReturnsTheTrackingIdOfTheWriteThatMadeEachVersion()
    {
        var readerWriter = await WriteTrackedChanges(delete: false);

        var history = await readerWriter.GetHistory(Item);

        // The same bytes with "B" made no version, and version 1 keeps "A".
        Tracked(history).Should().Equal(Expected.Skip(1));
    }

    [Fact]
    public async Task Reader_GetHistory_ReturnsTheTrackingIdOfTheWriteThatMadeEachVersion()
    {
        await WriteTrackedChanges(delete: false);
        var reader = new DatasetReader<object>(NullLogger<DatasetReader<object>>.Instance, _storage, null);
        await reader.StartAsync(CancellationToken.None);

        var history = await reader.GetHistory(Item);

        Tracked(history).Should().Equal(Expected.Skip(1));
    }

    [Fact]
    public async Task GetHistory_CoversTheCurrentLifeOnly_AndStreamHistoryKeepsTheRest()
    {
        var readerWriter = await WriteTrackedChanges();
        await readerWriter.Put(Item, Encoding.UTF8.GetBytes("three"), "E", null);

        var history = await readerWriter.GetHistory(Item);
        var streamed = new List<HistoryEntry>();
        await foreach (var entry in readerWriter.StreamHistory("t/T"))
            streamed.Add(entry);

        // The index holds the current state only, so the history of a name starts at its latest creation; the deltas
        // still have every change before it.
        Tracked(history).Should().Equal((Item, 4UL, ChangeType.New, "E", (DateTimeOffset?)null));
        history.Single().PreviousVersion.Should().Be(0);
        Tracked(streamed).Should().Equal(Expected.Prepend((Item, 4UL, ChangeType.New, "E", null)));
    }

    [Fact]
    public async Task GetHistory_OfADeletedName_IsEmpty()
    {
        var readerWriter = await WriteTrackedChanges();

        (await readerWriter.GetHistory(Item)).Should().BeEmpty();
    }

    [Fact]
    public async Task Reader_StreamHistory_ReturnsTheTrackingIdOfEachChange()
    {
        await WriteTrackedChanges();
        var reader = new DatasetReader<object>(NullLogger<DatasetReader<object>>.Instance, _storage, null);
        await reader.StartAsync(CancellationToken.None);

        var history = new List<HistoryEntry>();
        await foreach (var entry in reader.StreamHistory("t/T"))
            history.Add(entry);

        Tracked(history).Should().Equal(Expected);
    }

    [Fact]
    public async Task ReaderWriter_GetHistory_ReturnsAnEmptyTrackingId_WhenTheWritePassedNone()
    {
        var readerWriter = new DatasetReaderWriter<object>(
            _hub, NullLogger<DatasetWriter<object>>.Instance, _storage, Options.Create(new WriterConfig()));
        await _hub.Notify(new Notifications.StorageProviderReadinessNotifcation(ServiceStatus.Ready));
        await readerWriter.Put(Item, Encoding.UTF8.GetBytes("one"), null, null);

        var entry = (await readerWriter.GetHistory(Item)).Should().ContainSingle().Subject;

        entry.TrackingId.Should().BeEmpty();
        entry.SlaTimestamp.Should().BeNull();
    }

    private static DateTimeOffset At(int hour, int minute) => new(2026, 10, 27, hour, minute, 0, TimeSpan.Zero);

    private async Task<DatasetReaderWriter<object>> ReaderWriterWith(params string[] names)
    {
        var readerWriter = new DatasetReaderWriter<object>(
            _hub, NullLogger<DatasetWriter<object>>.Instance, _storage, Options.Create(new WriterConfig()));
        await _hub.Notify(new Notifications.StorageProviderReadinessNotifcation(ServiceStatus.Ready));
        await readerWriter.PutMany(names.Select(n => (n, Encoding.UTF8.GetBytes("old"), (string?)null, (DateTimeOffset?)null)).ToAsyncEnumerable());
        return readerWriter;
    }

    private static async Task<List<(string, string, DateTimeOffset?)>> Deletes(DatasetReaderWriter<object> readerWriter, string parent)
    {
        var deletes = new List<(string, string, DateTimeOffset?)>();
        await foreach (var entry in readerWriter.StreamHistory(parent))
            if (entry.ChangeType == ChangeType.Deleted)
                deletes.Add((entry.Id, entry.TrackingId, entry.SlaTimestamp));
        return deletes;
    }

    [Fact]
    public async Task PutAllChildren_ImplicitDeletes_TakeTheEarliestSlaUnderTheirParent_AndItsTrackingId()
    {
        var readerWriter = await ReaderWriterWith("a/1/p/1", "a/1/p/9", "b/2/p/9", "c/3/p/9");

        await readerWriter.PutAllChildren(new (string, byte[], string?, DateTimeOffset?)[]
        {
            ("a/1/p/1", Encoding.UTF8.GetBytes("new"), "A1", At(10, 0)),
            ("a/1/p/2", Encoding.UTF8.GetBytes("new"), "A2", At(9, 30)),
            ("b/2/p/1", Encoding.UTF8.GetBytes("new"), "B", At(9, 0)),
            ("c/3/p/1", Encoding.UTF8.GetBytes("new"), "C1", null),
            ("c/3/p/2", Encoding.UTF8.GetBytes("new"), "C2", null),
        }.ToAsyncEnumerable());

        (await Deletes(readerWriter, "a/1")).Should().Equal(("a/1/p/9", "A2", (DateTimeOffset?)At(9, 30)));
        (await Deletes(readerWriter, "b/2")).Should().Equal(("b/2/p/9", "B", (DateTimeOffset?)At(9, 0)));
        // No write under c/3 has an SLA: the first tracking id, and no SLA
        (await Deletes(readerWriter, "c/3")).Should().Equal(("c/3/p/9", "C1", (DateTimeOffset?)null));
    }

    [Fact]
    public async Task PutAll_ImplicitDeletes_TakeTheEarliestSlaOfTheStream_AndItsTrackingId()
    {
        var readerWriter = await ReaderWriterWith("t/T/items/1", "t/T/items/2");

        await readerWriter.PutAll(new (string, byte[], string?, DateTimeOffset?)[]
        {
            ("t/T/items/1", Encoding.UTF8.GetBytes("new"), "X", null),
            ("t/T/items/3", Encoding.UTF8.GetBytes("new"), "Y", At(10, 0)),
            ("t/T/items/4", Encoding.UTF8.GetBytes("new"), "Z", At(9, 0)),
        }.ToAsyncEnumerable());

        (await Deletes(readerWriter, "t/T")).Should().Equal(("t/T/items/2", "Z", (DateTimeOffset?)At(9, 0)));
    }

    [Fact]
    public async Task PutAll_ImplicitDeletes_WithoutAnySla_TakeTheFirstTrackingId()
    {
        var readerWriter = await ReaderWriterWith("t/T/items/1", "t/T/items/2");

        await readerWriter.PutAll(new (string, byte[], string?, DateTimeOffset?)[]
        {
            ("t/T/items/1", Encoding.UTF8.GetBytes("new"), null, null),
            ("t/T/items/3", Encoding.UTF8.GetBytes("new"), "Y", null),
            ("t/T/items/4", Encoding.UTF8.GetBytes("new"), "Z", null),
        }.ToAsyncEnumerable());

        (await Deletes(readerWriter, "t/T")).Should().Equal(("t/T/items/2", "Y", (DateTimeOffset?)null));
    }
}
