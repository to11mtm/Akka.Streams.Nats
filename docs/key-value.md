# Key-value store

`GlutenFree.Akka.Streams.Nats.KeyValueStore` covers watching and writing keys. Everything is in the static class
`NatsKVDsl`. The flows also exist as extension methods. Buckets must exist already.

## Watch

```csharp
var settings = NatsKVDsl.WatchPattern<string>(connection, "settings", "app.*")
    .Where(entry => entry.Operation == NatsKVOperation.Put)
    .Select(entry => $"{entry.Key} = {entry.Value}");
```

`WatchKey` watches one key, `WatchKeys` a list, and `WatchPattern` all that match: `*` stands for one token and `>` at
the end for all that follow.

- A watch emits the current values first, then every change. `NatsKVWatchOpts` changes that: `IncludeHistory` adds older
  values, and `UpdatesOnly` leaves out the current ones.
- Deleting a key emits an entry without a value. Check `entry.Operation`, or set `IgnoreDeletes`.
- A watch does not complete by itself. Use a kill switch, `Take`, or a cancellation token.
- A value that cannot be deserialized fails the stream. Pass `unreadable: UnreadablePayload.Skip` to leave it out, or
  `UnreadablePayload.Emit` to check `entry.Error` yourself.

## Put

```csharp
var flow = NatsKVDsl.KvPutDynamic<Order, Order, string>(
    connection,
    "orders",
    keySelector: order => order.Id,
    mapMsg: order => order,
    mapOutput: (order, revision) => $"{order.Id} is at revision {revision}");
```

The flow emits whatever `mapOutput` returns. `KvPut` writes all elements to one key. Elements are written one at a time,
in order.

## Update without overwriting others

Every change gives a key a new revision. `KvTryUpdate` writes only if the key still has the revision you expect. Use
revision 0 for a key that must not exist yet. A failed update does not fail the stream: `mapOutput` gets the result.

`KvTryUpdateWithRetry` asks you what to do when an update fails. Usually that means reading the current value, applying
the change to it, and trying again:

```csharp
var increments = Source.From([1, 5, 2])
    .KvTryUpdateWithRetry(
        connection,
        "counters",
        key: "visits",
        // The first attempt assumes that the key does not exist.
        mapMsg: amount => amount,
        revisionSelector: _ => 0,
        onRetryDecision: async attempt =>
        {
            var current = await attempt.Store.GetEntryAsync<int>(attempt.Key);
            return new KvRetryDecision<int>.Retry(current.Value + attempt.OriginalInput, current.Revision);
        },
        mapOutput: (amount, result) => result.Success,
        maxRetries: 10);
```

Return `KvRetryDecision<T>.Stop` to give up, for example when the change is no longer allowed. After `maxRetries`, the
last failed result goes to `mapOutput`, so check `result.Success`.

Both have a `Dynamic` variant that picks the key per element.
