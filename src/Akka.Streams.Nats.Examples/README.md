# Examples

Each example is one file that you can run. They need a NATS server with JetStream:

```shell
docker run --rm -p 4222:4222 nats:2.10-alpine -js
dotnet run -- order-pipeline
```

Set `NATS_URL` to use another server. The examples remove the streams and buckets they create, which all start with
`EXAMPLE_` or `example-`.

| Example | Shows |
| --- | --- |
| [publish-subscribe](PublishSubscribeExample.cs) | Subscribe with a wildcard, and publish with headers |
| [request-reply](RequestReplyExample.cs) | A service as a stream, and parallel requests to it |
| [order-pipeline](OrderPipelineExample.cs) | JetStream without losing messages: retry, give up, deduplicate and drain |
| [watch-and-enrich](WatchAndEnrichExample.cs) | Watch a bucket, look something up, and store the result |
| [shared-counter](SharedCounterExample.cs) | Change one key from several streams without losing updates |
| [akka-serialization](AkkaSerializationExample.cs) | Send Akka messages with the serializers of the actor system |

The tests run every example.
