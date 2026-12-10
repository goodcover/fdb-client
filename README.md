# fdb-client

fdb-client provides ZIO bindings for FoundationDB, plus libraries for working with the FoundationDB Record Layer from Scala.

| Module | What it provides |
| --- | --- |
| `fdb-core` | Key-value transactions, range streams, and connection management |
| `fdb-record` | Transaction, metadata, and query APIs for protobuf records |
| `fdb-record-es` | Event storage, replay by persistence ID or tag, and snapshots |
| `fdb-record-es-pekko` | Pekko Persistence journal, snapshot store, and read journal |
| `fdb-record-lucene` | Lucene search helpers for the Record Layer |
| `fdb-spark` | Spark SQL access to existing record stores |

## Release lines and compatibility

The [`0.5.x` maintenance branch](https://github.com/goodcover/fdb-client/tree/branch/0.5.x)
targets Spark 4.1. New Scala and Spark upgrades go to `master`.

| Line | Target Scala version | Target Spark version for `fdb-spark` |
| --- | --- | --- |
| `0.5.x` maintenance | 2.13, 3.7.4 | 4.1.x |
| `master` development | 2.13 | 3.5.x, 4.3.x |
| `master` development | 3.9.x | 4.3.x |

The table shows the target for each line. For exact versions in a checkout or release,
see its [`build.mill`](build.mill) and [CI matrix](.github/workflows/pull_request.yml).
See [PR #132](https://github.com/goodcover/fdb-client/pull/132) for the Scala 3.9 and Spark 4.3 upgrade.

## Installation

Artifacts are published to Maven Central under `com.goodcover.fdb`. Choose a
[release](https://github.com/goodcover/fdb-client/releases) built for your Scala version.
For example, add the core library from the published `0.5.3` release to `build.sbt`:

```scala
libraryDependencies += "com.goodcover.fdb" %% "fdb-core" % "0.5.3"
```

For the Spark connector, include the exact Spark version in the module name before
the Scala suffix that `%%` adds. For example, `0.5.3` published `fdb-spark_4.0.1`
for Spark 4.0.1. Check the artifacts for your chosen release before selecting a
connector version.

## Key-value transactions

You need a reachable FoundationDB cluster and the native FoundationDB client
library on the machine running the JVM. Set `FDB_CLUSTER_FILE` to use a specific
cluster file. If the native library is outside the default library search path,
set `FDB_LIBRARY_PATH_FDB_C` to its full path.

```scala
import com.goodcover.fdb.{FdbDatabase, FdbPool, FdbTxn, FoundationDbConfig, transact}
import java.nio.charset.StandardCharsets.UTF_8
import zio.{Console, ZIOAppDefault, ZLayer}

object Main extends ZIOAppDefault {
  private val key = "hello".getBytes(UTF_8)

  override def run =
    (for {
      _ <- transact(FdbTxn.set(key, "world".getBytes(UTF_8)))
      value <- transact(FdbTxn.get(key))
      _ <- Console.printLine(value.map(bytes => new String(bytes, UTF_8)).getOrElse("<missing>"))
    } yield ()).provide(
      ZLayer.succeed(FoundationDbConfig.default),
      FdbPool.make(),
      FdbDatabase.layer
    )
}
```

## Record Layer and event sourcing

Define record types in protobuf and configure their primary keys and indexes in
the Record Layer metadata. A record store uses a table path for its data and can
keep its metadata at a separate path. The
[event store schema](fdb-record-es/src/main/scala/com/goodcover/fdb/record/es/EventsourceMeta.scala)
shows how those keys and indexes are defined for events and snapshots.

`EventsourceLayer` uses `appendEvents` to write events, `currentEventsById` to replay
a persistence ID, and `currentEventsByTag` to scan a tag. It also supports live
streams by ID or tag and snapshot storage. See
[EventsourceLayerSpec](fdb-record-es-tests/src/test/scala/com/goodcover/fdb/record/EventsourceLayerSpec.scala)
for the layer setup and examples. For Pekko Persistence, see the
[plugin configuration](fdb-record-es-pekko/src/main/resources/reference.conf).

## Spark usage

`fdb-spark` supports batch reads, batch writes, and Structured Streaming
microbatch reads. Initialize the record store and its metadata before connecting
Spark. The catalog does not support creating, altering, renaming, or dropping
tables, and the connector does not support continuous streaming.

See [SparkCatalogSpec](fdb-spark/src/test/scala/org/apache/spark/sql/fdb/test/SparkCatalogSpec.scala)
for catalog setup and queries, and
[SparkStreamSpec](fdb-spark/src/testStream/scala-2/org/apache/spark/sql/fdb/test/SparkStreamSpec.scala)
for the microbatch provider and streaming configuration.

## Development

Use `nix develop` for the pinned JDK and Mill. To run database-backed tests, start
the FoundationDB 7.3 service with `docker compose up -d` or use an existing test
cluster. Point `FDB_CLUSTER_FILE` at a cluster file reachable from your test JVM
and make sure it can load the native client library.

```sh
./mill __.compile
./mill __.checkFormat
./mill 'fdb-core-tests[2.13.18].test'
```

For publishing, see the [contributing guide](CONTRIBUTING.md). For release notes,
see [GitHub Releases](https://github.com/goodcover/fdb-client/releases) and the
[historical changelog](CHANGELOG.md).

## License

[Apache License 2.0](LICENSE)
