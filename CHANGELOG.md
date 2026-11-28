# Kafka Connector for Apache Jena Fuseki

## 3.4.5

- `FusekiProjector` no longer runs out of memory on a small heap when it starts far behind on a topic of small events.
  Every event of the open batch is held in its parsed form until the batch is committed, and when lag is high the
  batch ends only at `fuseki.kafka.batch.size.bytes` (`50MiB` by default), which for small events is more than a small
  heap can hold: the polling thread failed with nothing committed.  Now:
    - The default for `fuseki.kafka.batch.size.bytes` is `50MiB` or 1/32nd of the maximum heap, whichever is smaller,
      so it is unchanged for heaps of 1.6GB and above.  An explicitly configured value is used as given.
    - Each event counts for at least 1KB towards that threshold, as a parsed event has a fixed memory cost however
      few bytes it was read from.

## 3.4.4
- Build improvements:
  - Better logging of backup/restore actions.
  - Improved dataset name processing for offsets.

## 3.4.3

- Build improvements:
    - Smart Caches Core upgraded to 1.9.0
    - `snappy-java` overridden to 1.1.10.9 (transitive dependency of `kafka-clients`) to address CVE-2026-108106
    - LZ4 upgraded to 1.12.1
    - Jetty upgraded to 12.1.14
    - Maven Surefire plugin upgraded to 3.6.1

## 3.4.2

- Pausing a dataset's projectors (`FKS.pauseProjectors()`, as used by Smart Cache Graph's restore and online
  compaction) no longer drops the Kafka consumer from its consumer group when the pause lasts longer than
  `max.poll.interval.ms` (5 minutes by default). Previously the projector blocked the thread that polls Kafka, so after
  5 minutes the consumer left its group, and on resume offset commits failed and some events were reprocessed. Now the
  Kafka event source is paused too, and keeps polling with its partitions paused, so it stays in its group however long
  the pause lasts. Sources that can't be paused keep the previous blocking behaviour.
- Build improvements:
    - Smart Caches Core upgraded to 1.8.0 (`PausableEventSource`)

## 3.4.0

- `FKS` now configured the DLQ with the new `DlqRetryHandler` from Smart Caches Core.  This addresses a bug that could
  occur when an input event at/near the maximum Kafka event size was malformed/unprocessable.  When trying to send to
  the DLQ it could be pushed over the size limit once DLQ headers were added which would cause the DLQ send to fail, and
  thus the Kafka polling to fail.  This mitigation ensures bad events can be safely sent to the DLQ by stripping their
  values in this situation since their headers already point back to the offending input event.
- `FusekiProjector` adds additional DLQ headers to bad events to make determining the input event easier.
- `FusekiProjector` aborts the active write transaction prior to DLQ'ing messages so that a slow DLQ doesn't leave a
  write transaction open unnecessarily.  Uncommitted events are then replayed after DLQ'ing is successful.
- Build improvements:
    - Improved integration test coverage around DLQ behaviours
    - Smart Caches Core upgraded to 1.6.0

## 3.3.2

- `FusekiProjector` improves logging when a malformed/unprocessable event fails to be sent to the DLQ.  The log should
  now report the full reason for the event failing to send to the DLQ.  Additionally if the input event was a Kafka
  Event logging will report the input events partition and offset to aid identifying the problematic event.

## 3.3.1

- `FKS` now records a name for each polling thread based upon the topics the connector is configured to poll and
  monitoring thread reports this in logging where appropriate to make it easier to debug which polling thread failed.
- `FKS` issues an explicit `WARN` level log message when connectors are configured without a DLQ topic for
  malformed/unprocessable events to be forwarded to.
- `FKS` now specifies a thread name on each `ProjectorDriver` so driver threads should have clearly distinguishable
  names to aid debugging.
- Build improvements:
    - Bouncy Castle upgraded to 1.86

## 3.3.0

- Fixed a bug where `FusekiProjector` did not handle some recoverable error conditions by sending the event to the DLQ
- `FKS` now exposes `launched()`, `failed()` and `running()` counts to provide better observability of how many polling 
  threads have been launched and how many have failed
    - Exposes the above counters as new OpenTelemetry metrics under the `fuseki.kafka.poll.threads.` prefix
- Build improvements:
    - Various build and test dependencies upgraded to latest available
    - Logback upgraded to 1.6.3
    - Lombok upgraded to 1.18.48
    - Smart Caches Core upgraded to 1.4.0

## 3.2.2

**NOTE** next version will need to be 3.2.2 as previous version was accidentally labelled as 3.2.1 during a failed
release process and so a (probably broken) version 3.2.1 already exists in Maven Central.

## 3.2.0

- Code quality improvements:
    - **BREAKING** Removed `FusekiKafkaException`, which added nothing to its parent
      `JenaKafkaException`; the module now throws `JenaKafkaException` directly. Code catching
      `JenaKafkaException` is unaffected
    - Addressed further SonarQube issues in `FKS` and `FMod_FusekiKafka`

## 3.1.2

- Fixed a bug where a paused connector on a quiet topic would not reach its pause point, because a
  projector left stalled in the driver's poll loop never observed the pause request
- Code quality improvements:
    - Addressed outstanding SonarQube issues across the codebase, including re-interrupting the
      thread when catching `InterruptedException` so that shutdown requests are no longer swallowed,
      and catching `Exception` rather than `Throwable`
    - Reduced cognitive complexity in `FKS`, `FusekiOffsetStore` and `FusekiProjector`
    - Increased test coverage, notably for `FKS`
- Build improvements:
    - Smart Caches Core upgraded to 1.2.2

## 3.1.1

- When a Kafka polling thread fails now log more information to aid debugging
- Build improvements:
    - Apache Jena upgraded to 6.2.0
    - Logback upgraded to 1.6.1
    - LZ4 Java upgraded to 1.11.2
    - Smart Caches Core upgraded to 1.2.1
    - Various build and test dependencies upgraded to latest available

## 3.1.0

- Build improvements:
    - Disable publishing unnecessary test JARs
    - Apache Log4j upgraded to 2.26.1
    - LZ4 Java upgraded to 1.11.1
    - Smart Caches Core upgraded to 1.0.3
    - Various build and test dependencies upgraded to latest available  

## 3.0.4
- Build improvements:
    - Common Kafka connection configuration can now be declared once on a shared `fk:Cluster` and reused by multiple
      connectors via `fk:cluster`. See the "Shared Cluster Configuration" section of the README.
    - Add app name to DQL messages

## 3.0.3

- Build improvements:
    - Change Maven Central plugin to waitUntil validated rather than published to avoid timing out builds when Maven
      Central is overloaded or experiences publishing outages
    - Add Docker Image caching to GitHub Actions workflow to speed up builds

## 3.0.2

- Error handling improvements:
    - When events are sent to the DLQ improve the detail of the error messages added to the `Dead-Letter-Reason` header
- State file handling improvements:
    - Relaxed checks on matching dataset names to allowing pre-2.x state files that may have used names that included
      URI path segments beyond the dataset name to be gracefully migrated to using plain dataset names
- Build improvements:
    - Apache Commons IO upgraded to 2.22.0
    - Apache Jena upgraded to 6.1.0
    - Jetty upgraded to 12.1.9
    - Log4j upgraded to 2.26.0
    - Lombok upgraded to 1.18.46
    - LZ4 Java upgraded to 1.11.0
    - SLF4J upgraded to 2.0.18
    - Smart Caches Core upgraded to 0.38.0

## 3.0.1

- Build improvements:
    - Jetty upgraded to 12.1.7
    - Lombok upgraded to 1.18.44
    - LZ4 Java upgraded to 1.10.4
    - Smart Caches Core upgraded to 0.36.2
    - Various build and test dependencies upgraded to latest available

## 3.0.0

- Added optional missing topic checks during startup
- Build improvements:
    - **BREAKING** Minimum Java version is now 21
    - Improved test isolation and resiliency
    - Upgraded Apache Jena to 6.0.0
    - Upgraded Apache Kafka to 3.9.2
    - Upgraded Log4j to 2.25.3
    - Upgraded LZ4 Java to 1.10.3
    - Upgraded Smart Caches Core to 0.36.1
    - Various build and test dependencies upgraded to latest available


## 2.3.2

- Build improvements:
    - Upgraded `lz4-java` to 1.10.1
    - Upgraded Smart Caches Core to 0.32.4

## 2.3.1

- Build and test improvements:
    - CVE-2025-12183:
        - Excluded vulnerable `lz4-java` library from `kafka-clients` dependencies
        - Added alternative fork of `lz4-java` library with fix
    - Upgraded Smart Caches Core to 0.32.3

## 2.3.0

- State file bug fixes:
    - Defensively protect against corrupted state files by refusing to read overly large state files and proactively
      moving them to a safe location for later analysis
    - During state file write use defensive write approaches to write backup and temporary files prior to overwriting
      the state file to reduce the possibility of corruption
    - Attempt to auto-recover temporary/backup state files as appropriate if primary state file isn't readable

## 2.2.0

- General improvements:
    - `FusekiProjector` now uses batch size in bytes as a triggering mechanism for committing a batch irregardless of
      what batching mode is in use, previously this was only used for high volume batching mode.
    - `FusekiProjector` now logs informative configuration on startup
- Build and test improvements:
    - Apache Commons IO upgraded to 2.21.0
    - Apache Commons Lang upgraded to 3.20.0
    - Apache Jena upgraded to 5.6.0
    - Log4j upgraded to 2.25.2
    - Lombok upgraded to 1.18.42
    - Smart Caches Core upgraded to 0.32.1
    - Various build and test dependencies upgraded to latest available

## 2.1.1

- General improvements:
    - `FusekiProjector` calculates batch size in bytes more efficiently when needed
    - `ProjectorDriver` instances now configured with topic name log label to make log output from multiple running
      connectors easier to interpret
- Build and test improvements:
    - Apache Commons Lang upgraded to 3.19.0
    - Log4j upgraded to 2.25.2
    - Logback upgraded to 1.5.19
    - Lombok upgraded to 1.18.42
    - Smart Caches Core upgraded to 0.30.1
    - Various build and test dependencies upgraded to latest available

## 2.1.0

- `FusekiProjector` batching improvements:
    - The automatic batching logic in `FusekiProjector` has been improved to handle two key edge cases observed in
      production usage:
        - When experiencing high lag then batching by number of events is disabled and batching is instead done by
          amount of data received.  This works particularly well when far behind a topic containing lots of small
          messages as it reduces the number of transactions which speeds up processing.
        - When connecting to a low volume topic, or the input topic is populated by a slow producer, such that we are
          frequently up to date (lag=0) and committing small batches then committing at zero lag is disabled and instead
          done only when batch size/max transaction duration is reached.  This reduces the number of transactions for
          such topics again improving performance by limiting transaction overheads.
        - Both of these modes automatically switch back to normal batching behaviour as and when the triggering
          conditions are no longer present.
    - Added support for custom Fuseki Kafka specific properties to be supplied to control/disable all of the above
      behaviours
- Build and Test improvements:
    - Added dependency on Apache Commons Math 3.6.1
    - Lombok upgraded to 1.18.40
    - Smart Caches Core upgraded to 0.29.5
    - Various build and test dependencies upgraded to latest available

## 2.0.2

- Fixed a bug where upgrading legacy state files caused Kafka offsets to be off by 1 resulting in re-processing an event
  from the input topic
- Picked up a fix for Kafka polling where long transaction lock waits (caused by interactions with external code) could
  lead to Kafka polling threads failing prematurely.  These threads will now auto-recover in this scenario.
- Build and Dependency Updates:
    - Switched to new Maven Central publishing process
    - Apache Commons IO upgraded to 2.20.0
    - Apache Commons Lang upgraded to 3.18.0
    - Apache Jena upgraded to 5.5.0
    - Log4j upgraded to 2.25.1
    - Smart Caches Core upgraded to 0.29.2
    - Various build and test dependencies upgraded to latest available

## 2.0.1

- Fixed a bug where old 1.x configurations that used full endpoint URIs, e.g. `/ds/upload`, for their connector
  `fk:fusekiServiceName` properties, as opposed to simple service names, i.e. `/ds`, would not successfully start. These
  service names should now successfully permit startup with a warning that support for full endpoint URIs in
  configuration will be removed in the future.
- Fixed a couple of cases where a NPE could be thrown during startup without an accompanying descriptive error

## 2.0.0

This is a major version with significant breaking changes versus the 1.x releases.  These changes have been motivated by
reducing Telicent's code maintenance burden by adopting common libraries we use across our products that standardise how
we interact with Kafka, especially as those Core Libraries are much more heavily tested in a wide variety of unit and
integration tests than the existing one-off code in this repository was.

### Breaking Changes

- State file format updated, legacy state files will be automatically read and converted (with warnings) to the new
  format the first time you use it
    - `PersistentState` and `DataState` classes that handled state replaced with new `FusekiOffsetStore` that uses Smart
      Cache Core library APIs
- Removed `FKProcessor`, `FKBatchProcessor` and related implementation classes
    - Replaced with `FusekiSink` and `FusekiProjector` to use Smart Cache Core library APIs
- Removed support for receiving SPARQL Updates over Kafka
    - This was brittle because the update may have different effects depending on the state of the Fuseki instance
      receiving it at the time of reception
    - See `SPARQL_Update_CQRS` in the https://github.com/telicent-oss/smart-cache-graph repository for a way to turn
      SPARQL Updates into RDF Patches that Fuseki Kafka can apply
- Removed start up checks of Kafka connectivity
    - The Smart Cache Core libraries we are using include various connectivity, and topic existence checking, plus error
      handling and logging for lots more Kafka failure scenarios.  These scenarios will now be surfaced in the Fuseki
      logs so should be monitored for and addressed accordingly.
- The module no longer requires that connectors be fully up to date with Kafka topics prior to allowing Fuseki to start
  and service requests.
    - This fixes a bug where Fuseki Kafka could find itself in a crash restart loop if external monitoring health checks
      were trying to make HTTP requests to see if it was ready to service requests.  This crash restart loop would
      continue until such time as it caught up with the topic(s), assuming it did catch up.
- Removed unimplemented support for dispatching events to a remote endpoint
    - **NB** This was a placeholder for future functionality for which we had no actual use cases
- Removed deprecated `MockKafka`
    - We were already using `KafkaTestCluster` from Smart Cache Core libraries for all integration tests anyway
- Removed `jena-kafka-client` module
    - `debug` CLI from Smart Caches Core provides more general equivalent functionality -
      https://github.com/telicent-oss/smart-caches-core/blob/main/docs/cli/debug.md

### New Features

- Introduced Telicent Smart Cache Core libraries to handle all the Kafka read/write logic.  These APIs provide wrappers
  around the lower level Kafka APIs that make it easier for us to handle errors, avoid lost events etc.
- Kafka Connectors can now be optionally configured with a Dead Letter Queue (DLQ) to which bad events are forwarded
    - If no DLQ is configured the Kafka Connector will abort
- Kafka Connectors can now be configured with multiple topics so a single connector can read events from multiple topics
  into a single dataset
    - Previously this required configuring a connector for each unique topic
- Kafka Connectors now support reading events from multi-partition topics
    - Previously they would only read from partition `0` regardless of how many partitions the topic had
- Batching behaviour is now handled automatically and aims to maximise transaction batch size based on available events

### Bug Fixes

- Fixed a bug where stopping a server would not guarantee to stop and de-register existing Kafka connectors, this is
  especially relevant for uses who embed Fuseki in another process
- Fixed a bug where a bad event would cause an entire batch of Kafka messages to not be processed potentially losing
  some data
    - Provided that a DLQ is configured the module now guarantees that all events prior to the bad event are properly
      applied so no data is lost
- Fixed a bug where Consumer Group was ignored and never actually used
    - Previously this could be configured but due to how the Kafka APIs were used it was effectively ignored
- Fixed a bug where Consumer Group was suffixed with a random UUID
    - This meant that every time you ran SCG you got a unique Consumer Group, due to the above bug this actually had no
      effect but now that bug is fixed we also had to fix this otherwise every time it restarted it would potentially
      create a new Consumer Group
    - **NB** This does mean that if you are running multiple instances of Fuseki with Kafka Connectors each instance
      **MUST** now have a unique Consumer Group otherwise only one instance will be assigned the topic partitions for
      the configured topic(s) so only one instance will be kept up to date.
    - If you want to have a single configuration file consider using the environment variable interpolation feature to
      inject a per-instance unique value into the consumer group, e.g. `fk:groupId "env:POD_NAME"`
- Fixed a bug where multiple connectors with the same Consumer Group would get the application into a group rebalance
  loop that resulted in it never being assigned partitions
    - Each connector in the configuration **MUST** now be assigned a unique Consumer Group
- Fixed a bug where otherwise well-formed RDF patches could fail to apply due to interactions with the external
  transaction that the event processing was wrapping around them
- Fixed a bug where malformed configuration files could lead to either a NPE, or silently ignoring a malformed Kafka
  connector during startup
    - These should now throw an error that halts Fuseki startup

### Build and Test Improvements

- Upgraded Apache Commons BeanUtils to 1.11.0
- Upgraded Apache Jena to 5.4.0
- Upgraded Apache Kafka to 3.9.1
- Upgraded Smart Caches Core Libraries to 0.29.1
- Upgraded various build and test dependencies to latest available

## 1.5.3

- Upgraded Apache Jena to 5.3.0
- Upgraded various build and test dependencies to latest available

## 1.5.2

- Adding backup/restore functionality.

## 1.5.1

- Added support for `<env:VAR>` URIs for `fk:configFile` property
- Allowed for `<env:{VAR:}>`, i.e. blank default, to be used so that a config file can be created that loads in extra
  Kafka configuration only when that environment variable is set

## 1.5.0

- Added new `fk:configFile` property to Connector Assembler support to allow injecting an external Kafka configuration 
  file into Fuseki, this allows for advanced configuration e.g. complex Kafka AuthN modes
- Added dependency on Smart Caches Core 0.24.0 (currently for tests only)
- Added integration tests that verify connectivity with Secured Kafka clusters works correctly
- Refactored some tests to use TestNG to make it easier to inject different Kafka clusters into those test via 
  inheritance

## 1.4.0

- `FMod_FusekiKafka` makes `startKafkaConnectors()` a protected method to allow derived modules flexibility in deciding
  when to start the Kafka Connectors as there are trade off involved, see Javadoc on that method for discussion
- Upgraded Protobuf to 4.27.5
- Various build and test dependencies upgraded to latest available

## 1.3.5

- Improved Kafka batching strategy to further reduce small batch consumption of Kafka records where possible
- Apache Log4j upgraded to 2.24.0
- Various build and test dependencies upgraded to latest available

## 1.3.4

- Changed Kafka polling durations to be consistenly longer to avoid processing too small batches when the consumer is
  caught up with the producer
- Upgraded various test and build dependencies to latest available

## 1.3.3

- Apache Jena upgraded to 5.1.0
- RDF-ABAC upgraded to 0.71.3
- Upgraded various test and build dependencies to latest available

## 1.3.2

- First release to Maven Central
