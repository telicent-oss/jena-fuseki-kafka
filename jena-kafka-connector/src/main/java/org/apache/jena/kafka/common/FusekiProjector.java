package org.apache.jena.kafka.common;

import io.telicent.smart.cache.observability.RuntimeInfo;
import io.telicent.smart.cache.payloads.LazyPayloadException;
import io.telicent.smart.cache.payloads.RdfPayload;
import io.telicent.smart.cache.payloads.RdfPayloadException;
import io.telicent.smart.cache.projectors.Sink;
import io.telicent.smart.cache.projectors.driver.StallAwareProjector;
import io.telicent.smart.cache.sources.*;
import io.telicent.smart.cache.sources.kafka.KafkaEvent;
import io.telicent.smart.cache.sources.kafka.KafkaEventSource;
import lombok.Builder;
import lombok.Getter;
import org.apache.commons.collections4.MapUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.commons.math3.stat.descriptive.DescriptiveStatistics;
import org.apache.jena.atlas.logging.FmtLog;
import org.apache.jena.kafka.FusekiKafka;
import org.apache.jena.kafka.JenaKafkaException;
import org.apache.jena.kafka.KConnectorDesc;
import org.apache.jena.kafka.SysJenaKafka;
import org.apache.jena.query.TxnType;
import org.apache.jena.sparql.core.DatasetGraph;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.utils.Bytes;

import java.time.Duration;
import java.util.*;

import static io.telicent.smart.cache.sources.TelicentHeaders.*;

/**
 * A projector that processes RDF Payload events handling the management of transactions
 * <p>
 * The batch size parameter controls roughly how many events are processed in one transaction, if set to {@code 1} then
 * each event will be processed in its own transaction.  When set to {@code 1} all other batching behaviour described
 * here is disabled.
 * </p>
 * <h3>Batching</h3>
 * <p>
 * Assuming a batch size greater than 1 then regardless of the configured batch size the projector tries to maximise the
 * actual batch size wherever possible. For example if you set the batch size to 25 but the event source has fetched 100
 * events into memory then it will attempt to process all 100 events prior to committing the transaction unless it
 * reaches one of the other batching thresholds that trigger a commit sooner.
 * </p>
 * <p>
 * It uses metadata from the event source, if available, to decide when to commit the batch.  Again supposed you set the
 * batch size to 25 but there are fewer than 25 events available, once the event source reports that it has no events
 * remaining (i.e. lag of zero), then the projector guarantees to commit the batch unless Low Volume Batching Mode has
 * been engaged. Note that in pathological cases - a slow upstream producer writing to the consumed topic - this could
 * result in single event transactions which can have adverse effect on database disk size when using TDB2.  However,
 * this scenario is hopefully fairly unusual and should generally be mitigated by the Kafka poll interval, and the
 * automatic detection and engagement of the Low Volume Batching mode.
 * </p>
 * <p>
 * It will also use time based triggering to commit a batch.  If you are reading from topic(s) being populated by a
 * reasonably fast, but low volume producer, and using a high batch size, it is possible that the batch size is rarely
 * reached, but we don't ever completely run out of new events to process.  The maximum transaction duration protects
 * the projector from holding a transaction open endlessly, if a transaction is open for longer than this duration then
 * it will be committed regardless of batch size/remaining events.  This prevents undue delays in data being visible in
 * the graph that could otherwise be caused in this scenario.
 * </p>
 * <p>
 * It will also use event size based triggering to commit a batch.  If you are reading from topic(s) with a lot of large
 * events then this avoids running out of memory by holding too many events in memory at once at a cost of more frequent
 * transactions.
 * </p>
 * <p>
 * The projector is also stall aware, if the {@link io.telicent.smart.cache.projectors.driver.ProjectorDriver} finds
 * that there are no new events available, or it loses the connection to Kafka, then it informs the projector.  At this
 * point the projector immediately commits the current batch (if one exists).  Once it starts receiving events again,
 * and/or reconnects to Kafka, then a new batch will be started.
 * </p>
 * <h4>Low Volume Batching Mode</h4>
 * <p>
 * From {@code 2.1.0} onwards the projector now automatically detects when low volumes of input data are leading to
 * small batch sizes and switches into Low Volume Batching Mode.  Detection is done by tracking the size of the last
 * {@code N} batches committed, where {@code N} is configured via {@link KConnectorDesc#getBatchSizeTrackingWindow()}.
 * If the average batch size over this window is less than or equal to the low volume batch size threshold, as
 * configured by {@link KConnectorDesc#getLowVolumeBatchSizeThreshold()}, then low volume batching mode is engaged.
 * </p>
 * <p>
 * While in low volume batching mode the projector does not commit batches upon reaching zero lag, instead it waits
 * until either the batch size, or maximum transaction duration, is reached prior to committing.  This avoids the
 * projector committing lots of small batches when connecting to a topic being populated by a slow/low volume producer.
 * The trade-off being that it introduces some additional delay between events arriving at a topic and their data being
 * visible in the dataset.
 * </p>
 * <p>
 * Once the average batch size increases above the configured {@link KConnectorDesc#getLowVolumeBatchSizeThreshold()}
 * then low volume mode is automatically disabled and the projector returns to normal batching behaviour.
 * </p>
 * <p>
 * This mode may be disabled entirely by setting the average batch size threshold to {@code 0}.
 * </p>
 * <h4>High Lag Batching Mode</h4>
 * <p>
 * From {@code 2.1.0} onwards the projector now automatically detects topics with high lag and engages High Lag Batching
 * mode.  When connecting to topics with lag that exceeds the configured {@link KConnectorDesc#getHighLagThreshold()},
 * then the projector engages high lag batching mode.
 * </p>
 * <p>
 * When in high lag batching mode it ignores the configured batch size in favour of the configured
 * {@link KConnectorDesc#getBatchSizeBytes()}, committing only when the batch reaches that number of bytes, or another
 * batching threshold is reached (e.g. lag reaches zero, maximum transaction duration exceeded).  This mode assumes that
 * most events are relatively small therefore batching events by their total size in bytes, rather than number of
 * events, leads to fewer transactions and thus improved overall performance.
 * </p>
 * <p>
 * Every event of the open batch is held in memory in its parsed form until the batch is committed.  So that a batch
 * fits in a small heap the default number of bytes is reduced when the heap is small, see
 * {@link SysJenaKafka#defaultHighLagBatchByteThreshold()}, and each event counts for at least
 * {@link SysJenaKafka#MIN_EVENT_BATCH_BYTES} towards it.
 * </p>
 * <p>
 * Once the lag reaches zero this mode is automatically disabled and the projector returns to normal batching
 * behaviour.
 * </p>
 * <p>
 * This mode may be disabled entirely by setting the high lag threshold to {@link Long#MAX_VALUE}.
 * </p>
 * <h4>Multiple Batching Modes Engaged</h4>
 * <p>
 * While unlikely, it is possible, depending on configuration and the throughput of your Kafka clusters for both high
 * lag and low volume batching modes to be enabled at the same time, e.g. if you have high lag but events are quite
 * large. If this happens then behaviours of both modes apply, so transactions will be committed either when the batch
 * exceeds the configured number of bytes, or the maximum transaction duration. If you are seeing both modes engage
 * simultaneously, which will be noted in the logs, then you may wish to tweak the various configuration parameters to
 * adjust the detection thresholds, or disable one/both of these modes.
 * </p>
 * <h3>Error Handling</h3>
 * <p>
 * If a Dead Letter Queue (DLQ) is configured when creating the projector then any malformed event will be sent to the
 * DLQ.  Assuming that is successful then the projector will ensure that the batch of events prior to the malformed
 * event is properly committed before continuing on with processing.
 * </p>
 * <p>
 * If no DLQ is configured, or sending to it fails, then the projector will throw a {@link JenaKafkaException} which
 * should abort further processing.
 * </p>
 */
public class FusekiProjector implements StallAwareProjector<Event<Bytes, RdfPayload>, Event<Bytes, RdfPayload>> {

    private static final Header DLQ_EXEC_PATH_HEADER = new Header(TelicentHeaders.EXEC_PATH, "smart-cache-graph");

    @Getter
    private final KConnectorDesc connector;
    @Getter
    private final DatasetGraph dataset;
    private final EventSource<Bytes, RdfPayload> source;
    @Getter
    private final long batchSize;
    @Getter
    private final Duration maxTransactionDuration;
    private long lastCommitTime = -1L;
    private final List<Event<?, ?>> eventsSinceLastCommit = new ArrayList<>();
    private long currentBatchSizeBytes = 0L;
    /**
     * What the open batch counts towards the batch byte threshold: its size in bytes, with each event counting for at
     * least {@link SysJenaKafka#MIN_EVENT_BATCH_BYTES}.
     */
    private long currentBatchChargedBytes = 0L;
    private final String topicNames;
    private final Sink<Event<Bytes, RdfPayload>> dlq;
    @Getter
    private boolean lowVolumeDetected = false;
    @Getter
    private boolean highLagDetected = false;

    /**
     * Pause coordination — see {@link #requestPause()} / {@link #requestResume()} / {@link #awaitResumeIfPaused()}.
     * <p>
     * {@code paused} is the request flag (set from another thread, e.g. the SCG restore handler). {@code atPausePoint}
     * reports whether the projector thread has actually reached the pause point and is currently blocked — used by
     * {@link FusekiProjector} to tell {@code FKS.waitForPause(...)} when it is safe to begin a restore.
     * <p>
     * Both are read without locking; {@code pauseMonitor} guards the wait/notify of the projector thread while it is
     * blocked.
     */
    private final Object pauseMonitor = new Object();
    private volatile boolean paused = false;
    @Getter
    private volatile boolean atPausePoint = false;
    private final DescriptiveStatistics recentBatchSizes;
    @Getter
    private final long batchSizeBytes;
    @Getter
    private final long highLagThreshold;
    @Getter
    private final int recentBatchSizeWindow;
    @Getter
    private final int lowVolumeBatchSizeThreshold;

    /**
     * Creates a new projector
     *
     * @param connector Kafka Connector
     * @param source    Event Source
     * @param dataset   Dataset
     * @param batchSize Batch Size, use {@code 1} to disable batching
     * @param dlq       Dead Letter Queue, configuring this to a non-null value allows projection to continue when
     *                  encountering a malformed payload rather than experiencing Head of Line blocking
     */
    @Builder
    private FusekiProjector(KConnectorDesc connector, EventSource<Bytes, RdfPayload> source, DatasetGraph dataset,
                            long batchSize, Duration maxTransactionDuration, Sink<Event<Bytes, RdfPayload>> dlq) {
        this.connector = Objects.requireNonNull(connector, "Kafka Connector descriptor cannot be null");
        this.topicNames = StringUtils.join(this.connector.getTopics(), ", ");
        this.source = Objects.requireNonNull(source, "Event Source cannot be null");
        this.dataset = Objects.requireNonNull(dataset, "Dataset cannot be null");
        this.batchSize = batchSize > 0 ? batchSize : SysJenaKafka.DEFAULT_BATCH_SIZE;
        this.maxTransactionDuration = SysJenaKafka.isValidDuration(maxTransactionDuration) ? maxTransactionDuration :
                                      connector.getMaxTransactionDuration();
        this.dlq = dlq;

        // Obtain advanced parameters from connector definition
        this.batchSizeBytes = connector.getBatchSizeBytes();
        this.highLagThreshold = connector.getHighLagThreshold();
        this.lowVolumeBatchSizeThreshold = connector.getLowVolumeBatchSizeThreshold();
        this.recentBatchSizeWindow = connector.getBatchSizeTrackingWindow();
        this.recentBatchSizes = new DescriptiveStatistics(this.recentBatchSizeWindow);

        // Log information about the projector configuration
        FmtLog.info(FusekiKafka.LOG,
                    "[%s] Created projector with batch thresholds:\n  Number of Events: %,d\n  Size in Bytes: %,d (%s)\n  Max Transaction Duration: %s",
                    this.topicNames, this.batchSize, this.batchSizeBytes,
                    byteCountToDisplaySize(this.batchSizeBytes), this.maxTransactionDuration);
        FmtLog.info(FusekiKafka.LOG,
                    "[%s] Additional configuration:\n  High Lag Threshold: %,d\n  Low Volume Threshold: %,d\n  Batch Size Tracking Window: %,d",
                    this.topicNames, this.highLagThreshold, this.lowVolumeBatchSizeThreshold,
                    this.recentBatchSizeWindow);
        if (this.dlq == null) {
            FusekiKafka.LOG.warn(
                    "No DLQ configured, if malformed events are encountered, or unable to apply events then Kafka processing will be aborted.  Consider configuring a DLQ to ensure robust error handling and recovery.");
        } else {
            FmtLog.info(FusekiKafka.LOG, "[%s] DLQ configured as %s", this.topicNames, this.dlq);
        }
    }

    @Override
    public void project(Event<Bytes, RdfPayload> event, Sink<Event<Bytes, RdfPayload>> sink) {
        if (this.source instanceof PausableEventSource<?, ?>) {
            // A pausable source stops delivering events once paused, so an event arriving here was delivered before
            // the pause took effect: project it as normal. The pause point is reached on the next stalled()/idle(),
            // which commits it first. Being here means we're not at the pause point, whatever the flag last said.
            leavePausePoint();
        } else {
            // Block here if an external caller (e.g. SCG's restore handler) has requested a pause.
            // The pause point is between events so no partial event is ever applied; any in-flight
            // batch is committed first by awaitResumeIfPaused() so the dataset is idle (no open
            // Jena transaction, no events in flight) while the projector is blocked.
            awaitResumeIfPaused();
        }

        try {
            // If this is our first projected event then treat the current point in time as our last commit point, this
            // is used for determining if we've exceeded our maximum transaction duration.
            // See commitTransactionIfNeeded()
            if (this.lastCommitTime == -1L) {
                this.lastCommitTime = System.currentTimeMillis();
            }

            // Setup for projecting the event
            materialiseValue(event);
            startTransactionIfNeeded();

            // Send the event to the output sink
            sink.send(event);
            this.eventsSinceLastCommit.add(event);

            // Decide whether to commit transaction now, or wait to commit later
            commitTransactionIfNeeded(event);
        } catch (LazyPayloadException e) {
            // Note that in this scenario we hadn't started processing the event, we merely failed to deserialise it so
            // we don't have any risk of uncommitted changes that need replaying.  The transaction up to this point was
            // good so commit it now just in case we're about to encounter a whole block of malformed events.
            commit();

            // Then try and send to the DLQ before proceeding
            if (!sendToDlq(event, e)) {
                throw new JenaKafkaException("Malformed Kafka event", e);
            }
        } catch (Exception e) {
            // In this scenario something has gone wrong while we were processing the event so our current transaction
            // may now be polluted with partial changes from this event.  Therefore, we need to abort the transaction
            // and potentially replay the uncommitted events to ensure their data is not lost.
            // In the event that this is a non-recoverable error when we try and replay we'll hit it again and it will
            // be thrown upwards
            // Release the write transaction before the potentially slow synchronous DLQ send so other writers can
            // proceed. If abort fails, the transaction is uncertain and this event must not advance to the DLQ.
            try {
                abort();
            } catch (RuntimeException abortError) {
                logProjectionError(event, e);
                FusekiKafka.LOG.error(
                        "[{}] Failed to abort write transaction after event failure; transaction state is indeterminate "
                                + "so the event has NOT been sent to the DLQ and polling will stop", this.topicNames,
                        abortError);
                e.addSuppressed(abortError);
                throw e;
            }
            if (!sendToDlq(event, e)) {
                throw e;
            }
            replayUncommitted(sink);
        }
    }

    /**
     * Tries to send an event to the DLQ indicating whether that happened successfully or not
     *
     * @param event Event
     * @param e     Error processing the event
     * @return True if sent to DLQ successfully, false otherwise
     */
    protected final boolean sendToDlq(Event<Bytes, RdfPayload> event, Exception e) {
        Throwable rootCause = FusekiSink.rootCause(e);
        String reason = buildReason(e, rootCause);
        List<EventHeader> dlqHeaders = new ArrayList<>();
        dlqHeaders.add(DLQ_EXEC_PATH_HEADER);
        dlqHeaders.add(new Header(DEAD_LETTER_REASON, reason));

        logProjectionError(event, e);
        // If input event was Kafka add the input event information to the DLQ headers
        if (event instanceof KafkaEvent<Bytes, RdfPayload> kafkaEvent) {
            ConsumerRecord<Bytes, RdfPayload> consumerRecord = kafkaEvent.getConsumerRecord();

            // If input event was Kafka include Kafka source information
            dlqHeaders.add(new Header(DEAD_LETTER_SOURCE_TOPIC, consumerRecord.topic()));
            dlqHeaders.add(new Header(DEAD_LETTER_SOURCE_PARTITION, Integer.toString(consumerRecord.partition())));
            dlqHeaders.add(new Header(DEAD_LETTER_SOURCE_OFFSET, Long.toString(consumerRecord.offset())));
        }

        // Try to send to DLQ if configured
        if (this.dlq == null) {
            return false;
        }

        try {
            dlqHeaders.add(new Header(DEAD_LETTER_EXCEPTION_CLASS, e.getClass().getName()));
            dlqHeaders.add(new Header(DEAD_LETTER_ROOT_CAUSE, rootCauseMessage(rootCause)));
            dlqHeaders.add(new Header(DEAD_LETTER_ROOT_CAUSE_CLASS, rootCause.getClass().getName()));
            this.dlq.send(event.addHeaders(dlqHeaders.stream()));
            return true;
        } catch (Exception dlqError) {
            // NB - The DLQ failure could be itself a nested error so build a full error reason to ensure the logs
            //      fully report what went wrong
            //      Also in the case of the input being a Kafka Event log the input event partition and offset to aid
            //      tracking down the offending input event and its data source
            String dlqFailureReason = buildReason(dlqError, FusekiSink.rootCause(dlqError));
            if (event instanceof KafkaEvent<Bytes, RdfPayload> kafkaEvent) {
                FusekiKafka.LOG.warn("[{}] Failed to send event to DLQ (Input Event was Partition {} Offset {}): {}",
                                     this.topicNames, kafkaEvent.getConsumerRecord().partition(),
                                     kafkaEvent.getConsumerRecord().offset(), dlqFailureReason);
            } else {
                FusekiKafka.LOG.warn("[{}] Failed to send event to DLQ: {}", this.topicNames, dlqFailureReason);
            }
        }
        return false;
    }

    private void logProjectionError(Event<Bytes, RdfPayload> event, Throwable e) {
        Throwable rootCause = FusekiSink.rootCause(e);
        String reason = buildReason(e, rootCause);
        if (event instanceof KafkaEvent<Bytes, RdfPayload> kafkaEvent) {
            ConsumerRecord<Bytes, RdfPayload> consumerRecord = kafkaEvent.getConsumerRecord();
            FusekiKafka.LOG.error("[{}] Partition {} Offset {}: {} [exceptionClass={}, rootCauseClass={}, rootCauseMessage={}]",
                                  consumerRecord.topic(), consumerRecord.partition(), consumerRecord.offset(), reason,
                                  e.getClass().getName(), rootCause.getClass().getName(), rootCause.getMessage(), e);
        } else {
            FusekiKafka.LOG.error("[{}] Malformed Event: {} [reason={}, exceptionClass={}, rootCauseClass={}, rootCauseMessage={}]",
                                  topicNames, event, reason, e.getClass().getName(), rootCause.getClass().getName(),
                                  rootCause.getMessage(), e);
        }
    }

    private static String buildReason(Throwable error, Throwable rootCause) {
        String topLevelMessage = error.getMessage();
        StringBuilder message = new StringBuilder();
        if (StringUtils.isNotBlank(topLevelMessage)) {
            message.append(topLevelMessage);
        } else {
            message.append(error.getClass().getSimpleName());
        }

        if (rootCause != error && !reasonIncludesRootCause(topLevelMessage, rootCause)) {
            FusekiSink.appendRootCause(message, rootCause);
        }
        return message.toString();
    }

    private static boolean reasonIncludesRootCause(String reason, Throwable rootCause) {
        if (StringUtils.isBlank(reason)) {
            return false;
        }

        String rootCauseMessage = rootCause.getMessage();
        return reason.contains(rootCause.getClass().getSimpleName()) ||
                reason.contains(rootCause.getClass().getName()) ||
                StringUtils.isNotBlank(rootCauseMessage) && reason.contains(rootCauseMessage);
    }

    private static String rootCauseMessage(Throwable rootCause) {
        return StringUtils.defaultIfBlank(rootCause.getMessage(), rootCause.getClass().getSimpleName());
    }

    /**
     * Replays preceding events after the failed transaction has been aborted
     * <p>
     * This is called after aborting a failed transaction. Prior uncommitted events that applied cleanly are replayed
     * to ensure their data is not lost.
     * </p>
     * <p>
     * If the processing failed due to some non-recoverable error in the target sink this method does no error handling
     * so the fatal error would bubble upwards back into {@link #project(Event, Sink)} and be thrown upwards causing the
     * projection to abort.
     * </p>
     *
     * @param sink The destination sink
     */
    @SuppressWarnings("unchecked")
    protected final void replayUncommitted(Sink<Event<Bytes, RdfPayload>> sink) {
        // Replay the intervening events and commit immediately as we know up to this point of the events we could
        // apply them successfully
        if (!this.eventsSinceLastCommit.isEmpty()) {
            startTransactionIfNeeded();
            FusekiKafka.LOG.info("[{}] Replaying {} uncommitted events", this.topicNames,
                                 this.eventsSinceLastCommit.size());
            for (Event<?, ?> event : this.eventsSinceLastCommit) {
                sink.send((Event<Bytes, RdfPayload>) event);
            }
        }

        // Do internal commit to reset our state regardless
        this.commit();
    }

    /**
     * Aborts the ongoing transaction (if any)
     */
    protected final void abort() {
        // Abort the ongoing transaction as failure to process an event has left us in an indeterminate state
        if (this.dataset.isInTransaction()) {
            FusekiKafka.LOG.warn("[{}] Aborting write transaction due to prior failure", this.topicNames);
            this.dataset.abort();
        }
    }

    /**
     * Commits the ongoing transaction if we've reached an appropriate point to do so
     * <p>
     * See class level Javadoc - {@link FusekiProjector} - for discussion on the batching behaviour.
     * </p>
     *
     * @param event Current event
     */
    protected void commitTransactionIfNeeded(Event<Bytes, RdfPayload> event) {
        // Calculate how long since we last committed
        Duration elapsed = Duration.ofMillis(System.currentTimeMillis() - this.lastCommitTime);

        // Track current batch size as we go to avoid repeatedly recalculating it
        long eventSizeBytes = event.value().sizeInBytes();
        this.currentBatchSizeBytes += eventSizeBytes;
        // Every event of the batch is held parsed until the commit, and a parsed event has a fixed memory cost, so a
        // very small event counts for more than its bytes
        this.currentBatchChargedBytes += Math.max(eventSizeBytes, SysJenaKafka.MIN_EVENT_BATCH_BYTES);

        if (commitAfterExternalPatch(event) ||
                commitWhenBatchingDisabled() ||
                commitWhenBatchSizeBytesExceeded() ||
                commitWhenBatchSizeReachedWithoutBufferedEvents() ||
                commitWhenMaxTransactionDurationExceeded(elapsed)) {
            return;
        }

        updateLagAwareBatchingState();
    }

    private boolean commitAfterExternalPatch(Event<Bytes, RdfPayload> event) {
        if (!event.value().isPatch() || this.dataset.isInTransaction()) {
            return false;
        }

        // Just processed an RDF Patch that committed the transaction for us
        // Need to call our own commit() now or our state will be incorrect
        FusekiKafka.LOG.debug("[{}] Committing due to previous RDF patch event committing", this.topicNames);
        this.commit();
        return true;
    }

    private boolean commitWhenBatchingDisabled() {
        if (this.batchSize != 1) {
            return false;
        }

        // No batching enabled, always commit immediately
        FusekiKafka.LOG.trace("[{}] Committing due to batching disabled", this.topicNames);
        this.commit();
        return true;
    }

    private boolean commitWhenBatchSizeBytesExceeded() {
        if (this.currentBatchChargedBytes <= this.batchSizeBytes) {
            return false;
        }

        // We've exceeded the batch size bytes threshold
        if (FusekiKafka.LOG.isDebugEnabled()) {
            FusekiKafka.LOG.debug("[{}] Committing due to exceeding max batch size in bytes threshold ({})",
                                  this.topicNames, byteCountToDisplaySize(this.currentBatchSizeBytes));
        }
        this.commit();
        return true;
    }

    private boolean commitWhenBatchSizeReachedWithoutBufferedEvents() {
        if (this.highLagDetected || this.eventsSinceLastCommit.size() < this.batchSize || this.source.availableImmediately()) {
            return false;
        }

        // Reached batch size and NOT high lag detected
        // When in high lag mode we ignore the batch size (in terms of number of events) and prefer batch size in
        // terms of event size in bytes, provided events are generally small so this almost certainly leads to
        // larger batches and lets us catch up on the high lag faster
        // All in-memory events consumed so commit now
        FusekiKafka.LOG.debug("[{}] Committing due to exceeding batch size ({}) and no buffered events available",
                              this.topicNames, this.batchSize);
        this.commit();
        return true;
    }

    private boolean commitWhenMaxTransactionDurationExceeded(Duration elapsed) {
        if (elapsed.compareTo(this.maxTransactionDuration) < 0) {
            return false;
        }

        // This can happen if we have a slow low volume producer writing to the input topics, this can cause the
        // projector to never hit zero events remaining and means that we would otherwise leave the transaction
        // open far longer than we should.  This both impacts our memory usage, and delays new data appearing in
        // the graph which is a bad user experience.
        FusekiKafka.LOG.warn(
                "[{}] Committing due to exceeding maximum transaction duration ({}), this is most likely caused by a slow low volume producer writing to these topics.",
                this.topicNames, this.maxTransactionDuration);
        this.commit();
        return true;
    }

    private void updateLagAwareBatchingState() {
        if (this.lowVolumeDetected) {
            return;
        }

        // Batch size not reached BUT we could be caught up with the Kafka topic(s) i.e. zero lag
        // We DON'T do this when in low volume mode as we're likely caught up fairly frequently, and we're
        // trying to avoid having lots of small batches
        Long remaining = this.source.remaining();
        if (remaining == null) {
            return;
        }
        if (remaining == 0L) {
            commitWhenCaughtUp();
            return;
        }

        enableHighLagBatchingModeIfNeeded(remaining);
    }

    private void commitWhenCaughtUp() {
        FusekiKafka.LOG.info("[{}] Completely up to date with Kafka topic(s)", this.topicNames);
        this.commit();

        if (this.highLagDetected) {
            FusekiKafka.LOG.info("[{}] Lag is now zero, disabling high lag batching mode for these topics",
                                 this.topicNames);
            this.highLagDetected = false;
        }
    }

    private void enableHighLagBatchingModeIfNeeded(long remaining) {
        if (this.highLagDetected || remaining <= this.highLagThreshold) {
            return;
        }

        // Our outstanding lag is above our configured high lag threshold so for the time being want to
        // batch based on size of events in bytes, rather than number of events, as provided events are
        // small that leads to larger batches and fewer transactions, thus letting us catch up sooner
        FusekiKafka.LOG.info("[{}] Lag is currently {}, switching to high lag batching mode for these topics",
                             this.topicNames, remaining);
        this.highLagDetected = true;
    }

    /**
     * Starts a new transaction if we aren't already in one
     */
    protected final void startTransactionIfNeeded() {
        // Start a new write transaction if we aren't currently in one
        if (!this.dataset.isInTransaction()) {
            this.dataset.begin(TxnType.WRITE);
            FusekiKafka.LOG.debug("[{}] Started new write transaction for incoming Kafka Events", this.topicNames);
        }
    }

    /**
     * Materialises the values of the event, a {@link RdfPayloadException} will be thrown if the event has a malformed
     * payload
     * <p>
     * {@link RdfPayloadException}'s are handled in our main {@link #project(Event, Sink)} method.
     * </p>
     *
     * @param event Event
     * @throws RdfPayloadException Thrown if the event has a malformed payload
     */
    protected final void materialiseValue(Event<Bytes, RdfPayload> event) {
        if (event.value().isDataset()) {
            event.value().getDataset();
        } else {
            event.value().getPatch();
        }
    }

    /**
     * Commits the current transaction and updates our internal state used by {@link #commitTransactionIfNeeded(Event)}
     * to decide if this method should be called.
     */
    protected final void commit() {
        // Commit changes to the dataset
        this.lastCommitTime = System.currentTimeMillis();
        FusekiKafka.LOG.debug("[{}] Committing write transaction for {} Kafka events", this.topicNames,
                              this.eventsSinceLastCommit.size());
        if (this.dataset.isInTransaction()) {
            this.dataset.commit();
        }

        // Assuming that succeeds tell the event source that the events were processed, this will cause any offsets to
        // be committed
        source.processed(this.eventsSinceLastCommit);

        // Log where we've got to with Kafka offsets when applicable
        Map<TopicPartition, OffsetAndMetadata> committedOffsets = KafkaEventSource.determineCommitOffsetsFromEvents(
                this.eventsSinceLastCommit);
        if (MapUtils.isNotEmpty(committedOffsets)) {
            StringBuilder offsetLogMessage = new StringBuilder();
            offsetLogMessage.append("[").append(this.topicNames).append("] Processed up to offsets: ");
            for (Map.Entry<TopicPartition, OffsetAndMetadata> offset : committedOffsets.entrySet()) {
                offsetLogMessage.append(offset.getKey().topic())
                                .append('-')
                                .append(offset.getKey().partition())
                                .append('=')
                                .append(offset.getValue().offset())
                                .append(", ");
            }
            offsetLogMessage.delete(offsetLogMessage.length() - 2, offsetLogMessage.length());
            offsetLogMessage.append(" (")
                            .append(String.format("%,d", this.eventsSinceLastCommit.size()))
                            .append(" events");
            if (this.currentBatchSizeBytes > 0) {
                offsetLogMessage.append(", ").append(byteCountToDisplaySize(this.currentBatchSizeBytes));
            }
            offsetLogMessage.append(")");
            FusekiKafka.LOG.info("{}", offsetLogMessage);
        }

        // Track the sizes of batches to help detect low volume conditions
        // Only detect this once we have sufficient number of batches observed
        this.recentBatchSizes.addValue(this.eventsSinceLastCommit.size());
        if (this.recentBatchSizes.getN() >= recentBatchSizeWindow) {
            long avgBatchSize = Math.round(this.recentBatchSizes.getMean());
            if (!this.lowVolumeDetected && avgBatchSize <= lowVolumeBatchSizeThreshold) {
                FusekiKafka.LOG.info(
                        "[{}] Average batch size is currently {}, switching to low volume batching mode for these topics",
                        this.topicNames, avgBatchSize);
                this.lowVolumeDetected = true;
            } else if (this.lowVolumeDetected && avgBatchSize > lowVolumeBatchSizeThreshold) {
                FusekiKafka.LOG.info(
                        "[{}] Average batch size increased to {}, disabling low volume batching mode for these topics",
                        this.topicNames, avgBatchSize);
                this.lowVolumeDetected = false;
            }
        }

        // Reset our state ready for next batch
        this.eventsSinceLastCommit.clear();
        this.currentBatchSizeBytes = 0L;
        this.currentBatchChargedBytes = 0L;
    }

    /**
     * Converts a byte count into a human-readable form
     *
     * @param sizeInBytes Size in bytes
     * @return Human-readable form of byte count
     */
    static String byteCountToDisplaySize(long sizeInBytes) {
        Pair<Double, String> parsed = RuntimeInfo.parseMemory(sizeInBytes);
        return String.format("%.2f %s", parsed.getLeft(), parsed.getRight());
    }

    @Override
    public void stalled(Sink<Event<Bytes, RdfPayload>> sink) {
        if (this.dataset.isInTransaction()) {
            // If we're in a transaction then we have pending uncommitted changes and should commit upon a stall
            // occurring
            // A stall means that there's no new events available from Kafka, i.e. we're caught up, or we're not
            // currently connected to Kafka.  This latter case might be a transient error but as we don't know which
            // case we've encountered, nor in the latter case when it might resolve, safer to commit the open
            // transaction for now and start a new one as and when we start receiving new data again.
            FusekiKafka.LOG.warn(
                    "[{}] Committing due to stall, either no new events are currently available for these topic(s) or the connection to Kafka was lost",
                    this.topicNames);
            this.commit();
        }

        // A pause may have been requested while events were still flowing, in which case this is
        // the first opportunity to honour it. The commit above ensures there is no in-flight
        // transaction before we block. Note that the driver only calls this on the FIRST of a run
        // of consecutive stalls, so a projector that stalled some time ago observes a pause
        // request via idle() instead.
        awaitResumeIfPaused();
    }

    @Override
    public void idle(Sink<Event<Bytes, RdfPayload>> sink) {
        // Called by the driver on every poll that yields no events, so this is how a projector on
        // a quiet topic notices a pause request. Deliberately cheap: awaitResumeIfPaused() returns
        // immediately unless a pause has actually been requested.
        awaitResumeIfPaused();
    }

    /**
     * Requests that the projector pause at its next safe point (between events).
     * <p>
     * Non-blocking. The projector will commit any in-flight batch and then stay at its pause point, projecting nothing
     * further, until {@link #requestResume()} is called. Use {@code isAtPausePoint()} or {@code FKS.waitForPause(...)}
     * to wait for the projector to actually reach the pause point.
     * <p>
     * If the event source is a {@link PausableEventSource} (e.g. a Kafka source) it is paused too, and the projector
     * does not block: the driver keeps polling the paused source, which delivers nothing but stays connected, so a
     * Kafka consumer remains in its consumer group however long the pause lasts. Otherwise the projector thread blocks
     * on {@link #pauseMonitor} until resumed.
     * <p>
     * Calling this from a thread other than the projector thread is required — the projector thread itself is the one
     * that observes the flag.
     */
    public void requestPause() {
        // Pause the source BEFORE the projector thread can observe the pause request. The projector only reaches its
        // pause point from stalled()/idle(), i.e. after a poll that returned nothing, so once it sees the request every
        // later poll is already paused and can't deliver another event after the pause has been acknowledged.
        if (this.source instanceof PausableEventSource<?, ?> pausable) {
            pausable.pause();
        }
        synchronized (pauseMonitor) {
            if (!this.paused) {
                this.paused = true;
                // Not at the pause point until the projector thread has committed and confirmed it
                this.atPausePoint = false;
            }
            pauseMonitor.notifyAll();
        }
        FusekiKafka.LOG.info("[{}] Pause requested", this.topicNames);
    }

    /**
     * Releases a previously requested pause. The projector resumes processing from where it was blocked at the pause
     * point. Idempotent — safe to call when not paused.
     */
    public void requestResume() {
        // The reverse order to requestPause(): leave the pause point before the source can deliver events again
        synchronized (pauseMonitor) {
            this.paused = false;
            if (this.source instanceof PausableEventSource<?, ?>) {
                // The projector thread isn't blocked, so it won't clear this itself
                this.atPausePoint = false;
            }
            pauseMonitor.notifyAll();
        }
        if (this.source instanceof PausableEventSource<?, ?> pausable) {
            pausable.resume();
        }
        FusekiKafka.LOG.info("[{}] Resume requested", this.topicNames);
    }

    /**
     * Clears the pause point flag when the projector is about to project an event
     */
    private void leavePausePoint() {
        if (this.atPausePoint) {
            synchronized (pauseMonitor) {
                this.atPausePoint = false;
            }
        }
    }

    /**
     * Called by the projector thread on entry to {@link #project(Event, Sink)}, {@link #stalled(Sink)} and
     * {@link #idle(Sink)}. If a pause has been requested, commits any in-flight Jena transaction so the dataset is
     * idle, then marks the projector as at its pause point. For a {@link PausableEventSource} it then returns (see
     * {@link #requestPause()}), otherwise it blocks until resumed.
     * <p>
     * {@link #idle(Sink)} is what makes a pause reachable on a quiet topic: events may never arrive to trigger
     * {@link #project(Event, Sink)}, and {@link #stalled(Sink)} is only called on the first of a run of consecutive
     * stalls.
     */
    private void awaitResumeIfPaused() {
        if (!this.paused) return;

        // Commit any in-flight batch BEFORE blocking so that callers (typically a restore
        // handler) see an idle dataset with no open Jena transaction.
        if (this.dataset.isInTransaction()) {
            FusekiKafka.LOG.info("[{}] Committing in-flight batch before entering pause",
                                 this.topicNames);
            commit();
        }

        if (this.source instanceof PausableEventSource<?, ?>) {
            // Don't block: the driver must keep polling the paused source so that it stays connected, e.g. a Kafka
            // consumer that isn't polled for max.poll.interval.ms is removed from its consumer group. The paused
            // source delivers no events, so the driver keeps calling idle(), which keeps us at the pause point.
            synchronized (pauseMonitor) {
                if (this.paused && !this.atPausePoint) {
                    this.atPausePoint = true;
                    FusekiKafka.LOG.info("[{}] Projector paused; event source kept connected until resume",
                                         this.topicNames);
                }
            }
            return;
        }

        synchronized (pauseMonitor) {
            this.atPausePoint = true;
            try {
                FusekiKafka.LOG.info("[{}] Projector paused; waiting for resume", this.topicNames);
                while (this.paused) {
                    pauseMonitor.wait();
                }
                FusekiKafka.LOG.info("[{}] Projector resuming after pause", this.topicNames);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                FusekiKafka.LOG.warn("[{}] Projector pause-wait interrupted; resuming",
                                     this.topicNames);
            } finally {
                this.atPausePoint = false;
            }
        }
    }
}
