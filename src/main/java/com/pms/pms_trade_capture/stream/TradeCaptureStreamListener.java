package com.pms.pms_trade_capture.stream;

import java.util.Arrays;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import com.google.protobuf.InvalidProtocolBufferException;
import com.pms.pms_trade_capture.config.RabbitStreamConfig;
import com.pms.pms_trade_capture.domain.DlqEntry;
import com.pms.pms_trade_capture.proto.TradeEventProto;
import com.pms.pms_trade_capture.repository.DlqRepository;
import com.pms.pms_trade_capture.service.BatchingIngestService;
import com.rabbitmq.stream.Consumer;
import com.rabbitmq.stream.Environment;
import com.rabbitmq.stream.OffsetSpecification;

import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;

/**
 * RabbitMQ Streams consumer for trade events using offset-based reliability.
 *
 * ═══════════════════════════════════════════════════════════════════════════
 * CRITICAL SYSTEM REQUIREMENT - NO MESSAGE DROP POLICY
 * ═══════════════════════════════════════════════════════════════════════════
 *
 * EVERY message received from RabbitMQ Streams MUST be persisted into the 
 * Safe Store database before offset commit. This includes:
 * - Valid messages → Full trade representation
 * - Invalid/malformed messages → Raw bytes with error details
 * - Duplicates → Stored again (DB idempotency handles dedup)
 * - Rate-limited messages → Still ingested (rate tracking is informational only)
 * - Unparseable messages → Raw fallback persistence
 *
 * SAFE STORE is the single source of truth for ALL incoming messages.
 * DLQ is ONLY a secondary sink for analytics, monitoring, and debugging.
 * DLQ failures MUST NEVER affect the ingestion pipeline correctness.
 *
 * OFFSET COMMIT RULES:
 * - Offsets are committed ONLY after Safe Store persistence succeeds
 * - If Safe Store write fails, offset is NOT committed
 * - Replay allows Safe Store idempotency logic to handle duplicates
 * - No early commits to avoid replay (this would cause data loss)
 *
 * RATE LIMITING & DDOS PROTECTION:
 * - Rate tracking is enabled for monitoring/alerting
 * - Metrics are incremented for anomaly detection
 * - Warnings are logged for investigation
 * - BUT messages are NEVER dropped or skipped
 *
 * DUPLICATE DETECTION:
 * - Duplicate flagging for analytics purposes
 * - Metrics tracked for monitoring
 * - BUT duplicates are ALWAYS ingested into Safe Store
 * - Database idempotency handles deduplication at persistence layer
 *
 * ═══════════════════════════════════════════════════════════════════════════
 *
 * RabbitMQ Streams technical details:
 * - Stream offsets (long values, not deliveryTag)
 * - Explicit offset commits via consumer.store(offset)
 * - Crash recovery via offset replay
 * - Streams are append-only logs (like Kafka topics)
 * - Multiple consumers can read independently
 * - Ordering is guaranteed per stream partition
 * - Messages are not removed after consumption
 * - Consumers track their own offset
 *
 * Architecture:
 * - Consumes Protobuf-serialized TradeEventProto messages (or raw bytes if unparseable)
 * - Extracts stream offset from message context
 * - Creates PendingStreamMessage (valid trade OR raw bytes + offset)
 * - Routes to BatchingIngestService for Safe Store persistence
 * - Also writes to DLQ for analytics (best effort, failures tolerated)
 * - Named consumer allows resuming from last committed offset
 *
 * Crash Safety:
 * - Messages are buffered with offsets in BatchingIngestService
 * - Offsets are committed ONLY after successful Safe Store persistence
 * - If crash occurs before offset commit:
 *   * Stream replays from last committed offset
 *   * Safe Store idempotency handles duplicate trade_ids
 *   * No data is lost, no gaps in audit trail
 *
 * Ordering:
 * - Simulator routes all trades for a portfolio to same partition
 * - Stream guarantees FIFO per partition
 * - Single-threaded consumer preserves order
 * - BatchingIngestService maintains order within portfolio buffers
 * - Result: Strict per-portfolio ordering end-to-end
 */
@Component
public class TradeCaptureStreamListener {

    private static final Logger log = LoggerFactory.getLogger(TradeCaptureStreamListener.class);

    private final Environment streamEnvironment;
    private final RabbitStreamConfig streamConfig;
    private final BatchingIngestService batchingIngestService;
    private final DlqRepository dlqRepository;

    private Consumer consumer;

    // Monitoring & Analytics Configuration (does NOT affect message ingestion)
    @Value("${app.ddos-protection.rate-limit.window-ms:1000}")
    private long rateLimitWindowMs;

    @Value("${app.ddos-protection.rate-limit.max-messages-per-window:1000}")
    private int maxMessagesPerWindow;

    @Value("${app.ddos-protection.duplicate-cache.expiry-ms:300000}")
    private long duplicateCacheExpiryMs;

    // Analytics tracking (for monitoring only - does NOT block ingestion)
    private final ConcurrentHashMap<Integer, Long> seenMessages = new ConcurrentHashMap<>();
    private final AtomicLong messageCount = new AtomicLong(0);
    private volatile long lastResetTime = System.currentTimeMillis();

    // Metrics for monitoring and alerting
    private final AtomicLong totalMessagesReceived = new AtomicLong(0);
    private final AtomicLong validMessagesIngested = new AtomicLong(0);
    private final AtomicLong invalidMessagesIngested = new AtomicLong(0);
    private final AtomicLong duplicatesFlagged = new AtomicLong(0);
    private final AtomicLong rateLimitExceededCount = new AtomicLong(0);
    private final AtomicLong dlqWriteFailures = new AtomicLong(0);

    // Cleanup scheduler for duplicate cache
    private final ScheduledExecutorService cleanupExecutor = Executors.newSingleThreadScheduledExecutor(r -> {
        Thread t = new Thread(r, "duplicate-cache-cleanup");
        t.setDaemon(true);
        return t;
    });

    public TradeCaptureStreamListener(Environment streamEnvironment,
            RabbitStreamConfig streamConfig,
            BatchingIngestService batchingIngestService,
            DlqRepository dlqRepository) {
        this.streamEnvironment = streamEnvironment;
        this.streamConfig = streamConfig;
        this.batchingIngestService = batchingIngestService;
        this.dlqRepository = dlqRepository;
    }

    @PostConstruct
    public void start() {
        // Start duplicate cache cleanup
        cleanupExecutor.scheduleAtFixedRate(this::cleanupExpiredDuplicates, 60, 60, TimeUnit.SECONDS);

        String streamName = streamConfig.getStreamName();
        String consumerName = streamConfig.getConsumerName();

        log.info("Starting RabbitMQ Stream consumer: stream={}, consumer={}",
                streamName, consumerName);

        try {
            // Declare the stream if it doesn't exist
            streamEnvironment.streamCreator().stream(streamName).create();

            // Create single named consumer with offset tracking
            consumer = streamEnvironment.consumerBuilder()
                    .stream(streamName)
                    .name(consumerName) // Single named consumer
                    .offset(OffsetSpecification.next()) // Resume from last committed offset
                    .messageHandler((context, message) -> {
                        // Extract stream offset from message context
                        long offset = context.offset();
                        byte[] body = message.getBodyAsBinary();
                        handleMessage(body, offset); //! JUMP
                    })
                    .build();

            // Register consumer with batching service for offset commits
            batchingIngestService.setStreamConsumer(consumer);

            log.info("RabbitMQ Stream consumer started successfully");
        } catch (Exception e) {
            log.error("Failed to start RabbitMQ Stream consumer", e);
            throw new RuntimeException("Failed to start stream consumer", e);
        }
    }

    @PreDestroy
    public void stop() {
        log.info("Stopping RabbitMQ Stream consumer...");
        cleanupExecutor.shutdown();
        if (consumer != null) {
            try {
                consumer.close();
                log.info("RabbitMQ Stream consumer stopped");
            } catch (Exception e) {
                log.error("Error stopping consumer", e);
            }
        }
    }

    /**
     * Cleanup expired duplicate message cache entries.
     */
    private void cleanupExpiredDuplicates() {
        long now = System.currentTimeMillis();
        seenMessages.entrySet().removeIf(entry -> now - entry.getValue() > duplicateCacheExpiryMs);
        log.debug("Cleaned up duplicate message cache, remaining entries: {}", seenMessages.size());

        // Log metrics periodically
        logMetrics();
    }

    /**
     * Log current metrics for monitoring.
     */
    private void logMetrics() {
        log.info("Stream Consumer Metrics - Total Received: {}, Valid: {}, Invalid: {}, Duplicates Flagged: {}, Rate Limit Exceeded: {}, DLQ Write Failures: {}",
                totalMessagesReceived.get(),
                validMessagesIngested.get(),
                invalidMessagesIngested.get(),
                duplicatesFlagged.get(),
                rateLimitExceededCount.get(),
                dlqWriteFailures.get());
    }

    /**
     * Handle incoming message from stream with its offset.
     *
     * ═══════════════════════════════════════════════════════════════════════════
     * CRITICAL - NO MESSAGE DROP POLICY IMPLEMENTATION
     * ═══════════════════════════════════════════════════════════════════════════
     *
     * This method GUARANTEES that EVERY message is sent to Safe Store for persistence.
     * 
     * Flow:
     * 1. Receive raw message bytes + offset
     * 2. Track analytics metrics (rate, duplicates) - informational only
     * 3. Attempt to parse Protobuf message
     * 4. Create PendingStreamMessage (valid trade OR raw bytes with error)
     * 5. Send to BatchingIngestService for Safe Store persistence
     * 6. Optionally send to DLQ for analytics (failures tolerated)
     * 7. Offset commit happens in BatchingIngestService AFTER Safe Store persistence
     *
     * NO early offset commits.
     * NO message dropping for rate limits.
     * NO message dropping for duplicates.
     * NO message dropping for parse errors.
     *
     * ALL messages MUST reach Safe Store before offset acknowledgment.
     *
     * @param messageBody Raw bytes from stream
     * @param offset      Stream offset for this message
     */
    private void handleMessage(byte[] messageBody, long offset) {
        totalMessagesReceived.incrementAndGet(); //get old value and increment

        // === ANALYTICS TRACKING (Informational Only - Does NOT block ingestion) ===
        
        // Check rate limit status (for monitoring/alerting only)
        boolean isRateLimitExceeded = !checkRateLimit();
        if (isRateLimitExceeded) {
            rateLimitExceededCount.incrementAndGet();
            log.warn("Rate limit exceeded at offset {} - Message will still be ingested", offset);
        }

        // Check for duplicate (for analytics only)
        boolean isDuplicate = false;
        int messageHash = Arrays.hashCode(messageBody);
        long now = System.currentTimeMillis();
        Long lastSeen = seenMessages.putIfAbsent(messageHash, now);
        if (lastSeen != null && now - lastSeen < duplicateCacheExpiryMs) {
            isDuplicate = true;
            duplicatesFlagged.incrementAndGet();
            log.debug("Duplicate message detected at offset {} - Message will still be ingested", offset);
        }

        // === MESSAGE PARSING & SAFE STORE INGESTION ===

        PendingStreamMessage pendingMessage = null;
        String dlqErrorDetail = null;

        try {
            // Attempt to parse Protobuf message
            TradeEventProto proto = TradeEventProto.parseFrom(messageBody);

            // Validate required fields
            if (proto.getPortfolioId().isEmpty() || proto.getTradeId().isEmpty()) {
                // Invalid but parseable - treat as invalid message
                String error = "Missing required fields (portfolioId or tradeId)";
                log.warn("Invalid trade event at offset {}: {}", offset, error);
                
                invalidMessagesIngested.incrementAndGet();
                dlqErrorDetail = error;
                
                // Create pending message for fallback persistence (raw bytes)
                pendingMessage = new PendingStreamMessage(
                    messageBody, offset, error, isDuplicate, isRateLimitExceeded
                );
            } else {
                // Valid message - normal processing
                validMessagesIngested.incrementAndGet();
                
                // Create pending message with parsed trade
                pendingMessage = new PendingStreamMessage(
                    proto, messageBody, offset, isDuplicate, isRateLimitExceeded
                );
                
                log.trace("Valid trade event at offset {}: portfolio={}, trade={}",
                        offset, proto.getPortfolioId(), proto.getTradeId());
            }

        } catch (InvalidProtocolBufferException e) {
            // Unparseable message - MUST still be ingested as raw bytes
            String error = "Invalid Protobuf: " + e.getMessage();
            log.error("Failed to parse Protobuf message at offset {}: {}", offset, error);
            
            invalidMessagesIngested.incrementAndGet();
            dlqErrorDetail = error;
            
            // Create pending message for fallback persistence (raw bytes)
            pendingMessage = new PendingStreamMessage(
                messageBody, offset, error, isDuplicate, isRateLimitExceeded
            );
            
        } catch (Exception e) {
            // Unexpected error - MUST still be ingested as raw bytes
            String error = "Processing error: " + e.getMessage();
            log.error("Unexpected error processing message at offset {}: {}", offset, error, e);
            
            invalidMessagesIngested.incrementAndGet();
            dlqErrorDetail = error;
            
            // Create pending message for fallback persistence (raw bytes)
            pendingMessage = new PendingStreamMessage(
                messageBody, offset, error, isDuplicate, isRateLimitExceeded
            );
        }

        // === CRITICAL: Send to Safe Store (Primary Persistence) ===
        // This MUST succeed before offset commit
        // BatchingIngestService will handle both valid trades and raw fallback messages
        if (pendingMessage != null) {
            try {
                batchingIngestService.addMessage(pendingMessage); //JUMP to BatchingIngestService
            } catch (Exception e) {
                // This is a CRITICAL error - message cannot be persisted to Safe Store
                // DO NOT commit offset - allow replay to retry
                log.error("CRITICAL: Failed to add message to Safe Store batch at offset {}. Offset will NOT be committed. Message will be replayed.", 
                         offset, e);
                return; // Exit without offset commit
            }
        }

        // === OPTIONAL: Send to DLQ (Secondary Analytics Sink) ===
        // DLQ writes are best-effort only
        // Failures are logged but do NOT affect Safe Store ingestion
        if (dlqErrorDetail != null) {
            try {
                saveToDlqBestEffort(messageBody, dlqErrorDetail);
            } catch (Exception e) {
                dlqWriteFailures.incrementAndGet();
                log.warn("DLQ write failed at offset {} - Safe Store ingestion continues normally", offset, e);
                // Continue - DLQ failure does NOT affect ingestion pipeline
            }
        }

        // Note: Offset commit happens in BatchingIngestService after Safe Store persistence
    }

    /**
     * Check if the current message rate exceeds configured limits.
     * This is for MONITORING ONLY - does NOT block message ingestion.
     * 
     * @return false if rate limit exceeded (for alerting), true otherwise
     */
    private boolean checkRateLimit() {
        long now = System.currentTimeMillis();
        if (now - lastResetTime > rateLimitWindowMs) {
            messageCount.set(0);
            lastResetTime = now;
        }
        return messageCount.incrementAndGet() <= maxMessagesPerWindow;
    }

    /**
     * Save invalid/unparseable messages to Dead Letter Queue for analytics.
     * 
     * IMPORTANT: This is BEST EFFORT ONLY and purely for analytics/debugging.
     * DLQ write failures do NOT affect Safe Store ingestion or offset commits.
     * DLQ is NOT a replacement for Safe Store - it's a secondary analytics sink.
     * 
     * If DLQ writes fail, we log the failure but continue normal processing.
     * The message is ALREADY being persisted to Safe Store (primary persistence).
     *
     * @param messageBody Original message bytes
     * @param errorDetail Error description
     */
    private void saveToDlqBestEffort(byte[] messageBody, String errorDetail) {
        try {
            String rawMessage = new String(messageBody);
            
            // Check if already in DLQ (avoid duplicate analytics entries)
            // Note: This check is for DLQ cleanliness only, NOT for ingestion control
            if (dlqRepository.existsByRawMessage(rawMessage)) {
                log.debug("Message already in DLQ, skipping duplicate DLQ write: {}", errorDetail);
                return;
            }

            DlqEntry entry = new DlqEntry(rawMessage, errorDetail);
            dlqRepository.save(entry);
            log.debug("Saved message to DLQ for analytics: {}", errorDetail);
            
        } catch (Exception e) {
            // DLQ write failed - log and continue
            // Safe Store ingestion is NOT affected
            dlqWriteFailures.incrementAndGet();
            log.warn("DLQ write failed (Safe Store ingestion continues normally): {}", errorDetail, e);
        }
    }
}
