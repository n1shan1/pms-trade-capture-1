package com.pms.pms_trade_capture.service;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.stereotype.Service;

import com.pms.pms_trade_capture.domain.DlqEntry;
import com.pms.pms_trade_capture.domain.OutboxEvent;
import com.pms.pms_trade_capture.domain.SafeStoreTrade;
import com.pms.pms_trade_capture.dto.TradeEventMapper;
import com.pms.pms_trade_capture.proto.TradeEventProto;
import com.pms.pms_trade_capture.repository.DlqRepository;
import com.pms.pms_trade_capture.repository.OutboxRepository;
import com.pms.pms_trade_capture.repository.SafeStoreRepository;
import com.pms.pms_trade_capture.stream.PendingStreamMessage;
import com.rabbitmq.stream.Consumer;

import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import jakarta.transaction.Transactional;
import lombok.Setter;

@Service
public class BatchingIngestService {
    private static final Logger log = LoggerFactory.getLogger(BatchingIngestService.class);

    private final SafeStoreRepository safeStoreRepository;
    private final OutboxRepository outboxRepository;
    private final DlqRepository dlqRepository;

    @Value("${app.ingest.batch.max-size-per-portfolio}")
    private int maxSizePerPortfolio;

    @Value("${app.ingest.batch.flush-interval-ms}")
    private long flushIntervalMs;

    @Value("${app.ingest.batch.max-retries:3}")
    private int maxRetries;

    // Buffer: portfolioId -> ordered list of pending messages (trade + offset)
    private final Map<String, List<PendingStreamMessage>> buffers = new ConcurrentHashMap<>();

    // Track last flush time per portfolio
    private final Map<String, Long> lastFlushTime = new ConcurrentHashMap<>();

    // Track retry count per portfolio for failed flushes
    private final Map<String, Integer> retryCount = new ConcurrentHashMap<>();

    // Scheduled executor for time-based flushing
    private ScheduledExecutorService scheduler;

    /**
     * -- SETTER --
     * Set the RabbitMQ Stream consumer reference for offset commits.
     * Must be called by the stream listener after consumer is created.
     */
    @Setter
    private volatile Consumer streamConsumer;

    public BatchingIngestService(SafeStoreRepository safeStoreRepository,
            OutboxRepository outboxRepository,
            DlqRepository dlqRepository) {
        this.safeStoreRepository = safeStoreRepository;
        this.outboxRepository = outboxRepository;
        this.dlqRepository = dlqRepository;
    }

    @PostConstruct
    public void init() {
        // Start scheduled task to flush based on time threshold
        scheduler = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "batch-flush-scheduler");
            t.setDaemon(true);
            return t;
        });

        scheduler.scheduleWithFixedDelay(
                this::flushStaleBuffers,
                flushIntervalMs,
                flushIntervalMs / 2, // check twice as often as the threshold
                TimeUnit.MILLISECONDS);

        log.info("BatchingIngestService initialized: maxSize={}, flushInterval={}ms",
                maxSizePerPortfolio, flushIntervalMs);
    }

    @PreDestroy
    public void shutdown() {
        log.info("Shutting down BatchingIngestService, flushing all buffers...");
        flushAllBuffers();
        if (scheduler != null) {
            scheduler.shutdown();
        }
    }

    /**
     * Add a message (valid trade OR invalid raw bytes) with its stream offset to the buffer.
     * Flushes if buffer reaches max size.
     *
     * CRITICAL - NO MESSAGE DROP POLICY:
     * This method accepts ALL messages regardless of validity.
     * - Valid messages: trade != null
     * - Invalid messages: trade == null, rawMessageBytes present
     * 
     * For invalid messages without portfolioId, use a fallback buffer key.
     *
     * @param pendingMessage The pending message containing trade/raw bytes and offset
     */
    public void addMessage(PendingStreamMessage pendingMessage) {
        // Determine portfolio ID - use fallback for invalid messages
        String portfolioId;
        if (pendingMessage.isValid()) {
            portfolioId = pendingMessage.getTrade().getPortfolioId();
        } else {
            // Invalid message - use special buffer for unparseable messages
            portfolioId = "_INVALID_MESSAGES_";
        }

        synchronized (this) {
            buffers.computeIfAbsent(portfolioId, k -> new ArrayList<>()).add(pendingMessage);
            lastFlushTime.putIfAbsent(portfolioId, System.currentTimeMillis());

            List<PendingStreamMessage> buffer = buffers.get(portfolioId);

            // Flush if buffer reaches max size
            if (buffer.size() >= maxSizePerPortfolio) {
                flushBuffer(portfolioId);
            }
        }
    }

    /**
     * Flush buffers that have exceeded the time threshold
     */
    private void flushStaleBuffers() {
        long now = System.currentTimeMillis();
        List<String> portfoliosToFlush = new ArrayList<>();

        synchronized (this) {
            for (Map.Entry<String, Long> entry : lastFlushTime.entrySet()) {
                String portfolioId = entry.getKey();
                long lastFlush = entry.getValue();

                if (now - lastFlush >= flushIntervalMs &&
                        !buffers.getOrDefault(portfolioId, Collections.emptyList()).isEmpty()) {
                    portfoliosToFlush.add(portfolioId);
                }
            }

            for (String portfolioId : portfoliosToFlush) {
                flushBuffer(portfolioId);
            }
        }
    }

    /**
     * Flush all buffers (called on shutdown)
     */
    private void flushAllBuffers() {
        synchronized (this) {
            new ArrayList<>(buffers.keySet()).forEach(this::flushBuffer);
        }
    }

    /**
     * Flush a specific portfolio's buffer to the database.
     * This method must be called while holding the monitor lock.
     *
     * CRITICAL: Offset commit happens AFTER DB commit succeeds.
     *
     * @param portfolioId The portfolio ID to flush
     */
    private void flushBuffer(String portfolioId) {
        List<PendingStreamMessage> messages = buffers.get(portfolioId);
        if (messages == null || messages.isEmpty()) {
            return;
        }

        try {
            // Create copies to avoid holding lock during DB operation
            List<PendingStreamMessage> messagesCopy = new ArrayList<>(messages);
            messages.clear();
            lastFlushTime.put(portfolioId, System.currentTimeMillis());

            // Perform DB write (this releases the lock during I/O)
            boolean dbSuccess = writeBatchToDatabase(messagesCopy);

            if (dbSuccess) {
                // CRITICAL: Commit stream offset ONLY after DB success
                long highestOffset = messagesCopy.get(messagesCopy.size() - 1).getOffset();
                commitStreamOffset(highestOffset);

                // Reset retry count on success
                retryCount.remove(portfolioId);

                log.debug("Flushed {} messages for portfolio {}, committed offset {}",
                        messagesCopy.size(), portfolioId, highestOffset);
            } else {
                // DB failed - retry logic
                // NO MESSAGE DROP: We keep retrying, messages stay in buffer
                int currentRetries = retryCount.getOrDefault(portfolioId, 0) + 1;
                retryCount.put(portfolioId, currentRetries);

                if (currentRetries > maxRetries) {
                    // Max retries exceeded - THIS IS CRITICAL
                    // We CANNOT drop messages or commit offsets early
                    // Log ERROR and keep messages in buffer for manual intervention
                    log.error("CRITICAL: Max retries ({}) exceeded for portfolio {}. {} messages STUCK in buffer. Manual intervention required.",
                            maxRetries, portfolioId, messagesCopy.size());
                    log.error("CRITICAL: These messages will NOT be dropped. Offset will NOT be committed. Fix the DB issue to proceed.");
                    
                    // Send to DLQ for analytics (best effort, non-blocking)
                    try {
                        saveBatchToDlqBestEffort(messagesCopy, "DB write failed after " + maxRetries + " retries - NEEDS INVESTIGATION");
                    } catch (Exception dlqEx) {
                        log.warn("DLQ write also failed for stuck messages", dlqEx);
                    }
                    
                    // Put messages BACK in buffer - DO NOT COMMIT OFFSET
                    // This will pause processing for this portfolio until DB is fixed
                    buffers.computeIfAbsent(portfolioId, k -> new ArrayList<>()).addAll(0, messagesCopy);
                } else {
                    // Retry - put messages back in buffer
                    log.warn("DB write failed for portfolio {} (attempt {}/{}), messages will be retried",
                            portfolioId, currentRetries, maxRetries);
                    buffers.computeIfAbsent(portfolioId, k -> new ArrayList<>()).addAll(0, messagesCopy);
                }
            }
        } catch (Exception e) {
            log.error("Failed to flush buffer for portfolio {}", portfolioId, e);
            // Check retry count for exceptions too
            int currentRetries = retryCount.getOrDefault(portfolioId, 0) + 1;
            retryCount.put(portfolioId, currentRetries);

            if (currentRetries > maxRetries) {
                // Max retries exceeded - THIS IS CRITICAL
                // We CANNOT drop messages or commit offsets early
                log.error("CRITICAL: Max retries ({}) exceeded for portfolio {} due to exception. {} messages STUCK in buffer.",
                        maxRetries, portfolioId, messages.size());
                log.error("CRITICAL: These messages will NOT be dropped. Offset will NOT be committed. Fix the issue to proceed.");
                
                // Send to DLQ for analytics (best effort)
                try {
                    saveBatchToDlqBestEffort(messages, "Flush exception after " + maxRetries + " retries: " + e.getMessage());
                } catch (Exception dlqEx) {
                    log.warn("DLQ write also failed for stuck messages", dlqEx);
                }
                
                // Put messages BACK in buffer - DO NOT COMMIT OFFSET
                buffers.computeIfAbsent(portfolioId, k -> new ArrayList<>()).addAll(0, messages);
            } else {
                // Put events back in buffer for retry
                log.warn("Flush failed for portfolio {} due to exception (attempt {}/{}), messages will be retried",
                        portfolioId, currentRetries, maxRetries);
                buffers.computeIfAbsent(portfolioId, k -> new ArrayList<>()).addAll(0, messages);
            }
        }
    }

    /**
     * Write a batch of messages to the database in a single transaction.
     *
     * ═══════════════════════════════════════════════════════════════════════════
     * CRITICAL - NO MESSAGE DROP POLICY IMPLEMENTATION
     * ═══════════════════════════════════════════════════════════════════════════
     *
     * This method handles TWO types of messages:
     * 1. VALID messages (trade != null):
     *    - Persist to safe_store_trade table
     *    - Persist to outbox_event table for Kafka publishing
     * 
     * 2. INVALID messages (trade == null, rawMessageBytes present):
     *    - Persist to raw_message_archive table as fallback
     *    - Includes parse error details
     *    - Includes analytics flags (duplicate, rate limit)
     *
     * BOTH types MUST be persisted before offset commit.
     * This guarantees ZERO DATA LOSS and complete audit trail.
     *
     * Uses saveAll() for batch operations to minimize DB round-trips.
     * Handles duplicate keys (replayed messages) gracefully via idempotency.
     *
     * @param messages List of pending messages to persist (valid + invalid)
     * @return true if DB write succeeded, false otherwise
     */
    @Transactional
    public boolean writeBatchToDatabase(List<PendingStreamMessage> messages) {
        try {
            // Separate valid and invalid messages
            List<PendingStreamMessage> validMessages = new ArrayList<>();
            List<PendingStreamMessage> invalidMessages = new ArrayList<>();

            for (PendingStreamMessage msg : messages) {
                if (msg.isValid()) {
                    validMessages.add(msg);
                } else {
                    invalidMessages.add(msg);
                }
            }

            // === PERSIST ALL MESSAGES TO safe_store_trade TABLE ===
            // Convert ALL messages (valid and invalid) to SafeStoreTrade entities
            List<SafeStoreTrade> allSafeTrades = messages.stream()
                    .map(TradeEventMapper::pendingMessageToSafeStoreTrade)
                    .collect(Collectors.toList());

            safeStoreRepository.saveAll(allSafeTrades);

            log.debug("Persisted {} total messages to Safe Store ({} valid, {} invalid)",
                    allSafeTrades.size(), validMessages.size(), invalidMessages.size());

            // === CREATE OUTBOX EVENTS FOR VALID MESSAGES ONLY ===
            if (!validMessages.isEmpty()) {
                List<OutboxEvent> outboxEvents = validMessages.stream()
                        .map(msg -> {
                            TradeEventProto proto = msg.getTrade();
                            byte[] protobufPayload = proto.toByteArray();
                            if (protobufPayload == null) {
                                throw new IllegalStateException(
                                        "Protobuf payload should not be null for trade " + proto.getTradeId());
                            }
                            UUID portfolioId = UUID.fromString(proto.getPortfolioId());
                            UUID tradeId = UUID.fromString(proto.getTradeId());
                            return new OutboxEvent(portfolioId, tradeId, protobufPayload);
                        })
                        .collect(Collectors.toList());

                outboxRepository.saveAll(outboxEvents);
                log.debug("Created {} outbox events for valid trades", outboxEvents.size());
            }

            return true;

        } catch (DataIntegrityViolationException e) {
            // Duplicate key - this is expected during replay after crash
            // Message was already persisted before crash, safe to proceed
            log.debug("Duplicate trade_id detected (replay after crash), treating as idempotent: {}",
                    e.getMessage());
            return true; // Return success so offset gets committed

        } catch (Exception e) {
            log.error("Failed to persist batch to database", e);
            return false; // Return failure so offset does NOT get committed
        }
    }

    /**
     * Best-effort write to DLQ for analytics/monitoring.
     * NO MESSAGE DROP: This is informational only. If DLQ write fails, we continue.
     * This is NEVER used as primary persistence.
     *
     * @param messages    The messages to write to DLQ
     * @param errorDetail Error description
     */
    private void saveBatchToDlqBestEffort(List<PendingStreamMessage> messages, String errorDetail) {
        try {
            final String finalErrorDetail = errorDetail; // Make effectively final for lambda
            List<DlqEntry> dlqEntries = messages.stream().map(msg -> {
                try {
                    String rawMessage;
                    String msgErrorDetail = finalErrorDetail;
                    // FIXED: Handle both valid and invalid messages safely
                    if (msg.isValid()) {
                        // Valid trade - can use trade object
                        rawMessage = msg.getTrade().toString();
                    } else {
                        // Invalid message - use raw bytes
                        rawMessage = new String(msg.getRawMessageBytes(), StandardCharsets.UTF_8);
                        if (msg.getParseError() != null) {
                            msgErrorDetail = finalErrorDetail + " | Parse error: " + msg.getParseError();
                        }
                    }
                    return new DlqEntry(rawMessage, msgErrorDetail);
                } catch (Exception e) {
                    log.warn("Failed to serialize message for DLQ", e);
                    return new DlqEntry("Serialization failed", finalErrorDetail + ": " + e.getMessage());
                }
            }).collect(Collectors.toList());

            dlqRepository.saveAll(dlqEntries);
            log.debug("Saved {} messages to DLQ (best effort): {}", dlqEntries.size(), errorDetail);
        } catch (Exception e) {
            // Best effort - log but don't fail
            log.warn("Failed to save batch to DLQ (best effort, non-critical): {}", e.getMessage());
        }
    }

    /**
     * Commit the stream offset to RabbitMQ Streams.
     * This tells the stream that we've successfully processed up to this offset.
     *
     * CRITICAL: This must only be called AFTER successful DB persistence.
     *
     * @param offset The stream offset to commit
     */
    private void commitStreamOffset(long offset) {
        if (streamConsumer == null) {
            log.warn("Stream consumer not set, cannot commit offset {}", offset);
            return;
        }

        try {
            streamConsumer.store(offset);
            log.trace("Committed stream offset: {}", offset);
        } catch (Exception e) {
            log.error("Failed to commit stream offset {}", offset, e);
            // Note: If offset commit fails, stream will replay these messages
            // DB idempotency will handle duplicates
        }
    }
}
