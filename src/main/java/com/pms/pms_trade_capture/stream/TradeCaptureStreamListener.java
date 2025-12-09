package com.pms.pms_trade_capture.stream;

import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Arrays;
import java.util.HexFormat;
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

@Component
public class TradeCaptureStreamListener {

    private static final Logger log = LoggerFactory.getLogger(TradeCaptureStreamListener.class);

    private final Environment streamEnvironment;
    private final RabbitStreamConfig streamConfig;
    private final BatchingIngestService batchingIngestService;
    private final DlqRepository dlqRepository;
    private Consumer consumer;

    // monitoring & Analytics Configuration (does NOT affect message ingestion)
    @Value("${app.ddos-protection.rate-limit.window-ms:1000}")
    private long rateLimitWindowMs;

    @Value("${app.ddos-protection.rate-limit.max-messages-per-window:1000}")
    private int maxMessagesPerWindow;

    @Value("${app.ddos-protection.duplicate-cache.expiry-ms:300000}")
    private long duplicateCacheExpiryMs;

    // analytics tracking (for monitoring only, does NOT block ingestion)
    private final ConcurrentHashMap<Integer, Long> seenMessages = new ConcurrentHashMap<>();
    private final AtomicLong messageCount = new AtomicLong(0);
    private volatile long lastResetTime = System.nanoTime();
    private final Object rateLimitLock = new Object();

    // metrics for monitoring and alerting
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
        cleanupExecutor.scheduleAtFixedRate(this::cleanupExpiredDuplicates, 60, 60, TimeUnit.SECONDS);

        String streamName = streamConfig.getStreamName();
        String consumerName = streamConfig.getConsumerName();

        log.info("Starting RabbitMQ Stream consumer: stream={}, consumer={}",
                streamName, consumerName);

        try {

            streamEnvironment.streamCreator().stream(streamName).create();

            // single consumer with offset tracking
            consumer = streamEnvironment.consumerBuilder()
                    .stream(streamName)
                    .name(consumerName)
                    .offset(OffsetSpecification.next()) // last committed offset
                    .messageHandler((context, message) -> {
                        // stream offset from message context
                        long offset = context.offset();
                        byte[] body = message.getBodyAsBinary();
                        handleMessage(body, offset); //! JUMP
                    })
                    .build();

            // register consumer with batching service for offset commits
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

    //handle memory out of bouds exception
    private void cleanupExpiredDuplicates() {
        long now = System.currentTimeMillis();
        seenMessages.entrySet().removeIf(entry -> now - entry.getValue() > duplicateCacheExpiryMs);
        log.debug("Cleaned up duplicate message cache, remaining entries: {}", seenMessages.size());
        logMetrics();
    }


    private void logMetrics() {
        log.info("Stream Consumer Metrics - Total Received: {}, Valid: {}, Invalid: {}, Duplicates Flagged: {}, Rate Limit Exceeded: {}, DLQ Write Failures: {}",
                totalMessagesReceived.get(),
                validMessagesIngested.get(),
                invalidMessagesIngested.get(),
                duplicatesFlagged.get(),
                rateLimitExceededCount.get(),
                dlqWriteFailures.get());
    }


    private void handleMessage(byte[] messageBody, long offset) {
        totalMessagesReceived.incrementAndGet(); //get old value and increment

        //  rate limit chk status (for monitoring/alerting only)
        boolean isRateLimitExceeded = !checkRateLimit();
        if (isRateLimitExceeded) {
            rateLimitExceededCount.incrementAndGet();
            log.warn("Rate limit exceeded at offset {} - Message will still be ingested", offset);
        }

        // check for duplicate (for analytics)
        boolean isDuplicate = false;
        int messageHash = Arrays.hashCode(messageBody);
        long now = System.currentTimeMillis();
        Long lastSeen = seenMessages.putIfAbsent(messageHash, now);
        if (lastSeen != null && now - lastSeen < duplicateCacheExpiryMs) {
            isDuplicate = true;
            duplicatesFlagged.incrementAndGet();
            log.debug("Duplicate message detected at offset {} - Message will still be ingested", offset);
        }

        PendingStreamMessage pendingMessage = null;
        String dlqErrorDetail = null;

        try {
            // attempt to parse Protobuf message
            TradeEventProto proto = TradeEventProto.parseFrom(messageBody);

            // Validate required fields
            if (proto.getPortfolioId().isEmpty() || proto.getTradeId().isEmpty()) {
                // invalid but parseable - treat as invalid message
                String error = "Missing required fields (portfolioId or tradeId)";
                log.warn("Invalid trade event at offset {}: {}", offset, error);
                
                invalidMessagesIngested.incrementAndGet();
                dlqErrorDetail = error;

                pendingMessage = new PendingStreamMessage(
                    messageBody, offset, error, isDuplicate, isRateLimitExceeded
                );
            } else {
                validMessagesIngested.incrementAndGet();

                pendingMessage = new PendingStreamMessage(
                    proto, messageBody, offset, isDuplicate, isRateLimitExceeded
                );
                
                log.debug("Received valid trade from RabbitMQ: portfolio={}, trade={}, symbol={}, quantity={}, offset={}",
                        proto.getPortfolioId(), proto.getTradeId(), proto.getSymbol(), proto.getQuantity(), offset);
            }

        } catch (InvalidProtocolBufferException e) {
            // unparseable message - still be ingested as raw bytes
            String error = "Invalid Protobuf: " + e.getMessage();
            log.error("Failed to parse Protobuf message at offset {}: {}", offset, error);
            
            invalidMessagesIngested.incrementAndGet();
            dlqErrorDetail = error;
            
            // create pending message for fallback persistence (raw bytes)
            pendingMessage = new PendingStreamMessage(
                messageBody, offset, error, isDuplicate, isRateLimitExceeded
            );
            
        } catch (Exception e) {
            String error = "Processing error: " + e.getMessage();
            log.error("Unexpected error processing message at offset {}: {}", offset, error, e);
            
            invalidMessagesIngested.incrementAndGet();
            dlqErrorDetail = error;

            // Create pending message for fallback persistence (raw bytes)
            pendingMessage = new PendingStreamMessage(
                messageBody, offset, error, isDuplicate, isRateLimitExceeded
            );
        }
        // handaling both the valid and invalid messages
        if (pendingMessage != null) {
            try {
                batchingIngestService.addMessage(pendingMessage); //JUMP to BatchingIngestService
            } catch (Exception e) {
                // don't commit offset - allow replay to retry
                log.error("CRITICAL: Failed to add message to Safe Store batch at offset {}. Offset will NOT be committed. Message will be replayed.", 
                         offset, e);
                return; // Exit without offset commit
            }
        }

        if (dlqErrorDetail != null) {
            try {
                saveToDLQ(messageBody, dlqErrorDetail);
            } catch (Exception e) {
                dlqWriteFailures.incrementAndGet();
                log.warn("DLQ write failed at offset {} - Safe Store ingestion continues normally", offset, e);
            }
        }
    }

    private boolean checkRateLimit() {
        synchronized (rateLimitLock) {
            long now = System.nanoTime();
            if (now - lastResetTime > TimeUnit.MILLISECONDS.toNanos(rateLimitWindowMs)) {
                messageCount.set(0);
                lastResetTime = now;
            }
            return messageCount.incrementAndGet() <= maxMessagesPerWindow;
        }
    }

    private void saveToDLQ(byte[] messageBody, String errorDetail) {
        try {
            String messageHash = computeSha256Hash(messageBody);
            
            if (dlqRepository.existsByRawMessageHash(messageHash)) {
                log.debug("Message already in DLQ, skipping duplicate DLQ write: {}", errorDetail);
                return;
            }

            DlqEntry entry = new DlqEntry(messageBody, errorDetail);
            dlqRepository.save(entry);
            log.debug("Saved message to DLQ for analytics: {}", errorDetail);
            
        } catch (Exception e) {
            dlqWriteFailures.incrementAndGet();
            log.warn("DLQ write failed (Safe Store ingestion continues normally): {}", errorDetail, e);
        }
    }

    private static String computeSha256Hash(byte[] message) {
        try {
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            byte[] hashBytes = digest.digest(message);
            return HexFormat.of().formatHex(hashBytes);
        } catch (NoSuchAlgorithmException e) {
            throw new RuntimeException("SHA-256 algorithm not available", e);
        }
    }
}
