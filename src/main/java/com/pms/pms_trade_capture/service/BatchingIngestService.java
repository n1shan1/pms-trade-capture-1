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
    private final CrossCuttingService crossCuttingService;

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

    @Setter
    private volatile Consumer streamConsumer;

    public BatchingIngestService(SafeStoreRepository safeStoreRepository,
            OutboxRepository outboxRepository,
            DlqRepository dlqRepository,
            CrossCuttingService crossCuttingService) {
        this.safeStoreRepository = safeStoreRepository;
        this.outboxRepository = outboxRepository;
        this.dlqRepository = dlqRepository;
        this.crossCuttingService = crossCuttingService;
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

    // add message to the appropriate portfolio buffer
    public void addMessage(PendingStreamMessage pendingMessage) {
        String portfolioId;
        if (pendingMessage.isValid()) {
            portfolioId = pendingMessage.getTrade().getPortfolioId();
        } else {
            portfolioId = "_INVALID_MESSAGES_";
        }

        synchronized (this) {
            buffers.computeIfAbsent(portfolioId, k -> new ArrayList<>()).add(pendingMessage);
            lastFlushTime.putIfAbsent(portfolioId, System.currentTimeMillis());
            List<PendingStreamMessage> buffer = buffers.get(portfolioId);
            if (buffer.size() >= maxSizePerPortfolio) {
                flushBuffer(portfolioId);
            }
        }
    }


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

    private void flushAllBuffers() {
        synchronized (this) {
            new ArrayList<>(buffers.keySet()).forEach(this::flushBuffer);
        }
    }

    private void flushBuffer(String portfolioId) {
        List<PendingStreamMessage> messages = buffers.get(portfolioId);
        if (messages == null || messages.isEmpty()) {
            return;
        }

        try {
            List<PendingStreamMessage> messagesCopy = new ArrayList<>(messages);
            messages.clear();
            lastFlushTime.put(portfolioId, System.currentTimeMillis());

            boolean dbSuccess = writeBatchToDatabase(messagesCopy);

            if (dbSuccess) {
                long highestOffset = messagesCopy.get(messagesCopy.size() - 1).getOffset();
                commitStreamOffset(highestOffset);
                retryCount.remove(portfolioId);

                log.debug("Flushed {} messages for portfolio {}, committed offset {}",
                        messagesCopy.size(), portfolioId, highestOffset);
            } else {
                int currentRetries = retryCount.getOrDefault(portfolioId, 0) + 1;
                retryCount.put(portfolioId, currentRetries);

                if (currentRetries > maxRetries) {
                    log.error("CRITICAL: Max retries ({}) exceeded for portfolio {}. {} messages STUCK in buffer. Manual intervention required.",
                            maxRetries, portfolioId, messagesCopy.size());
                    log.error("CRITICAL: These messages will NOT be dropped. Offset will NOT be committed. Fix the DB issue to proceed.");
                    try {
                        saveBatchToDlq(messagesCopy, "DB write failed after " + maxRetries + " retries - NEEDS INVESTIGATION");
                    } catch (Exception dlqEx) {
                        log.warn("DLQ write also failed for stuck messages", dlqEx);
                    }

                    buffers.computeIfAbsent(portfolioId, k -> new ArrayList<>()).addAll(0, messagesCopy);
                } else {
                    log.warn("DB write failed for portfolio {} (attempt {}/{}), messages will be retried",
                            portfolioId, currentRetries, maxRetries);
                    buffers.computeIfAbsent(portfolioId, k -> new ArrayList<>()).addAll(0, messagesCopy);
                }
            }
        } catch (Exception e) {
            log.error("Failed to flush buffer for portfolio {}", portfolioId, e);
            int currentRetries = retryCount.getOrDefault(portfolioId, 0) + 1;
            retryCount.put(portfolioId, currentRetries);

            if (currentRetries > maxRetries) {
                log.error("CRITICAL: Max retries ({}) exceeded for portfolio {} due to exception. {} messages STUCK in buffer.",
                        maxRetries, portfolioId, messages.size());
                log.error("CRITICAL: These messages will NOT be dropped. Offset will NOT be committed. Fix the issue to proceed.");

                try {
                    saveBatchToDlq(messages, "Flush exception after " + maxRetries + " retries: " + e.getMessage());
                } catch (Exception dlqEx) {
                    log.warn("DLQ write also failed for stuck messages", dlqEx);
                }
                buffers.computeIfAbsent(portfolioId, k -> new ArrayList<>()).addAll(0, messages);
            } else {
                log.warn("Flush failed for portfolio {} due to exception (attempt {}/{}), messages will be retried",
                        portfolioId, currentRetries, maxRetries);
                buffers.computeIfAbsent(portfolioId, k -> new ArrayList<>()).addAll(0, messages);
            }
        }
    }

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

            // Map all messages to SafeStoreTrade (both valid and invalid)
            List<SafeStoreTrade> allSafeTrades = messages.stream()
                    .map(TradeEventMapper::pendingMessageToSafeStoreTrade)
                    .collect(Collectors.toList());

            // Save all trades to Safe Store
            List<SafeStoreTrade> savedTrades = safeStoreRepository.saveAll(allSafeTrades);

            log.debug("Persisted {} total messages to Safe Store ({} valid, {} invalid)",
                    savedTrades.size(), validMessages.size(), invalidMessages.size());

            // Create outbox events only for valid messages
            List<OutboxEvent> savedOutboxEvents = new ArrayList<>();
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

                savedOutboxEvents = outboxRepository.saveAll(outboxEvents);
                log.info("Created {} outbox events for Kafka publishing: {}",
                        savedOutboxEvents.size(),
                        savedOutboxEvents.stream()
                                .map(e -> String.format("portfolio=%s, trade=%s", e.getPortfolioId(), e.getTradeId()))
                                .limit(3)
                                .collect(Collectors.joining("; ")) +
                        (savedOutboxEvents.size() > 3 ? "... (" + (savedOutboxEvents.size() - 3) + " more)" : ""));
            }

            // Record lifecycle success for valid messages
            int outboxIndex = 0;
            for (int i = 0; i < messages.size(); i++) {
                PendingStreamMessage msg = messages.get(i);
                if (msg.isValid() && outboxIndex < savedOutboxEvents.size()) {
                    try {
                        crossCuttingService.recordIngestionSuccess(
                            TradeEventMapper.protoToDto(msg.getTrade()),
                            savedTrades.get(i),
                            savedOutboxEvents.get(outboxIndex)
                        );
                        outboxIndex++;
                    } catch (Exception e) {
                        log.warn("Failed to send lifecycle success event for trade {}", 
                            msg.getTrade().getTradeId(), e);
                    }
                }
            }

            log.debug("Persisted batch: {} trades, {} outbox events", savedTrades.size(), savedOutboxEvents.size());
            return true;

        } catch (DataIntegrityViolationException e) {
            log.debug("Duplicate trade_id detected (replay after crash), treating as idempotent: {}",
                    e.getMessage());
            return true;

        } catch (Exception e) {
            log.error("Failed to persist batch to database", e);
            return false;
        }
    }

    private void saveBatchToDlq(List<PendingStreamMessage> messages, String errorDetail) {
        try {
            final String finalErrorDetail = errorDetail; // Make effectively final for lambda
            List<DlqEntry> dlqEntries = messages.stream().map(msg -> {
                try {
                    byte[] rawMessage;
                    String msgErrorDetail = finalErrorDetail;

                    rawMessage = msg.getRawMessageBytes();
                    if (msg.getParseError() != null) {
                        msgErrorDetail = finalErrorDetail + " | Parse error: " + msg.getParseError();
                    }
                    return new DlqEntry(rawMessage, msgErrorDetail);
                } catch (Exception e) {
                    log.warn("Failed to serialize message for DLQ", e);
                    return new DlqEntry("Serialization failed".getBytes(StandardCharsets.UTF_8), finalErrorDetail + ": " + e.getMessage());
                }
            }).collect(Collectors.toList());

            // Save to DLQ
            List<DlqEntry> savedDlqEntries = dlqRepository.saveAll(dlqEntries);
            log.debug("Saved {} messages to DLQ", savedDlqEntries.size());

            // Record lifecycle failure for each trade
            for (int i = 0; i < messages.size(); i++) {
                try {
                    crossCuttingService.recordIngestionFailure(
                        TradeEventMapper.protoToDto(messages.get(i).getTrade()),
                        savedDlqEntries.get(i),
                        new RuntimeException(errorDetail)
                    );
                } catch (Exception e) {
                    log.warn("Failed to send lifecycle failure event for trade {}", 
                        messages.get(i).getTrade().getTradeId(), e);
                }
            }

            log.debug("Saved {} messages to DLQ: {}", dlqEntries.size(), errorDetail);
        } catch (Exception e) {
            log.warn("Failed to save batch to DLQ (best effort, non-critical): {}", e.getMessage());
        }
    }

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
        }
    }
}
