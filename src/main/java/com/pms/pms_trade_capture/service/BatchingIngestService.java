package com.pms.pms_trade_capture.service;

import java.util.ArrayList;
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

    // Buffer: portfolioId -> list of pending messages
    private final Map<String, List<PendingStreamMessage>> buffers = new ConcurrentHashMap<>();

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
        scheduler = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "batch-flush-scheduler");
            t.setDaemon(true);
            return t;
        });

        scheduler.scheduleWithFixedDelay(
                this::flushStaleBuffers,
                flushIntervalMs,
                flushIntervalMs / 2,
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

    public void addMessage(PendingStreamMessage pendingMessage) {
        String portfolioId = pendingMessage.isValid() ?
            pendingMessage.getTrade().getPortfolioId() : "_INVALID_MESSAGES_";

        buffers.computeIfAbsent(portfolioId, k -> new ArrayList<>()).add(pendingMessage);

        if (buffers.get(portfolioId).size() >= maxSizePerPortfolio) {
            flushBuffer(portfolioId);
        }
    }

    private void flushStaleBuffers() {
        long now = System.currentTimeMillis();
        buffers.keySet().stream()
            .filter(portfolioId -> !buffers.get(portfolioId).isEmpty())
            .forEach(portfolioId -> flushBuffer(portfolioId));
    }

    private void flushAllBuffers() {
        new ArrayList<>(buffers.keySet()).forEach(this::flushBuffer);
    }

    private void flushBuffer(String portfolioId) {
        List<PendingStreamMessage> messages = buffers.remove(portfolioId);
        if (messages == null || messages.isEmpty()) {
            return;
        }

        try {
            boolean dbSuccess = writeBatchToDatabase(messages);
            if (dbSuccess) {
                long highestOffset = messages.get(messages.size() - 1).getOffset();
                commitStreamOffset(highestOffset);
                log.debug("Flushed {} messages for portfolio {}, committed offset {}",
                        messages.size(), portfolioId, highestOffset);
            } else {
                log.error("Failed to persist batch for portfolio {}, moving to DLQ", portfolioId);
                saveBatchToDlq(messages, "Database write failed");
            }
        } catch (Exception e) {
            log.error("Failed to flush buffer for portfolio {}", portfolioId, e);
            saveBatchToDlq(messages, "Flush exception: " + e.getMessage());
        }
    }

    @Transactional
    public boolean writeBatchToDatabase(List<PendingStreamMessage> messages) {
        try {
            // Map all messages to SafeStoreTrade
            List<SafeStoreTrade> safeTrades = messages.stream()
                    .map(TradeEventMapper::pendingMessageToSafeStoreTrade)
                    .collect(Collectors.toList());

            // Save all trades to Safe Store
            List<SafeStoreTrade> savedTrades = safeStoreRepository.saveAll(safeTrades);

            // Create outbox events for valid messages
            List<PendingStreamMessage> validMessages = messages.stream()
                    .filter(PendingStreamMessage::isValid)
                    .collect(Collectors.toList());

            if (!validMessages.isEmpty()) {
                List<OutboxEvent> outboxEvents = validMessages.stream()
                        .map(msg -> {
                            TradeEventProto proto = msg.getTrade();
                            byte[] protobufPayload = proto.toByteArray();
                            UUID portfolioId = UUID.fromString(proto.getPortfolioId());
                            UUID tradeId = UUID.fromString(proto.getTradeId());
                            return new OutboxEvent(portfolioId, tradeId, protobufPayload);
                        })
                        .collect(Collectors.toList());

                List<OutboxEvent> savedOutboxEvents = outboxRepository.saveAll(outboxEvents);
                log.info("Created {} outbox events for Kafka publishing", savedOutboxEvents.size());

                // Record lifecycle success
                for (int i = 0; i < validMessages.size(); i++) {
                    try {
                        crossCuttingService.recordIngestionSuccess(
                            TradeEventMapper.protoToDto(validMessages.get(i).getTrade()),
                            savedTrades.get(i),
                            savedOutboxEvents.get(i)
                        );
                    } catch (Exception e) {
                        log.warn("Failed to record success event", e);
                    }
                }
            }

            log.debug("Persisted batch: {} trades", savedTrades.size());
            return true;

        } catch (DataIntegrityViolationException e) {
            log.debug("Duplicate trade detected, treating as success: {}", e.getMessage());
            return true;
        } catch (Exception e) {
            log.error("Failed to persist batch to database", e);
            return false;
        }
    }

    private void saveBatchToDlq(List<PendingStreamMessage> messages, String errorDetail) {
        try {
            List<DlqEntry> dlqEntries = messages.stream()
                    .map(msg -> new DlqEntry(msg.getRawMessageBytes(), errorDetail))
                    .collect(Collectors.toList());

            dlqRepository.saveAll(dlqEntries);
            log.debug("Saved {} messages to DLQ", dlqEntries.size());

            // Record lifecycle failure for valid messages
            messages.stream()
                .filter(PendingStreamMessage::isValid)
                .forEach(msg -> {
                    try {
                        crossCuttingService.recordIngestionFailure(
                            TradeEventMapper.protoToDto(msg.getTrade()),
                            null, // No DLQ entry reference needed
                            new RuntimeException(errorDetail)
                        );
                    } catch (Exception e) {
                        log.warn("Failed to record failure event", e);
                    }
                });

        } catch (Exception e) {
            log.warn("Failed to save batch to DLQ: {}", e.getMessage());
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
