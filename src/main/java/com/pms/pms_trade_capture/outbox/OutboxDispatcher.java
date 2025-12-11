package com.pms.pms_trade_capture.outbox;

import java.util.List;
import java.util.concurrent.ExecutionException;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

import com.google.protobuf.InvalidProtocolBufferException;
import com.pms.pms_trade_capture.domain.OutboxEvent;
import com.pms.pms_trade_capture.proto.TradeEventProto;
import com.pms.pms_trade_capture.repository.OutboxRepository;

import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;


@Component
public class OutboxDispatcher {
    private static final Logger log = LoggerFactory.getLogger(OutboxDispatcher.class);

    private final OutboxRepository outboxRepo;
    
    private final KafkaTemplate<String, TradeEventProto> kafkaTemplate;

    @Value("${app.kafka.trade-topic}")
    private String tradeTopic;

    @Value("${app.outbox.poll-interval-ms}")
    private long pollIntervalMs;

    @Value("${app.outbox.batch-size}")
    private int batchSize;

    private volatile boolean running = false;
    private Thread dispatcherThread;

    public OutboxDispatcher(OutboxRepository outboxRepo,
                            KafkaTemplate<String, TradeEventProto> kafkaTemplate) {
        this.outboxRepo = outboxRepo;
        this.kafkaTemplate = kafkaTemplate;
    }

    @PostConstruct
    public void start() {
        running = true;
        var props = kafkaTemplate.getProducerFactory().getConfigurationProperties();
        log.warn("Kafka compression type = {}", props.get("compression.type"));
        dispatcherThread = new Thread(this::runLoop, "outbox-dispatcher");
        dispatcherThread.setDaemon(false);
        dispatcherThread.start();
        log.info("OutboxDispatcher started: topic={}, pollInterval={}ms, batchSize={}",
                tradeTopic, pollIntervalMs, batchSize);
    }

    @PreDestroy
    public void stop() {
        log.info("Stopping OutboxDispatcher...");
        running = false;
        if (dispatcherThread != null) {
            try {
                dispatcherThread.join(5000); // 5 seconds
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
        log.info("OutboxDispatcher stopped");
    }

    private void runLoop() {
        while (running) {
            try {
                List<OutboxEvent> pending = outboxRepo.findPending(batchSize);
                if (pending.isEmpty()) {
                    Thread.sleep(pollIntervalMs);
                    continue;
                }

                log.info("⭕ Processing {} pending outbox events for Kafka publishing", pending.size());

                for (OutboxEvent event : pending) {
                    processOutboxEvent(event);
                }

            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                log.info("OutboxDispatcher interrupted");
                break;
            } catch (Exception e) {
                log.error("Error in outbox dispatch loop", e);
                try {
                    Thread.sleep(pollIntervalMs);
                } catch (InterruptedException ie) {
                    Thread.currentThread().interrupt();
                    break;
                }
            }
        }
    }

    private void processOutboxEvent(OutboxEvent event) {
        try {
            TradeEventProto proto = TradeEventProto.parseFrom(event.getPayload());
            String key = event.getPortfolioId().toString();
            kafkaTemplate.send(tradeTopic, key, proto).get();
            outboxRepo.markSent(event.getId());

            log.info("✅ Published trade to Kafka: topic={}, partition_key={}, portfolio={}, trade={}, symbol={}, quantity={}, price={}",
                    tradeTopic,
                    key,
                    proto.getPortfolioId(),
                    proto.getTradeId(),
                    proto.getSymbol(),
                    proto.getQuantity(),
                    proto.getPricePerStock());

        } catch (InvalidProtocolBufferException | InterruptedException | ExecutionException e) {
            log.error("❌ Failed to publish trade to Kafka: id={}, portfolio={}, trade={}, topic={}, error={}",
                    event.getId(),
                    event.getPortfolioId(),
                    event.getTradeId(),
                    tradeTopic,
                    e.getMessage(), e);

            outboxRepo.incrementAttempts(event.getId());
        }
    }
}
