package com.pms.pms_trade_capture.stream;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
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
        if (consumer != null) {
            try {
                consumer.close();
                log.info("RabbitMQ Stream consumer stopped");
            } catch (Exception e) {
                log.error("Error stopping consumer", e);
            }
        }
    }


    private void handleMessage(byte[] messageBody, long offset) {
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

                dlqErrorDetail = error;

                pendingMessage = new PendingStreamMessage(messageBody, offset, error);
            } else {
                pendingMessage = new PendingStreamMessage(proto, messageBody, offset);

                log.debug("Received valid trade from RabbitMQ: portfolio={}, trade={}, symbol={}, quantity={}, offset={}",
                        proto.getPortfolioId(), proto.getTradeId(), proto.getSymbol(), proto.getQuantity(), offset);
            }

        } catch (InvalidProtocolBufferException e) {
            // unparseable message - still be ingested as raw bytes
            String error = "Invalid Protobuf: " + e.getMessage();
            log.error("Failed to parse Protobuf message at offset {}: {}", offset, error);

            dlqErrorDetail = error;

            // create pending message for fallback persistence (raw bytes)
            pendingMessage = new PendingStreamMessage(messageBody, offset, error);

        } catch (Exception e) {
            String error = "Processing error: " + e.getMessage();
            log.error("Unexpected error processing message at offset {}: {}", offset, error, e);

            dlqErrorDetail = error;

            // Create pending message for fallback persistence (raw bytes)
            pendingMessage = new PendingStreamMessage(messageBody, offset, error);
        }

        // handle both the valid and invalid messages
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
                log.warn("DLQ write failed at offset {} - Safe Store ingestion continues normally", offset, e);
            }
        }
    }

    private void saveToDLQ(byte[] messageBody, String errorDetail) {
        try {
            DlqEntry entry = new DlqEntry(messageBody, errorDetail);
            dlqRepository.save(entry);
            log.debug("Saved message to DLQ: {}", errorDetail);

        } catch (Exception e) {
            log.warn("DLQ write failed (Safe Store ingestion continues normally): {}", errorDetail, e);
        }
    }
}
