package com.pms.pms_trade_capture.domain;

import java.time.Instant;
import java.time.LocalDateTime;
import java.util.UUID;

import org.hibernate.annotations.UuidGenerator;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

/**
 * Immutable audit record of trade events ingested from RabbitMQ Streams.
 *
 * NO MESSAGE DROP: This table stores ALL messages (valid and invalid).
 * - Valid messages: All fields populated from parsed protobuf
 * - Invalid messages: Raw bytes stored, parse error captured, trade fields null
 *
 * This table serves as the "safe store" - a permanent, append-only record
 * of all trade events received by the system. It enables:
 * - Audit trail and compliance requirements
 * - Data recovery and replay scenarios
 * - Historical analysis and reporting
 */
@Entity
@Table(name = "safe_store_trade")
@Data
@NoArgsConstructor
@AllArgsConstructor
public class SafeStoreTrade {
    @Id
    @UuidGenerator
    private UUID id;

    @Column(name = "received_at", nullable = false)
    private Instant receivedAt = Instant.now();

    @Column(name = "stream_offset", nullable = false)
    private Long streamOffset;

    // === Valid Trade Fields (nullable for invalid messages) ===
    
    @Column(name = "portfolio_id")
    private UUID portfolioId;

    @Column(name = "trade_id", unique = true)
    private UUID tradeId;

    @Column
    private String symbol;

    @Column
    private String side;

    @Column(name = "price_per_stock")
    private Double pricePerStock;

    @Column
    private Long quantity;

    @Column(name = "event_timestamp")
    private LocalDateTime eventTimestamp;

    @Column(name = "timestamp")
    private LocalDateTime timestamp;

    // === Invalid Message Fields (for unparseable messages) ===
    
    @Column(name = "raw_message_bytes")
    @jakarta.persistence.Lob
    private byte[] rawMessageBytes;

    @Column(name = "parse_error", length = 1000)
    private String parseError;

    // === Analytics Fields (informational) ===
    
    @Column(name = "is_duplicate")
    private boolean isDuplicate;

    @Column(name = "is_rate_limit_exceeded")
    private boolean isRateLimitExceeded;

    /**
     * Constructor for valid trade messages (auto-generates ID)
     */
    public SafeStoreTrade(UUID portfolioId, UUID tradeId, String symbol, String side, 
                          double pricePerStock, long quantity, LocalDateTime eventTimestamp, 
                          Long streamOffset, boolean isDuplicate, boolean isRateLimitExceeded) {
        this.portfolioId = portfolioId;
        this.tradeId = tradeId;
        this.symbol = symbol;
        this.side = side;
        this.pricePerStock = pricePerStock;
        this.quantity = quantity;
        this.eventTimestamp = eventTimestamp;
        this.timestamp = eventTimestamp;
        this.streamOffset = streamOffset;
        this.isDuplicate = isDuplicate;
        this.isRateLimitExceeded = isRateLimitExceeded;
    }

    /**
     * Constructor for invalid messages (auto-generates ID)
     */
    public SafeStoreTrade(byte[] rawMessageBytes, Long streamOffset, String parseError, 
                          boolean isDuplicate, boolean isRateLimitExceeded) {
        this.rawMessageBytes = rawMessageBytes;
        this.streamOffset = streamOffset;
        this.parseError = parseError;
        this.isDuplicate = isDuplicate;
        this.isRateLimitExceeded = isRateLimitExceeded;
    }
}
