package com.pms.pms_trade_capture.domain;

import java.time.Instant;
import java.time.LocalDateTime;
import java.util.UUID;

import jakarta.persistence.*;
import org.hibernate.annotations.UuidGenerator;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

@Entity
@Table(name = "safe_store_trade")
@Data
@NoArgsConstructor
@AllArgsConstructor
public class SafeStoreTrade {
    @Id
    @GeneratedValue(strategy = GenerationType.SEQUENCE)
    private UUID id;

    @Column(name = "received_at", nullable = false)
    private Instant receivedAt = Instant.now();
    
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
    
    @Column(name = "raw_message_bytes", columnDefinition = "bytea")
    private byte[] rawMessageBytes;

    @Column(name = "parse_error", length = 1000)
    private String parseError;

    public SafeStoreTrade(UUID portfolioId, UUID tradeId, String symbol, String side, 
                          double pricePerStock, long quantity, LocalDateTime eventTimestamp) {
        this.portfolioId = portfolioId;
        this.tradeId = tradeId;
        this.symbol = symbol;
        this.side = side;
        this.pricePerStock = pricePerStock;
        this.quantity = quantity;
        this.eventTimestamp = eventTimestamp;
        this.timestamp = eventTimestamp;
    }

    public SafeStoreTrade(byte[] rawMessageBytes, String parseError) {
        this.rawMessageBytes = rawMessageBytes;

        this.parseError = parseError;
    }
}
