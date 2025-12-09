package com.pms.pms_trade_capture.domain;

import java.time.Instant;
import java.util.UUID;

import org.hibernate.annotations.UuidGenerator;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import lombok.Data;
import lombok.NoArgsConstructor;


@Entity
@Table(name = "outbox_event")
@Data
@NoArgsConstructor
public class OutboxEvent {
    @Id
    @UuidGenerator
    private UUID id;

    @Column(name = "created_at", nullable = false)
    private Instant createdAt = Instant.now();

    @Column(name = "portfolio_id", nullable = false)
    private UUID portfolioId;

    @Column(name = "trade_id", nullable = false)
    private UUID tradeId;

    @Column(name = "payload", nullable = false, columnDefinition = "bytea")
    private byte[] payload; // Protobuf serialized TradeEventProto bytes

    @Column(name = "status", nullable = false)
    private String status = "PENDING"; // PENDING | SENT | FAILED

    @Column(name = "attempts", nullable = false)
    private int attempts = 0;

    public OutboxEvent(UUID portfolioId, UUID tradeId, byte[] payload) {
        this.portfolioId = portfolioId;
        this.tradeId = tradeId;
        this.payload = payload;
    }
}
