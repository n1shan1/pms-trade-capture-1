package com.pms.pms_trade_capture.domain;

import java.time.Instant;
import java.util.UUID;

import org.hibernate.annotations.UuidGenerator;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Lob;
import jakarta.persistence.Table;
import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

/**
 * Archive of raw, unparseable, or invalid messages from RabbitMQ Streams.
 *
 * CRITICAL - NO MESSAGE DROP POLICY:
 * This table stores ALL messages that could not be parsed into valid trade events.
 * It serves as a fallback persistence layer to ensure ZERO DATA LOSS.
 *
 * Purpose:
 * - Complete audit trail of ALL incoming messages (valid + invalid)
 * - Compliance: Every message is persisted before offset commit
 * - Recovery: Raw bytes can be reprocessed if parsing logic is fixed
 * - Investigation: Debug malformed messages and integration issues
 *
 * Messages stored here include:
 * - Invalid Protobuf format (cannot be parsed)
 * - Missing required fields (portfolioId, tradeId)
 * - Validation failures
 * - Any unexpected parsing errors
 *
 * Offset commit happens ONLY after this table OR safe_store_trade is persisted.
 */
@Entity
@Table(name = "raw_message_archive")
@Data
@NoArgsConstructor
@AllArgsConstructor
public class RawMessageArchive {

    @Id
    @UuidGenerator
    private UUID id;

    @Column(name = "received_at", nullable = false)
    private Instant receivedAt = Instant.now();

    /**
     * Raw message bytes exactly as received from RabbitMQ Stream.
     * Stored as BLOB for binary preservation.
     */
    @Lob
    @Column(name = "raw_message_bytes", nullable = false)
    private byte[] rawMessageBytes;

    /**
     * Stream offset for this message.
     * Used for correlation and debugging.
     */
    @Column(name = "stream_offset", nullable = false)
    private Long streamOffset;

    /**
     * Error details explaining why this message couldn't be parsed.
     * Examples: "Invalid Protobuf", "Missing portfolioId", etc.
     */
    @Column(name = "parse_error", length = 2000)
    private String parseError;

    /**
     * Flag indicating if this message was detected as a duplicate.
     * For analytics only - does NOT prevent persistence.
     */
    @Column(name = "is_duplicate", nullable = false)
    private boolean isDuplicate = false;

    /**
     * Flag indicating if rate limit was exceeded when this message arrived.
     * For monitoring only - does NOT prevent persistence.
     */
    @Column(name = "is_rate_limit_exceeded", nullable = false)
    private boolean isRateLimitExceeded = false;

    /**
     * Constructor for creating archive entry from PendingStreamMessage.
     */
    public RawMessageArchive(byte[] rawMessageBytes, Long streamOffset, String parseError,
                              boolean isDuplicate, boolean isRateLimitExceeded) {
        this.rawMessageBytes = rawMessageBytes;
        this.streamOffset = streamOffset;
        this.parseError = parseError;
        this.isDuplicate = isDuplicate;
        this.isRateLimitExceeded = isRateLimitExceeded;
    }
}
