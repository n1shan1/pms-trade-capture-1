package com.pms.pms_trade_capture.stream;

import com.pms.pms_trade_capture.proto.TradeEventProto;

import lombok.Getter;

/**
 * Represents a pending message from RabbitMQ Stream that has been received
 * but not yet persisted to the database or had its offset committed.
 *
 * CRITICAL - NO MESSAGE DROP POLICY:
 * This class can hold EITHER a valid parsed trade OR raw message bytes for invalid messages.
 * ALL messages must be persisted to Safe Store before offset commit, regardless of validity.
 *
 * This guarantees:
 * - At-least-once delivery without data loss
 * - Complete audit trail of all incoming messages
 * - Crash recovery via offset replay
 * - Safe Store becomes single source of truth
 * - Offset is committed ONLY after successful DB persistence
 * - If crash occurs before commit, stream will replay from last committed offset
 */
@Getter
public class PendingStreamMessage {

    // Valid parsed trade (null if unparseable)
    private final TradeEventProto trade;
    
    // Raw message bytes (always present for fallback persistence)
    private final byte[] rawMessageBytes;
    
    // Stream offset for commit after persistence
    private final long offset;
    
    // Error details if message is invalid (null if valid)
    private final String parseError;
    
    // Flags for analytics/monitoring (does NOT affect ingestion)
    private final boolean isDuplicate;
    private final boolean isRateLimitExceeded;

    /**
     * Constructor for valid, parsed messages.
     */
    public PendingStreamMessage(TradeEventProto trade, byte[] rawMessageBytes, long offset) {
        this.trade = trade;
        this.rawMessageBytes = rawMessageBytes;
        this.offset = offset;
        this.parseError = null;
        this.isDuplicate = false;
        this.isRateLimitExceeded = false;
    }

    /**
     * Constructor for invalid/unparseable messages.
     * These MUST still be persisted to Safe Store as raw data.
     */
    public PendingStreamMessage(byte[] rawMessageBytes, long offset, String parseError) {
        this.trade = null;
        this.rawMessageBytes = rawMessageBytes;
        this.offset = offset;
        this.parseError = parseError;
        this.isDuplicate = false;
        this.isRateLimitExceeded = false;
    }

    /**
     * Constructor with analytics flags (for monitoring only - does NOT block ingestion).
     */
    public PendingStreamMessage(TradeEventProto trade, byte[] rawMessageBytes, long offset, 
                                 boolean isDuplicate, boolean isRateLimitExceeded) {
        this.trade = trade;
        this.rawMessageBytes = rawMessageBytes;
        this.offset = offset;
        this.parseError = null;
        this.isDuplicate = isDuplicate;
        this.isRateLimitExceeded = isRateLimitExceeded;
    }

    /**
     * Constructor for invalid messages with analytics flags.
     */
    public PendingStreamMessage(byte[] rawMessageBytes, long offset, String parseError,
                                 boolean isDuplicate, boolean isRateLimitExceeded) {
        this.trade = null;
        this.rawMessageBytes = rawMessageBytes;
        this.offset = offset;
        this.parseError = parseError;
        this.isDuplicate = isDuplicate;
        this.isRateLimitExceeded = isRateLimitExceeded;
    }

    /**
     * Check if message was successfully parsed.
     */
    public boolean isValid() {
        return trade != null && parseError == null;
    }

    /**
     * Check if message is invalid and needs fallback persistence.
     */
    public boolean requiresFallbackPersistence() {
        return !isValid();
    }
}
