package com.pms.pms_trade_capture.stream;

import com.pms.pms_trade_capture.proto.TradeEventProto;

import lombok.Getter;

@Getter
public class PendingStreamMessage {

    private final TradeEventProto trade;

    private final byte[] rawMessageBytes;

    private final long offset;

    private final String parseError;

    private final boolean isDuplicate;
    private final boolean isRateLimitExceeded;

    public PendingStreamMessage(TradeEventProto trade, byte[] rawMessageBytes, long offset) {
        this.trade = trade;
        this.rawMessageBytes = rawMessageBytes;
        this.offset = offset;
        this.parseError = null;
        this.isDuplicate = false;
        this.isRateLimitExceeded = false;
    }

    public PendingStreamMessage(byte[] rawMessageBytes, long offset, String parseError) {
        this.trade = null;
        this.rawMessageBytes = rawMessageBytes;
        this.offset = offset;
        this.parseError = parseError;
        this.isDuplicate = false;
        this.isRateLimitExceeded = false;
    }

    public PendingStreamMessage(TradeEventProto trade, byte[] rawMessageBytes, long offset, 
                                 boolean isDuplicate, boolean isRateLimitExceeded) {
        this.trade = trade;
        this.rawMessageBytes = rawMessageBytes;
        this.offset = offset;
        this.parseError = null;
        this.isDuplicate = isDuplicate;
        this.isRateLimitExceeded = isRateLimitExceeded;
    }

    public PendingStreamMessage(byte[] rawMessageBytes, long offset, String parseError,
                                 boolean isDuplicate, boolean isRateLimitExceeded) {
        this.trade = null;
        this.rawMessageBytes = rawMessageBytes;
        this.offset = offset;
        this.parseError = parseError;
        this.isDuplicate = isDuplicate;
        this.isRateLimitExceeded = isRateLimitExceeded;
    }

    public boolean isValid() {
        return trade != null && parseError == null;
    }

    public boolean requiresFallbackPersistence() {
        return !isValid();
    }
}
