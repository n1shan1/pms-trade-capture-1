package com.pms.pms_trade_capture.stream;

import com.pms.pms_trade_capture.proto.TradeEventProto;

import lombok.Getter;

@Getter
public class PendingStreamMessage {

    private final TradeEventProto trade;

    private final byte[] rawMessageBytes;

    private final long offset;

    private final String parseError;

    public PendingStreamMessage(TradeEventProto trade, byte[] rawMessageBytes, long offset) {
        this.trade = trade;
        this.rawMessageBytes = rawMessageBytes;
        this.offset = offset;
        this.parseError = null;
    }

    public PendingStreamMessage(byte[] rawMessageBytes, long offset, String parseError) {
        this.trade = null;
        this.rawMessageBytes = rawMessageBytes;
        this.offset = offset;
        this.parseError = parseError;
    }

    public boolean isValid() {
        return trade != null && parseError == null;
    }

    public boolean requiresFallbackPersistence() {
        return !isValid();
    }
}
