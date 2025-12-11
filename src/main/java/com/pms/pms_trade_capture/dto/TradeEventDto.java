package com.pms.pms_trade_capture.dto;

import lombok.Data;
import lombok.Getter;

import java.time.Instant;
import java.util.UUID;
@Data
public class TradeEventDto {
    public UUID portfolioId;
    public UUID tradeId;
    public String symbol;
    public String side;
    public double pricePerStock;
    public long quantity;
    public Instant timestamp;

    public String getTradeId() {
        return tradeId != null ? tradeId.toString() : null;
    }
}
