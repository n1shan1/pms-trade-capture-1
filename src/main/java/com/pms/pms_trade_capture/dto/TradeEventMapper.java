package com.pms.pms_trade_capture.dto;


import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.UUID;

import com.pms.pms_trade_capture.domain.OutboxEvent;
import com.pms.pms_trade_capture.domain.SafeStoreTrade;
import com.pms.pms_trade_capture.proto.TradeEventProto;
import com.pms.pms_trade_capture.stream.PendingStreamMessage;

public class TradeEventMapper {

    public static SafeStoreTrade pendingMessageToSafeStoreTrade(PendingStreamMessage msg) {
        if (msg.isValid()) {
            TradeEventProto proto = msg.getTrade();
            UUID portfolioId = UUID.fromString(proto.getPortfolioId());
            UUID tradeId = UUID.fromString(proto.getTradeId());
            Instant timestamp = Instant.ofEpochSecond(
                    proto.getTimestamp().getSeconds(),
                    proto.getTimestamp().getNanos()
            );

            return new SafeStoreTrade(
                    portfolioId,
                    tradeId,
                    proto.getSymbol(),
                    proto.getSide(),
                    proto.getPricePerStock(),
                    proto.getQuantity(),
                    LocalDateTime.ofInstant(timestamp, ZoneOffset.UTC),
                    msg.getOffset(),
                    msg.isDuplicate(),
                    msg.isRateLimitExceeded()
            );
        } else {
            return new SafeStoreTrade(
                    msg.getRawMessageBytes(),
                    msg.getOffset(),
                    msg.getParseError(),
                    msg.isDuplicate(),
                    msg.isRateLimitExceeded()
            );
        }
    }

    public static SafeStoreTrade toSafeStoreTrade(TradeEventDto dto) {
        return new SafeStoreTrade(
                dto.portfolioId,
                dto.tradeId,
                dto.symbol,
                dto.side,
                dto.pricePerStock,
                dto.quantity,
                LocalDateTime.ofInstant(dto.timestamp, ZoneOffset.UTC),
                null, // No stream offset available
                false, // Not a duplicate
                false  // Not rate limited
        );
    }

    public static OutboxEvent toOutboxEvent(TradeEventDto dto, byte[] payload) {
        return new OutboxEvent(dto.portfolioId, dto.tradeId, payload);
    }

    public static SafeStoreTrade protoToSafeStoreTrade(TradeEventProto proto) {
        UUID portfolioId = UUID.fromString(proto.getPortfolioId());
        UUID tradeId = UUID.fromString(proto.getTradeId());

        Instant timestamp = Instant.ofEpochSecond(
                proto.getTimestamp().getSeconds(),
                proto.getTimestamp().getNanos()
        );

        return new SafeStoreTrade(
                portfolioId,
                tradeId,
                proto.getSymbol(),
                proto.getSide(),
                proto.getPricePerStock(),
                proto.getQuantity(),
                LocalDateTime.ofInstant(timestamp, ZoneOffset.UTC),
                null, // No stream offset available
                false, // Not a duplicate
                false  // Not rate limited
        );
    }

    public static OutboxEvent protoToOutboxEvent(TradeEventProto proto, byte[] payload) {
        UUID portfolioId = UUID.fromString(proto.getPortfolioId());
        UUID tradeId = UUID.fromString(proto.getTradeId());

        return new OutboxEvent(portfolioId, tradeId, payload);
    }

    public static TradeEventDto protoToDto(TradeEventProto proto) {
        TradeEventDto dto = new TradeEventDto();
        dto.portfolioId = UUID.fromString(proto.getPortfolioId());
        dto.tradeId = UUID.fromString(proto.getTradeId());
        dto.symbol = proto.getSymbol();
        dto.side = proto.getSide();
        dto.pricePerStock = proto.getPricePerStock();
        dto.quantity = proto.getQuantity();
        dto.timestamp = Instant.ofEpochSecond(
                proto.getTimestamp().getSeconds(),
                proto.getTimestamp().getNanos()
        );
        return dto;
    }
}
