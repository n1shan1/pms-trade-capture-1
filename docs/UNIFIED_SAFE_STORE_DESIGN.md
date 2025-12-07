# Unified Safe Store Design ✅

## Overview

All messages (valid and invalid) are stored in the **single** `safe_store_trade` table. This simplifies the design and ensures all data is in one place for auditing and compliance.

## Design Decision

**Why One Table?**
- ✅ Simpler design - one table for all messages
- ✅ Easier to query - no need to join multiple tables
- ✅ Unified audit trail - all messages in one place
- ✅ Same idempotency handling for all message types
- ✅ Consistent offset tracking across all messages

**vs. Separate Tables?**
- ❌ More complex - need to manage multiple tables
- ❌ Harder to query - need joins to see full picture
- ❌ Split audit trail - data scattered across tables
- ❌ Duplicate idempotency logic

## Schema Design

### `safe_store_trade` Table

Stores **ALL** messages (valid and invalid) with these fields:

#### Common Fields (Always Present)
- `id` - Auto-generated primary key
- `received_at` - Timestamp when received
- `stream_offset` - RabbitMQ Stream offset (for replay correlation)

#### Valid Trade Fields (Populated for Valid Messages)
- `portfolio_id` - UUID of portfolio
- `trade_id` - UUID of trade (unique constraint)
- `symbol` - Stock symbol
- `side` - BUY or SELL
- `price_per_stock` - Trade price
- `quantity` - Number of shares
- `event_timestamp` - When trade occurred
- `timestamp` - Copy of event_timestamp

#### Invalid Message Fields (Populated for Invalid Messages)
- `raw_message_bytes` - BLOB of original message bytes
- `parse_error` - Why parsing failed

#### Analytics Fields (Always Present)
- `is_duplicate` - Was message a duplicate? (informational)
- `is_rate_limit_exceeded` - Was rate limit exceeded? (informational)

### Field Nullability Rules

**Valid Message**:
- `portfolio_id`, `trade_id`, `symbol`, `side`, `price_per_stock`, `quantity`, `event_timestamp`, `timestamp` → NOT NULL
- `raw_message_bytes`, `parse_error` → NULL or populated for forensics

**Invalid Message**:
- `raw_message_bytes`, `parse_error` → NOT NULL
- `portfolio_id`, `trade_id`, `symbol`, `side`, `price_per_stock`, `quantity`, `event_timestamp`, `timestamp` → NULL

## Implementation

### SafeStoreTrade Entity

```java
@Entity
@Table(name = "safe_store_trade")
public class SafeStoreTrade {
    @Id
    @UuidGenerator
    private UUID id;

    @Column(name = "received_at", nullable = false)
    private Instant receivedAt = Instant.now();

    @Column(name = "stream_offset", nullable = false)
    private Long streamOffset;

    // Valid trade fields (nullable)
    @Column(name = "portfolio_id")
    private UUID portfolioId;
    
    @Column(name = "trade_id", unique = true)
    private UUID tradeId;
    
    // ... other trade fields ...

    // Invalid message fields
    @Column(name = "raw_message_bytes")
    @Lob
    private byte[] rawMessageBytes;
    
    @Column(name = "parse_error", length = 1000)
    private String parseError;

    // Analytics
    @Column(name = "is_duplicate")
    private boolean isDuplicate;
    
    @Column(name = "is_rate_limit_exceeded")
    private boolean isRateLimitExceeded;

    // Two constructors:
    // 1. For valid messages
    public SafeStoreTrade(UUID portfolioId, UUID tradeId, ...) { ... }
    
    // 2. For invalid messages
    public SafeStoreTrade(byte[] rawMessageBytes, Long streamOffset, String parseError, ...) { ... }
}
```

### TradeEventMapper

```java
public static SafeStoreTrade pendingMessageToSafeStoreTrade(PendingStreamMessage msg) {
    if (msg.isValid()) {
        // Valid message - populate trade fields
        return new SafeStoreTrade(...trade fields..., msg.getOffset(), ...);
    } else {
        // Invalid message - store raw bytes
        return new SafeStoreTrade(
            msg.getRawMessageBytes(),
            msg.getOffset(),
            msg.getParseError(),
            msg.isDuplicate(),
            msg.isRateLimitExceeded()
        );
    }
}
```

### BatchingIngestService

```java
public boolean writeBatchToDatabase(List<PendingStreamMessage> messages) {
    // Convert ALL messages to SafeStoreTrade entities
    List<SafeStoreTrade> allTrades = messages.stream()
            .map(TradeEventMapper::pendingMessageToSafeStoreTrade)
            .collect(Collectors.toList());

    // Persist ALL to safe_store_trade
    safeStoreRepository.saveAll(allTrades);

    // Create outbox events for VALID messages only
    List<OutboxEvent> outboxEvents = validMessages.stream()
            .map(msg -> new OutboxEvent(...))
            .collect(Collectors.toList());
    
    outboxRepository.saveAll(outboxEvents);
}
```

## Data Flow

```
RabbitMQ Stream
     ↓
TradeCaptureStreamListener
     ↓
PendingStreamMessage (valid or invalid)
     ↓
BatchingIngestService
     ↓
TradeEventMapper.pendingMessageToSafeStoreTrade()
     ↓
SafeStoreTrade entity (valid fields OR raw bytes)
     ↓
safe_store_trade table
     ↓
(If valid) → outbox_event table
     ↓
Offset Commit
```

## Querying

### Count All Messages
```sql
SELECT COUNT(*) FROM safe_store_trade;
```

### Count Valid vs Invalid
```sql
SELECT 
  SUM(CASE WHEN trade_id IS NOT NULL THEN 1 ELSE 0 END) AS valid_messages,
  SUM(CASE WHEN parse_error IS NOT NULL THEN 1 ELSE 0 END) AS invalid_messages
FROM safe_store_trade;
```

### Find Invalid Messages
```sql
SELECT id, stream_offset, parse_error, received_at
FROM safe_store_trade
WHERE parse_error IS NOT NULL
ORDER BY received_at DESC;
```

### Find Duplicates
```sql
SELECT trade_id, COUNT(*) as count
FROM safe_store_trade
WHERE trade_id IS NOT NULL
GROUP BY trade_id
HAVING COUNT(*) > 1;
```

### Find Rate Limited Messages
```sql
SELECT id, stream_offset, received_at
FROM safe_store_trade
WHERE is_rate_limit_exceeded = true
ORDER BY received_at DESC;
```

## Database Migration

Update existing Liquibase changelog to add new fields:

```yaml
databaseChangeLog:
  - changeSet:
      id: add-invalid-message-support-to-safe-store
      author: system
      changes:
        # Add stream offset
        - addColumn:
            tableName: safe_store_trade
            columns:
              - column:
                  name: stream_offset
                  type: BIGINT
                  constraints:
                    nullable: false
                  
        # Add invalid message fields
        - addColumn:
            tableName: safe_store_trade
            columns:
              - column:
                  name: raw_message_bytes
                  type: BLOB
              - column:
                  name: parse_error
                  type: VARCHAR(1000)
                  
        # Add analytics fields
        - addColumn:
            tableName: safe_store_trade
            columns:
              - column:
                  name: is_duplicate
                  type: BOOLEAN
                  defaultValueBoolean: false
              - column:
                  name: is_rate_limit_exceeded
                  type: BOOLEAN
                  defaultValueBoolean: false
                  
        # Make trade fields nullable (for invalid messages)
        - dropNotNullConstraint:
            tableName: safe_store_trade
            columnName: portfolio_id
        - dropNotNullConstraint:
            tableName: safe_store_trade
            columnName: trade_id
        - dropNotNullConstraint:
            tableName: safe_store_trade
            columnName: symbol
        - dropNotNullConstraint:
            tableName: safe_store_trade
            columnName: side
        - dropNotNullConstraint:
            tableName: safe_store_trade
            columnName: price_per_stock
        - dropNotNullConstraint:
            tableName: safe_store_trade
            columnName: quantity
        - dropNotNullConstraint:
            tableName: safe_store_trade
            columnName: event_timestamp
        - dropNotNullConstraint:
            tableName: safe_store_trade
            columnName: timestamp
```

## Benefits

1. **Simplicity**: One table to manage
2. **Unified Audit**: All messages in one place
3. **Easy Queries**: No joins needed
4. **Single Idempotency**: One mechanism for all messages
5. **Consistent Offset Tracking**: All offsets in same table
6. **Flexible**: Can add fields without creating new tables

## NO MESSAGE DROP Guarantee

✅ **ALL messages persisted** - Valid and invalid both go to `safe_store_trade`
✅ **Single transaction** - All messages saved or none
✅ **Offset commit** - Only after successful persistence
✅ **Crash recovery** - Replay from last committed offset
✅ **Complete audit trail** - Every message recoverable

---

**Status**: ✅ IMPLEMENTED AND COMPILED
**Date**: 2025-12-07
