#!/bin/bash
echo "Comprehensive Table Monitoring - Refreshing every 2 seconds"
echo "Press Ctrl+C to stop"
echo

while true; do
    clear
    echo "=== PMS Trade Capture Monitor ==="
    echo "Timestamp: $(date '+%Y-%m-%d %H:%M:%S')"
    echo
    
    docker exec postgres psql -U pms -d pmsdb -q -c "
    SELECT 
        'Trades Total' as metric, 
        COUNT(*)::text as count
    FROM safe_store_trade
    UNION ALL
    SELECT 
        'Trades Last 5min',
        COUNT(*)::text
    FROM safe_store_trade 
    WHERE received_at >= NOW() - INTERVAL '5 minutes'
    UNION ALL
    SELECT 
        'Outbox (SENT)',
        COUNT(*)::text
    FROM outbox_event 
    WHERE status = 'SENT'
    UNION ALL
    SELECT 
        'Outbox (PENDING)',
        COUNT(*)::text
    FROM outbox_event 
    WHERE status = 'PENDING'
    UNION ALL
    SELECT 
        'DLQ Total',
        COUNT(*)::text
    FROM dlq_entry
    UNION ALL
    SELECT 
        'DLQ Last 5min',
        COUNT(*)::text
    FROM dlq_entry 
    WHERE failed_at >= NOW() - INTERVAL '5 minutes';"
    
    sleep 2
done
