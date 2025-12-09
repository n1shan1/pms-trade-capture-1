#!/bin/bash
echo "PostgreSQL Table Watch - Refreshing every 2 seconds"
echo "Press Ctrl+C to stop"
echo

watch -n 2 'docker exec -i postgres psql -U pms -d pmsdb -c "SELECT '\''Trades Total'\'' as metric, COUNT(*)::text FROM safe_store_trade UNION ALL SELECT '\''Trades Last 5min'\'', COUNT(*)::text FROM safe_store_trade WHERE received_at >= NOW() - INTERVAL '\''5 minutes'\'' UNION ALL SELECT '\''Outbox (SENT)'\'', COUNT(*)::text FROM outbox_event WHERE status='\''SENT'\'' UNION ALL SELECT '\''Outbox (PENDING)'\'', COUNT(*)::text FROM outbox_event WHERE status='\''PENDING'\'' UNION ALL SELECT '\''DLQ Total'\'', COUNT(*)::text FROM dlq_entry UNION ALL SELECT '\''DLQ Last 5min'\'', COUNT(*)::text FROM dlq_entry WHERE failed_at >= NOW() - INTERVAL '\''5 minutes'\'';" 2>/dev/null'
