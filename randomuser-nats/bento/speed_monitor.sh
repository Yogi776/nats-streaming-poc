#!/bin/bash

# Real-time Benthos speed monitor
echo "🚀 Benthos Speed Monitor - Press Ctrl+C to stop"
echo "================================================"

# Initialize counters
count=0
start_time=$(date +%s)
last_time=$start_time
last_count=0

# Monitor docker logs and count messages
docker compose logs -f benthos 2>/dev/null | while IFS= read -r line; do
    # Count any log line as activity
    if [[ $line == *"benthos-1"* ]]; then
        ((count++))
        
        current_time=$(date +%s)
        
        # Calculate rate every 5 seconds
        if (( current_time - last_time >= 5 )); then
            time_diff=$((current_time - last_time))
            msg_diff=$((count - last_count))
            rate=$(echo "scale=1; $msg_diff / $time_diff" | bc -l 2>/dev/null || echo "0")
            
            # Total elapsed time
            total_elapsed=$((current_time - start_time))
            avg_rate=$(echo "scale=1; $count / $total_elapsed" | bc -l 2>/dev/null || echo "0")
            
            printf "\r[$(date '+%H:%M:%S')] 📊 Current: %s msg/sec | Total: %d msgs | Avg: %s msg/sec" "$rate" "$count" "$avg_rate"
            
            last_time=$current_time
            last_count=$count
        fi
    fi
done
