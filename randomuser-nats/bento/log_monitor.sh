#!/bin/bash

# Method 3: Real-time Benthos log monitoring with timestamps and message counting
echo "🚀 Method 3: Benthos Log Monitor with Real-time Speed"
echo "======================================================"
echo "Monitoring Benthos logs with timestamps and message counting..."
echo "Press Ctrl+C to stop"
echo ""

# Initialize counter
count=0
start_time=$(date +%s)

# Monitor logs and add timestamps + count messages
docker compose logs -f benthos 2>/dev/null | while IFS= read -r line; do
    # Add local timestamp
    timestamp=$(date '+%H:%M:%S')
    
    # Count log entries (each log line indicates activity)
    if [[ $line == *"benthos-1"* ]]; then
        ((count++))
        
        # Calculate rate every 10 messages
        if (( count % 10 == 0 )); then
            current_time=$(date +%s)
            elapsed=$((current_time - start_time))
            if (( elapsed > 0 )); then
                rate=$(echo "scale=1; $count / $elapsed" | bc -l 2>/dev/null || echo "0")
                echo "[$timestamp] 📊 Messages: $count | Rate: ${rate} msg/sec"
            fi
        fi
    fi
    
    # Show the actual log line with timestamp
    echo "[$timestamp] $line"
done
