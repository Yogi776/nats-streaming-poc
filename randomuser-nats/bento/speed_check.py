#!/usr/bin/env python3
"""
Simple Benthos Speed Monitor
Shows real-time processing rate in messages per second
"""
import asyncio
import time
import ujson
from datetime import datetime
from nats.aio.client import Client as NATS

async def monitor_speed():
    """Monitor Benthos processing speed in real-time"""
    print("🚀 Benthos Real-time Speed Monitor")
    print("=" * 40)
    print("Connecting to NATS...")
    
    nc = NATS()
    await nc.connect("nats://localhost:4222")
    js = nc.jetstream()
    
    # Create consumer
    try:
        await js.add_consumer(
            stream="RANDOMUSER",
            durable_name="speed-monitor",
            deliver_policy="new",
            filter_subject="randomuser.benthos.v1"
        )
    except:
        pass  # Consumer exists
    
    subscription = await js.pull_subscribe("randomuser.benthos.v1", durable="speed-monitor")
    
    print("✅ Connected! Monitoring Benthos speed...\n")
    
    # Counters
    message_count = 0
    start_time = time.time()
    last_time = start_time
    last_count = 0
    
    try:
        while True:
            try:
                messages = await subscription.fetch(batch=10, timeout=1.0)
                for msg in messages:
                    message_count += 1
                    await msg.ack()
                    
                    # Update display every 2 seconds
                    current_time = time.time()
                    if current_time - last_time >= 2.0:
                        time_diff = current_time - last_time
                        msg_diff = message_count - last_count
                        current_rate = msg_diff / time_diff
                        
                        # Overall average
                        total_time = current_time - start_time
                        avg_rate = message_count / total_time
                        
                        timestamp = datetime.now().strftime('%H:%M:%S')
                        print(f"\r[{timestamp}] ⚡ Speed: {current_rate:.1f} msg/sec | "
                              f"Total: {message_count:,} | Avg: {avg_rate:.1f} msg/sec", 
                              end='', flush=True)
                        
                        last_time = current_time
                        last_count = message_count
                        
            except Exception as e:
                if "timeout" not in str(e).lower():
                    print(f"\n⚠️ Error: {e}")
                await asyncio.sleep(0.1)
                
    except KeyboardInterrupt:
        total_time = time.time() - start_time
        print(f"\n\n📊 Final Results:")
        print(f"   Total Messages: {message_count:,}")
        print(f"   Duration: {total_time:.1f} seconds")
        print(f"   Average Speed: {message_count/total_time:.1f} msg/sec")
        print("👋 Monitoring stopped")
    
    finally:
        await nc.close()

if __name__ == "__main__":
    asyncio.run(monitor_speed())
