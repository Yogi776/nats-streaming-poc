#!/usr/bin/env python3
"""
Real-time monitoring of Benthos processing speed
Shows messages per second being processed and published to NATS
"""
import asyncio
import time
from datetime import datetime
import os
import ujson
from nats.aio.client import Client as NATS

class RealtimeMonitor:
    def __init__(self):
        self.message_count = 0
        self.start_time = time.time()
        self.last_time = time.time()
        self.last_count = 0
        
    def update_stats(self):
        """Update and display current statistics"""
        current_time = time.time()
        self.message_count += 1
        
        # Calculate rates every 2 seconds
        if current_time - self.last_time >= 2.0:
            time_diff = current_time - self.last_time
            msg_diff = self.message_count - self.last_count
            current_rate = msg_diff / time_diff
            
            # Overall average
            total_time = current_time - self.start_time
            avg_rate = self.message_count / total_time if total_time > 0 else 0
            
            timestamp = datetime.now().strftime('%H:%M:%S')
            print(f"\r[{timestamp}] 🚀 Benthos Speed: {current_rate:.1f} msg/sec | "
                  f"Total: {self.message_count:,} | Avg: {avg_rate:.1f} msg/sec", 
                  end='', flush=True)
            
            self.last_time = current_time
            self.last_count = self.message_count

async def monitor_benthos_throughput():
    """Monitor Benthos throughput by consuming messages from NATS"""
    monitor = RealtimeMonitor()
    
    print("🚀 Real-time Benthos Speed Monitor")
    print("=" * 50)
    print("Monitoring messages from Benthos via NATS...")
    print("Press Ctrl+C to stop\n")
    
    nc = NATS()
    
    try:
        await nc.connect("nats://localhost:4222")
        js = nc.jetstream()
        
        # Subscribe to Benthos messages
        async def message_handler(msg):
            try:
                data = ujson.loads(msg.data.decode("utf-8"))
                monitor.update_stats()
                
                # Show sample data every 10 messages
                if monitor.message_count % 10 == 0:
                    name = f"{data.get('first_name', 'N/A')} {data.get('last_name', 'N/A')}"
                    country = data.get('country', 'N/A')
                    print(f"\n📝 Sample: {name} from {country}")
                
                await msg.ack()
            except Exception as e:
                print(f"\n❌ Error processing message: {e}")
                await msg.ack()
        
        # Create consumer
        try:
            await js.add_consumer(
                stream="RANDOMUSER",
                durable_name="speed-monitor",
                deliver_policy="new",
                filter_subject="randomuser.benthos.v1"
            )
        except:
            pass  # Consumer might already exist
        
        subscription = await js.pull_subscribe("randomuser.benthos.v1", durable="speed-monitor")
        
        print("✅ Connected to NATS, monitoring Benthos messages...\n")
        
        while True:
            try:
                messages = await subscription.fetch(batch=5, timeout=1.0)
                for msg in messages:
                    await message_handler(msg)
            except Exception as e:
                if "timeout" not in str(e).lower():
                    print(f"\n⚠️ Error fetching messages: {e}")
                await asyncio.sleep(0.1)
                
    except KeyboardInterrupt:
        print("\n\n👋 Monitoring stopped")
        total_time = time.time() - monitor.start_time
        print(f"\n📊 Final Statistics:")
        print(f"   Total Messages: {monitor.message_count:,}")
        print(f"   Duration: {total_time:.1f} seconds")
        print(f"   Average Rate: {monitor.message_count/total_time:.1f} msg/sec")
        
    except Exception as e:
        print(f"\n❌ Connection error: {e}")
        print("Make sure NATS is running and Benthos is publishing messages")
        
    finally:
        if nc.is_connected:
            await nc.close()

if __name__ == "__main__":
    asyncio.run(monitor_benthos_throughput())
