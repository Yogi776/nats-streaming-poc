#!/usr/bin/env python3
"""
Performance monitoring script for NATS JetStream pipeline
Monitors stream metrics and provides real-time throughput statistics
"""
import asyncio
import aiohttp
import json
import time
from datetime import datetime

NATS_MONITORING_URL = "http://localhost:8222"

async def get_jetstream_stats():
    """Fetch JetStream statistics from NATS monitoring endpoint"""
    try:
        async with aiohttp.ClientSession() as session:
            # Get general server info
            async with session.get(f"{NATS_MONITORING_URL}/varz") as resp:
                if resp.status == 200:
                    server_info = await resp.json()
                else:
                    return None
            
            # Get JetStream info
            async with session.get(f"{NATS_MONITORING_URL}/jsz") as resp:
                if resp.status == 200:
                    js_info = await resp.json()
                else:
                    return None
                    
            return {
                "server": server_info,
                "jetstream": js_info,
                "timestamp": time.time()
            }
    except Exception as e:
        print(f"Error fetching stats: {e}")
        return None

def format_bytes(bytes_val):
    """Format bytes in human readable format"""
    for unit in ['B', 'KB', 'MB', 'GB']:
        if bytes_val < 1024.0:
            return f"{bytes_val:.1f} {unit}"
        bytes_val /= 1024.0
    return f"{bytes_val:.1f} TB"

def format_rate(rate):
    """Format rate in human readable format"""
    if rate >= 1000000:
        return f"{rate/1000000:.1f}M/sec"
    elif rate >= 1000:
        return f"{rate/1000:.1f}K/sec"
    else:
        return f"{rate:.1f}/sec"

async def monitor_performance():
    """Main monitoring loop"""
    print("🚀 NATS JetStream Performance Monitor")
    print("=" * 60)
    
    last_stats = None
    
    while True:
        try:
            stats = await get_jetstream_stats()
            if not stats:
                print("❌ Failed to fetch statistics")
                await asyncio.sleep(5)
                continue
            
            server = stats["server"]
            js = stats["jetstream"]
            
            # Clear screen and print header
            print("\033[H\033[J")  # Clear screen
            print(f"🚀 NATS JetStream Performance Monitor - {datetime.now().strftime('%H:%M:%S')}")
            print("=" * 80)
            
            # Server stats
            print(f"📊 Server Stats:")
            print(f"   Connections: {server.get('connections', 0)}")
            print(f"   Messages In: {server.get('in_msgs', 0):,}")
            print(f"   Messages Out: {server.get('out_msgs', 0):,}")
            print(f"   Bytes In: {format_bytes(server.get('in_bytes', 0))}")
            print(f"   Bytes Out: {format_bytes(server.get('out_bytes', 0))}")
            print(f"   Uptime: {server.get('uptime', 'N/A')}")
            print()
            
            # JetStream stats
            if js and 'streams' in js:
                print(f"🌊 JetStream Stats:")
                print(f"   Memory Used: {format_bytes(js.get('memory', 0))}")
                print(f"   Storage Used: {format_bytes(js.get('store', 0))}")
                print(f"   API Requests: {js.get('api', {}).get('total', 0):,}")
                print()
                
                # Stream details
                streams = js.get('streams', [])
                if streams:
                    print(f"📈 Stream Details:")
                    for stream in streams:
                        config = stream.get('config', {})
                        state = stream.get('state', {})
                        
                        print(f"   Stream: {config.get('name', 'Unknown')}")
                        print(f"     Messages: {state.get('messages', 0):,}")
                        print(f"     Bytes: {format_bytes(state.get('bytes', 0))}")
                        print(f"     First Seq: {state.get('first_seq', 0)}")
                        print(f"     Last Seq: {state.get('last_seq', 0)}")
                        
                        # Calculate rates if we have previous stats
                        if last_stats:
                            time_diff = stats["timestamp"] - last_stats["timestamp"]
                            if time_diff > 0:
                                last_streams = last_stats.get("jetstream", {}).get("streams", [])
                                for last_stream in last_streams:
                                    if last_stream.get('config', {}).get('name') == config.get('name'):
                                        last_state = last_stream.get('state', {})
                                        msg_diff = state.get('messages', 0) - last_state.get('messages', 0)
                                        bytes_diff = state.get('bytes', 0) - last_state.get('bytes', 0)
                                        
                                        msg_rate = msg_diff / time_diff
                                        bytes_rate = bytes_diff / time_diff
                                        
                                        print(f"     📊 Rate: {format_rate(msg_rate)} ({format_bytes(bytes_rate)}/sec)")
                                        break
                        print()
                else:
                    print("   No streams found")
            else:
                print("🌊 JetStream: Not available or no data")
            
            # Performance tips
            print("💡 Performance Tips:")
            print("   • Target: 10,000 messages/second")
            print("   • Monitor queue sizes and memory usage")
            print("   • Check for any error messages in logs")
            print("   • Use Ctrl+C to stop monitoring")
            
            last_stats = stats
            await asyncio.sleep(2)  # Update every 2 seconds
            
        except KeyboardInterrupt:
            print("\n👋 Monitoring stopped")
            break
        except Exception as e:
            print(f"❌ Error in monitoring loop: {e}")
            await asyncio.sleep(5)

if __name__ == "__main__":
    asyncio.run(monitor_performance())
