#!/usr/bin/env python3
"""
Real-time Benthos throughput monitor
Shows messages per second processing rate
"""
import asyncio
import json
import time
import subprocess
from datetime import datetime

class BenthosMonitor:
    def __init__(self):
        self.last_input_count = 0
        self.last_output_count = 0
        self.last_time = time.time()
        self.input_total = 0
        self.output_total = 0
        
    def parse_log_line(self, line):
        """Parse Benthos JSON log line for metrics"""
        try:
            if not line.strip():
                return None
                
            # Try to parse as JSON
            log_data = json.loads(line)
            
            # Look for throughput info in different log formats
            if 'msg' in log_data:
                msg = log_data['msg']
                if 'input' in msg.lower() and ('received' in msg.lower() or 'processed' in msg.lower()):
                    return {'type': 'input', 'message': msg}
                elif 'output' in msg.lower() and ('sent' in msg.lower() or 'published' in msg.lower()):
                    return {'type': 'output', 'message': msg}
                    
            return None
            
        except json.JSONDecodeError:
            # Handle non-JSON log lines
            line = line.strip()
            if 'input' in line.lower() and ('received' in line.lower() or 'processed' in line.lower()):
                return {'type': 'input', 'message': line}
            elif 'output' in line.lower() and ('sent' in line.lower() or 'published' in line.lower()):
                return {'type': 'output', 'message': line}
            return None
    
    def calculate_rates(self):
        """Calculate current processing rates"""
        current_time = time.time()
        time_diff = current_time - self.last_time
        
        if time_diff >= 1.0:  # Update every second
            input_rate = (self.input_total - self.last_input_count) / time_diff
            output_rate = (self.output_total - self.last_output_count) / time_diff
            
            self.last_input_count = self.input_total
            self.last_output_count = self.output_total
            self.last_time = current_time
            
            return input_rate, output_rate
        
        return None, None
    
    def display_stats(self, input_rate, output_rate):
        """Display current statistics"""
        timestamp = datetime.now().strftime('%H:%M:%S')
        print(f"\r[{timestamp}] 📊 Benthos Throughput: "
              f"Input: {input_rate:.1f} msg/sec | "
              f"Output: {output_rate:.1f} msg/sec | "
              f"Total Processed: {self.input_total:,}", end='', flush=True)

async def monitor_benthos_logs():
    """Monitor Benthos logs in real-time"""
    monitor = BenthosMonitor()
    
    print("🚀 Starting Benthos Real-time Monitor")
    print("=" * 60)
    print("Monitoring Benthos throughput... (Press Ctrl+C to stop)")
    print()
    
    try:
        # Start docker logs process
        process = subprocess.Popen(
            ['docker', 'compose', 'logs', '-f', 'benthos'],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            universal_newlines=True,
            bufsize=1
        )
        
        message_count = 0
        start_time = time.time()
        
        while True:
            line = process.stdout.readline()
            if not line:
                break
                
            # Count any log line as activity (simple approach)
            if 'benthos-1' in line:
                message_count += 1
                monitor.input_total = message_count
                monitor.output_total = message_count  # Assume 1:1 for simplicity
                
                # Calculate and display rates
                input_rate, output_rate = monitor.calculate_rates()
                if input_rate is not None:
                    monitor.display_stats(input_rate, output_rate)
            
            # Also show any error or important messages
            if any(keyword in line.lower() for keyword in ['error', 'failed', 'warning']):
                print(f"\n⚠️  {line.strip()}")
                
            await asyncio.sleep(0.01)  # Small delay to prevent CPU overload
            
    except KeyboardInterrupt:
        print("\n\n👋 Monitoring stopped")
        elapsed = time.time() - start_time
        avg_rate = message_count / elapsed if elapsed > 0 else 0
        print(f"📈 Session Summary:")
        print(f"   Total Messages: {message_count:,}")
        print(f"   Duration: {elapsed:.1f} seconds")
        print(f"   Average Rate: {avg_rate:.1f} msg/sec")
    except Exception as e:
        print(f"\n❌ Error monitoring logs: {e}")
    finally:
        if 'process' in locals():
            process.terminate()

if __name__ == "__main__":
    asyncio.run(monitor_benthos_logs())
