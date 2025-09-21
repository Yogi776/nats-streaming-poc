#!/usr/bin/env python3
"""
Real-time Benthos Performance Dashboard
Web interface showing processing speed and statistics
"""
import asyncio
import json
import time
from datetime import datetime
from flask import Flask, render_template_string, jsonify
import threading
import os
import ujson
from nats.aio.client import Client as NATS

app = Flask(__name__)

# Global stats
stats = {
    'current_rate': 0,
    'total_messages': 0,
    'avg_rate': 0,
    'uptime': 0,
    'last_message': None,
    'start_time': time.time(),
    'status': 'Starting...'
}

HTML_TEMPLATE = """
<!DOCTYPE html>
<html>
<head>
    <title>Benthos Performance Dashboard</title>
    <meta charset="utf-8">
    <meta name="viewport" content="width=device-width, initial-scale=1">
    <style>
        body { font-family: Arial, sans-serif; margin: 0; padding: 20px; background: #f5f5f5; }
        .container { max-width: 1200px; margin: 0 auto; }
        .header { text-align: center; margin-bottom: 30px; }
        .stats-grid { display: grid; grid-template-columns: repeat(auto-fit, minmax(250px, 1fr)); gap: 20px; margin-bottom: 30px; }
        .stat-card { background: white; padding: 20px; border-radius: 8px; box-shadow: 0 2px 4px rgba(0,0,0,0.1); }
        .stat-value { font-size: 2em; font-weight: bold; color: #2196F3; }
        .stat-label { color: #666; margin-top: 5px; }
        .status { padding: 10px; border-radius: 4px; margin-bottom: 20px; }
        .status.running { background: #4CAF50; color: white; }
        .status.error { background: #f44336; color: white; }
        .log-container { background: white; padding: 20px; border-radius: 8px; box-shadow: 0 2px 4px rgba(0,0,0,0.1); }
        .log-entry { font-family: monospace; padding: 5px; border-bottom: 1px solid #eee; }
        .refresh-info { text-align: center; color: #666; margin-top: 10px; }
        .chart-container { background: white; padding: 20px; border-radius: 8px; box-shadow: 0 2px 4px rgba(0,0,0,0.1); margin-bottom: 20px; }
        .current-record-display { margin-top: 15px; }
        .current-record-card { background: #f8f9fa; border: 2px solid #28a745; border-radius: 10px; padding: 20px; }
        .current-record-card h4 { color: #28a745; margin-top: 0; font-size: 1.2em; }
        .record-field { margin: 10px 0; padding: 8px; background: white; border-radius: 5px; border-left: 4px solid #007bff; }
        .record-field strong { color: #495057; }
        .record-field span { color: #28a745; font-weight: bold; }
        .waiting-message { text-align: center; color: #6c757d; font-style: italic; padding: 20px; }
    </style>
    <script>
        function updateStats() {
            fetch('/api/stats')
                .then(response => response.json())
                .then(data => {
                    // Update status
                    document.getElementById('status').textContent = data.status;
                    document.getElementById('last-update').textContent = new Date().toLocaleTimeString();
                    
                    // Update statistics
                    document.getElementById('total-messages').textContent = data.total_messages || 0;
                    document.getElementById('current-rate').textContent = (data.current_rate || 0).toFixed(1);
                    document.getElementById('avg-rate').textContent = (data.avg_rate || 0).toFixed(1);
                    document.getElementById('uptime').textContent = formatUptime(data.uptime || 0);
                    
                    // Update latest message if available
                    if (data.last_message) {
                        document.getElementById('record-name').textContent = data.last_message.name || 'N/A';
                        document.getElementById('record-email').textContent = data.last_message.email || 'N/A';
                        document.getElementById('record-location').textContent = 
                            (data.last_message.city || 'N/A') + ', ' + 
                            (data.last_message.state || 'N/A') + ', ' + 
                            (data.last_message.country || 'N/A');
                        document.getElementById('record-age').textContent = data.last_message.age || 'N/A';
                        document.getElementById('record-gender').textContent = data.last_message.gender || 'N/A';
                        document.getElementById('record-phone').textContent = data.last_message.phone || 'N/A';
                        document.getElementById('record-cell').textContent = data.last_message.cell || 'N/A';
                        document.getElementById('record-processed').textContent = data.last_message.processed_at || 'N/A';
                    }
                })
                .catch(error => {
                    console.error('Error updating stats:', error);
                    document.getElementById('status').textContent = 'Connection Error';
                });
        }
        
        function formatUptime(seconds) {
            const hours = Math.floor(seconds / 3600);
            const minutes = Math.floor((seconds % 3600) / 60);
            const secs = Math.floor(seconds % 60);
            return hours + 'h ' + minutes + 'm ' + secs + 's';
        }
        
        setInterval(updateStats, 100); // Update every 100 milliseconds
        updateStats(); // Initial load
    </script>
</head>
<body>
    <div class="container">
        <div class="header">
            <h1>🚀 Benthos Performance Dashboard</h1>
            <div class="status running" id="status-bar">
                Status: <span id="status">{{ stats.status }}</span>
            </div>
        </div>
        
        <div class="stats-grid">
            <div class="stat-card">
                <div class="stat-value" id="total-messages">{{ stats.total_messages }}</div>
                <div class="stat-label">Total Messages</div>
            </div>
            <div class="stat-card">
                <div class="stat-value" id="current-rate">{{ "%.1f"|format(stats.current_rate) }}</div>
                <div class="stat-label">Current Rate (msg/sec)</div>
            </div>
            <div class="stat-card">
                <div class="stat-value" id="avg-rate">{{ "%.1f"|format(stats.avg_rate) }}</div>
                <div class="stat-label">Average Rate (msg/sec)</div>
            </div>
            <div class="stat-card">
                <div class="stat-value" id="uptime">{{ uptime_str }}</div>
                <div class="stat-label">Uptime</div>
            </div>
        </div>
        
        {% if stats.last_message %}
        <div class="current-record-display">
            <div class="current-record-card">
                <h4>🔄 Latest Processed Record</h4>
                <div class="record-field">
                    <strong>Name:</strong> <span id="record-name">{{ stats.last_message.name }}</span>
                </div>
                <div class="record-field">
                    <strong>Email:</strong> <span id="record-email">{{ stats.last_message.email }}</span>
                </div>
                <div class="record-field">
                    <strong>Location:</strong> <span id="record-location">{{ stats.last_message.city }}, {{ stats.last_message.state }}, {{ stats.last_message.country }}</span>
                </div>
                <div class="record-field">
                    <strong>Age:</strong> <span id="record-age">{{ stats.last_message.age }}</span> | 
                    <strong>Gender:</strong> <span id="record-gender">{{ stats.last_message.gender }}</span>
                </div>
                <div class="record-field">
                    <strong>Phone:</strong> <span id="record-phone">{{ stats.last_message.phone }}</span> | 
                    <strong>Cell:</strong> <span id="record-cell">{{ stats.last_message.cell }}</span>
                </div>
                <div class="record-field">
                    <strong>Processed:</strong> <span id="record-processed">{{ stats.last_message.processed_at }}</span>
                </div>
            </div>
        </div>
        {% else %}
        <div class="current-record-display">
            <div class="waiting-message">
                ⏳ Waiting for messages...
            </div>
        </div>
        {% endif %}
        
        <div class="refresh-info">
            📡 Auto-refreshing every 100ms | Last update: <span id="last-update">{{ current_time }}</span>
        </div>
        
        <div class="refresh-info">
            <p><strong>Monitoring URLs:</strong></p>
            <p>• NATS Dashboard: <a href="http://localhost:8222" target="_blank">http://localhost:8222</a></p>
            <p>• Benthos API: <a href="http://localhost:4195" target="_blank">http://localhost:4195</a></p>
        </div>
    </div>
</body>
</html>
"""

async def monitor_messages():
    """Background task to monitor NATS messages"""
    global stats
    
    while True:
        try:
            nc = NATS()
            await nc.connect(os.getenv("NATS_URL", "nats://nats:4222"))
            js = nc.jetstream()
            
            # Create consumer
            try:
                await js.add_consumer(
                    stream="RANDOMUSER",
                    durable_name="dashboard-monitor",
                    deliver_policy="new",
                    filter_subject="randomuser.benthos.v1"
                )
            except:
                pass  # Consumer exists
            
            subscription = await js.pull_subscribe("randomuser.benthos.v1", durable="dashboard-monitor")
            stats['status'] = 'Connected - Monitoring messages'
            
            message_count = 0
            start_time = time.time()
            last_time = start_time
            last_count = 0
            
            while True:
                try:
                    messages = await subscription.fetch(batch=10, timeout=1.0)
                    for msg in messages:
                        try:
                            data = ujson.loads(msg.data.decode("utf-8"))
                            message_count += 1
                            
                            # Update stats
                            current_time = time.time()
                            stats['total_messages'] = message_count
                            stats['uptime'] = current_time - stats['start_time']
                            stats['avg_rate'] = message_count / (current_time - start_time) if current_time > start_time else 0
                            
                            # Calculate current rate every 5 seconds
                            if current_time - last_time >= 5.0:
                                time_diff = current_time - last_time
                                msg_diff = message_count - last_count
                                stats['current_rate'] = msg_diff / time_diff
                                last_time = current_time
                                last_count = message_count
                            
                            # Handle raw API data structure
                            name_data = data.get('name', {})
                            location_data = data.get('location', {})
                            dob_data = data.get('dob', {})
                            login_data = data.get('login', {})
                            registered_data = data.get('registered', {})
                            street_data = location_data.get('street', {}) if location_data else {}
                            coords_data = location_data.get('coordinates', {}) if location_data else {}
                            
                            stats['last_message'] = {
                                'name': f"{name_data.get('first', 'N/A')} {name_data.get('last', 'N/A')}",
                                'email': data.get('email', 'N/A'),
                                'country': location_data.get('country', 'N/A'),
                                'city': location_data.get('city', 'N/A'),
                                'state': location_data.get('state', 'N/A'),
                                'age': dob_data.get('age', 'N/A'),
                                'gender': data.get('gender', 'N/A'),
                                'phone': data.get('phone', 'N/A'),
                                'cell': data.get('cell', 'N/A'),
                                'nat': data.get('nat', 'N/A'),
                                'postcode': location_data.get('postcode', 'N/A'),
                                'street_name': street_data.get('name', 'N/A'),
                                'street_number': street_data.get('number', 'N/A'),
                                'latitude': coords_data.get('latitude', 'N/A'),
                                'longitude': coords_data.get('longitude', 'N/A'),
                                'login_username': login_data.get('username', 'N/A'),
                                'title': name_data.get('title', 'N/A'),
                                'registered_date': registered_data.get('date', 'N/A'),
                                'processed_at': time.strftime('%Y-%m-%d %H:%M:%S')
                            }
                            
                            await msg.ack()
                        except Exception as e:
                            await msg.ack()
                            
                except Exception as e:
                    if "timeout" not in str(e).lower():
                        stats['status'] = f'Error: {str(e)[:50]}...'
                    await asyncio.sleep(0.1)
                    
        except Exception as e:
            stats['status'] = f'Connection error: {str(e)[:50]}...'
            await asyncio.sleep(5)  # Wait before reconnecting

def format_uptime(seconds):
    hours = int(seconds // 3600)
    minutes = int((seconds % 3600) // 60)
    secs = int(seconds % 60)
    return f"{hours}h {minutes}m {secs}s"

@app.route('/')
def dashboard():
    uptime_str = format_uptime(stats['uptime'])
    current_time = datetime.now().strftime('%H:%M:%S')
    return render_template_string(HTML_TEMPLATE, stats=stats, uptime_str=uptime_str, current_time=current_time)

@app.route('/api/stats')
def api_stats():
    return jsonify(stats)

def run_monitor():
    """Run the async monitor in a separate thread"""
    loop = asyncio.new_event_loop()
    asyncio.set_event_loop(loop)
    loop.run_until_complete(monitor_messages())

if __name__ == '__main__':
    # Start background monitoring
    monitor_thread = threading.Thread(target=run_monitor, daemon=True)
    monitor_thread.start()
    
    print("🚀 Starting Benthos Performance Dashboard")
    print("📊 Dashboard available at: http://localhost:5000")
    print("📡 Monitoring NATS messages...")
    
    app.run(host='0.0.0.0', port=5000, debug=False)
