import os
import asyncio
import aiohttp
import ujson
import time
from nats.aio.client import Client as NATS

NATS_URL = os.getenv("NATS_URL", "nats://localhost:4222")
STREAM_NAME = os.getenv("STREAM_NAME", "RANDOMUSER")
SUBJECT = os.getenv("SUBJECT", "randomuser.flattened.v1")
TARGET_RATE_PER_SECOND = int(os.getenv("TARGET_RATE_PER_SECOND", "10000"))
BATCH_SIZE = int(os.getenv("BATCH_SIZE", "100"))  # Larger batches for efficiency
RANDOMUSER_URL = os.getenv("RANDOMUSER_URL", "https://randomuser.me/api?results=100")  # Fetch more at once
CONCURRENT_PUBLISHERS = int(os.getenv("CONCURRENT_PUBLISHERS", "10"))  # Multiple async publishers

def flatten(prefix, obj, out):
    """
    Optimized iterative flattening - O(n) time complexity.
    Uses stack to avoid recursion overhead and string concatenation optimization.
    """
    # Use deque for O(1) append/pop operations
    from collections import deque
    stack = deque([(prefix, obj)])
    
    while stack:
        current_prefix, current_obj = stack.pop()
        
        if isinstance(current_obj, dict):
            # Process dict items in reverse order to maintain original order
            for k, v in reversed(list(current_obj.items())):
                new_prefix = f"{current_prefix}.{k}" if current_prefix else k
                stack.append((new_prefix, v))
        elif isinstance(current_obj, list):
            # Process list items in reverse order
            for i in range(len(current_obj) - 1, -1, -1):
                new_prefix = f"{current_prefix}[{i}]"
                stack.append((new_prefix, current_obj[i]))
        else:
            out[current_prefix] = current_obj
    
    return out

async def fetch_random_users(session, url, batch_size):
    # randomuser supports ?results=N; override batch_size dynamically
    if "results=" in url:
        base, _, _ = url.partition("results=")
        if "&" in base:
            # unlikely path; keep simple
            pass
    qs = "&" if "?" in url else "?"
    final_url = url
    if "results=" not in url:
        final_url = f"{url}{qs}results={batch_size}"
    else:
        # replace existing results
        import re
        final_url = re.sub(r"(results=)\d+", rf"\g<1>{batch_size}", url)

    async with session.get(final_url, timeout=20) as resp:
        resp.raise_for_status()
        data = await resp.json(loads=ujson.loads)
        return data

def map_randomuser_record(r):
    """
    Optimized mapping with cached dict lookups - O(1) access pattern.
    Pre-cache nested dict access to avoid repeated .get() calls.
    """
    flat = flatten("", r, {})
    
    # Cache nested dict access for performance - O(1) vs O(n) repeated lookups
    name = r.get("name", {})
    dob = r.get("dob", {})
    registered = r.get("registered", {})
    location = r.get("location", {})
    street = location.get("street", {}) if location else {}
    coordinates = location.get("coordinates", {}) if location else {}
    login = r.get("login", {})
    picture = r.get("picture", {})
    
    # Pre-built normalized dict with cached lookups
    norm = {
        "seed_source": "randomuser",
        "name_title": name.get("title"),
        "name_first": name.get("first"),
        "name_last": name.get("last"),
        "gender": r.get("gender"),
        "email": r.get("email"),
        "phone": r.get("phone"),
        "cell": r.get("cell"),
        "nat": r.get("nat"),
        "dob_date": dob.get("date"),
        "dob_age": dob.get("age"),
        "registered_date": registered.get("date"),
        "registered_age": registered.get("age"),
        "location_street_number": street.get("number"),
        "location_street_name": street.get("name"),
        "location_city": location.get("city"),
        "location_state": location.get("state"),
        "location_country": location.get("country"),
        "location_postcode": location.get("postcode"),
        "location_coordinates_latitude": coordinates.get("latitude"),
        "location_coordinates_longitude": coordinates.get("longitude"),
        "login_uuid": login.get("uuid"),
        "login_username": login.get("username"),
        "login_sha256": login.get("sha256"),
        "picture_large": picture.get("large"),
        "picture_thumbnail": picture.get("thumbnail"),
    }
    return {"flattened": flat, "normalized": norm}

async def publisher_worker(worker_id: int, js, session, message_queue: asyncio.Queue):
    """Individual publisher worker that consumes from message queue and publishes to NATS"""
    published_count = 0
    start_time = time.time()
    
    while True:
        try:
            # Get message from queue
            message_data = await message_queue.get()
            if message_data is None:  # Shutdown signal
                break
                
            # Publish to JetStream (no await for ack to maximize throughput)
            await js.publish(SUBJECT, ujson.dumps(message_data).encode("utf-8"))
            published_count += 1
            
            # Log progress every 1000 messages
            if published_count % 1000 == 0:
                elapsed = time.time() - start_time
                rate = published_count / elapsed if elapsed > 0 else 0
                print(f"[publisher-{worker_id}] Published {published_count} messages, rate: {rate:.1f} msg/sec")
                
            message_queue.task_done()
        except Exception as e:
            print(f"[publisher-{worker_id}] error: {e}", flush=True)
            message_queue.task_done()

async def data_generator(session, message_queue: asyncio.Queue):
    """Generates data and feeds the message queue"""
    generated_count = 0
    start_time = time.time()
    
    # Pre-fetch a batch of users to cycle through for performance
    print("[generator] Pre-fetching user data...")
    payload = await fetch_random_users(session, RANDOMUSER_URL, BATCH_SIZE)
    user_pool = payload.get("results", [])
    info = payload.get("info", {})
    
    if not user_pool:
        print("[generator] No users fetched, exiting")
        return
        
    print(f"[generator] Pre-fetched {len(user_pool)} users, starting generation...")
    
    # Calculate target interval between messages
    target_interval = 1.0 / TARGET_RATE_PER_SECOND
    
    while True:
        try:
            # Cycle through pre-fetched users for performance
            for user in user_pool:
                mapped = map_randomuser_record(user)
                message_data = {
                    "meta": {
                        "source": "randomuser.me",
                        "seed": info.get("seed"),
                        "version": info.get("version"),
                        "generated_at": time.time(),
                    },
                    "data": mapped["normalized"],
                    "all_fields_flat": mapped["flattened"],
                }
                
                # Add to queue (non-blocking)
                try:
                    message_queue.put_nowait(message_data)
                    generated_count += 1
                    
                    # Log progress
                    if generated_count % 5000 == 0:
                        elapsed = time.time() - start_time
                        rate = generated_count / elapsed if elapsed > 0 else 0
                        print(f"[generator] Generated {generated_count} messages, rate: {rate:.1f} msg/sec, queue size: {message_queue.qsize()}")
                    
                    # Rate limiting - sleep to maintain target rate
                    await asyncio.sleep(target_interval)
                    
                except asyncio.QueueFull:
                    # If queue is full, wait a bit
                    await asyncio.sleep(0.001)
                    
        except Exception as e:
            print(f"[generator] error: {e}", flush=True)
            await asyncio.sleep(1)

async def main():
    nc = NATS()
    await nc.connect(NATS_URL)
    
    # Create JetStream context
    js = nc.jetstream()
    
    # Create or get the stream with multiple subjects
    try:
        await js.add_stream(name=STREAM_NAME, subjects=[SUBJECT, "randomuser.benthos.v1"])
        print(f"[publisher] Created stream {STREAM_NAME} with subjects: {SUBJECT}, randomuser.benthos.v1")
    except Exception as e:
        print(f"[publisher] Stream {STREAM_NAME} already exists or error: {e}")

    # Create message queue (large buffer for high throughput)
    message_queue = asyncio.Queue(maxsize=50000)
    
    async with aiohttp.ClientSession() as session:
        # Start data generator
        generator_task = asyncio.create_task(data_generator(session, message_queue))
        
        # Start multiple publisher workers
        publisher_tasks = []
        for i in range(CONCURRENT_PUBLISHERS):
            task = asyncio.create_task(publisher_worker(i, js, session, message_queue))
            publisher_tasks.append(task)
        
        print(f"[publisher] Started {CONCURRENT_PUBLISHERS} publisher workers, target rate: {TARGET_RATE_PER_SECOND} msg/sec")
        
        try:
            # Wait for all tasks
            await asyncio.gather(generator_task, *publisher_tasks)
        except KeyboardInterrupt:
            print("[publisher] Shutting down...")
            # Send shutdown signals
            for _ in range(CONCURRENT_PUBLISHERS):
                await message_queue.put(None)
            # Cancel tasks
            generator_task.cancel()
            for task in publisher_tasks:
                task.cancel()

if __name__ == "__main__":
    asyncio.run(main())
