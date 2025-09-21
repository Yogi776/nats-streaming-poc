import os
import asyncio
import ujson
from nats.aio.client import Client as NATS

NATS_URL = os.getenv("NATS_URL", "nats://localhost:4222")
STREAM_NAME = os.getenv("STREAM_NAME", "RANDOMUSER")
CONSUMER_NAME = os.getenv("CONSUMER_NAME", "cursor-consumer")
SUBJECT = os.getenv("SUBJECT", "randomuser.benthos.v1")
DELIVER_ALL_AVAILABLE = os.getenv("DELIVER_ALL_AVAILABLE", "false").lower() == "true"

async def message_handler(msg):
    try:
        # Handle raw RandomUser API format from mock API via Benthos
        data = ujson.loads(msg.data.decode("utf-8"))
        
        # Extract user data (direct format from mock API)
        name = data.get("name", {})
        location = data.get("location", {})
        dob = data.get("dob", {})
        
        print("--- message ---")
        print(f"name: {name.get('first')} {name.get('last')}, email: {data.get('email')}")
        print(f"country: {location.get('country')}, dob_age: {dob.get('age')}")
        print(f"gender: {data.get('gender')}, phone: {data.get('phone')}")
    except Exception as e:
        print(f"[cursor] failed to decode: {e}")

async def main():
    nc = NATS()
    await nc.connect(NATS_URL)
    
    # Create JetStream context
    js = nc.jetstream()
    
    # Wait for stream to exist (with retries)
    print(f"[cursor] Waiting for stream {STREAM_NAME} to be available...")
    for attempt in range(30):  # Wait up to 30 seconds
        try:
            stream_info = await js.stream_info(STREAM_NAME)
            print(f"[cursor] Found stream {STREAM_NAME}")
            break
        except Exception as e:
            if attempt < 29:
                print(f"[cursor] Stream not ready, retrying in 1s... (attempt {attempt + 1}/30)")
                await asyncio.sleep(1)
            else:
                print(f"[cursor] Failed to find stream after 30 attempts: {e}")
                return
    
    # Create or get the consumer
    try:
        deliver_policy = "new" if not DELIVER_ALL_AVAILABLE else "all"
        await js.add_consumer(
            stream=STREAM_NAME,
            durable_name=CONSUMER_NAME,
            deliver_policy=deliver_policy
        )
        print(f"[cursor] Created consumer {CONSUMER_NAME}")
    except Exception as e:
        print(f"[cursor] Consumer {CONSUMER_NAME} already exists or error: {e}")

    # Subscribe to the consumer using pull subscription
    message_count = 0
    start_time = asyncio.get_event_loop().time()
    
    subscription = await js.pull_subscribe(SUBJECT, durable=CONSUMER_NAME)
    print(f"[cursor] Subscribed to {SUBJECT} with consumer {CONSUMER_NAME}")

    # Keep the subscriber alive and process messages
    try:
        while True:
            try:
                # Fetch messages in batches
                messages = await subscription.fetch(batch=10, timeout=1.0)
                for msg in messages:
                    await message_handler(msg)
                    await msg.ack()
                    
                    message_count += 1
                    if message_count % 1000 == 0:
                        elapsed = asyncio.get_event_loop().time() - start_time
                        rate = message_count / elapsed if elapsed > 0 else 0
                        print(f"[cursor] Processed {message_count} messages, rate: {rate:.1f} msg/sec")
            except Exception as e:
                if "timeout" not in str(e).lower():
                    print(f"[cursor] Error fetching messages: {e}")
                await asyncio.sleep(0.1)
    except KeyboardInterrupt:
        print("[cursor] Shutting down...")
    finally:
        await subscription.unsubscribe()
        await nc.close()

if __name__ == "__main__":
    asyncio.run(main())
