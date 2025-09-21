import os
import asyncio
import ujson
from nats.aio.client import Client as NATS

NATS_URL = os.getenv("NATS_URL", "nats://localhost:4222")
STREAM_NAME = os.getenv("STREAM_NAME", "RANDOMUSER")
CONSUMER_NAME = os.getenv("CONSUMER_NAME", "benthos-consumer")
SUBJECT = os.getenv("SUBJECT", "randomuser.benthos.v1")

async def message_handler(msg):
    try:
        data = ujson.loads(msg.data.decode("utf-8"))
        print("--- Benthos Message ---")
        print(f"Name: {data.get('first_name')} {data.get('last_name')}")
        print(f"Email: {data.get('email')}")
        print(f"Country: {data.get('country')}, Age: {data.get('age')}")
        print(f"Phone: {data.get('phone')}, Cell: {data.get('cell')}")
        print(f"City: {data.get('city')}, State: {data.get('state')}")
        print(f"Seed: {data.get('seed')}, Version: {data.get('version')}")
        print("---")
    except Exception as e:
        print(f"[benthos-consumer] failed to decode: {e}")

async def main():
    nc = NATS()
    await nc.connect(NATS_URL)
    
    # Create JetStream context
    js = nc.jetstream()
    
    # Wait for stream to exist (with retries)
    print(f"[benthos-consumer] Waiting for stream {STREAM_NAME} to be available...")
    for attempt in range(30):  # Wait up to 30 seconds
        try:
            stream_info = await js.stream_info(STREAM_NAME)
            print(f"[benthos-consumer] Found stream {STREAM_NAME}")
            break
        except Exception as e:
            if attempt < 29:
                print(f"[benthos-consumer] Stream not ready, retrying in 1s... (attempt {attempt + 1}/30)")
                await asyncio.sleep(1)
            else:
                print(f"[benthos-consumer] Failed to find stream after 30 attempts: {e}")
                return
    
    # Create or get the consumer
    try:
        await js.add_consumer(
            stream=STREAM_NAME,
            durable_name=CONSUMER_NAME,
            deliver_policy="new",
            filter_subject=SUBJECT
        )
        print(f"[benthos-consumer] Created consumer {CONSUMER_NAME}")
    except Exception as e:
        print(f"[benthos-consumer] Consumer {CONSUMER_NAME} already exists or error: {e}")

    # Subscribe to the consumer using pull subscription
    message_count = 0
    start_time = asyncio.get_event_loop().time()
    
    subscription = await js.pull_subscribe(SUBJECT, durable=CONSUMER_NAME)
    print(f"[benthos-consumer] Subscribed to {SUBJECT} with consumer {CONSUMER_NAME}")

    # Keep the subscriber alive and process messages
    try:
        while True:
            try:
                # Fetch messages in batches
                messages = await subscription.fetch(batch=5, timeout=2.0)
                for msg in messages:
                    await message_handler(msg)
                    await msg.ack()
                    
                    message_count += 1
                    if message_count % 100 == 0:
                        elapsed = asyncio.get_event_loop().time() - start_time
                        rate = message_count / elapsed if elapsed > 0 else 0
                        print(f"[benthos-consumer] Processed {message_count} messages, rate: {rate:.1f} msg/sec")
            except Exception as e:
                if "timeout" not in str(e).lower():
                    print(f"[benthos-consumer] Error fetching messages: {e}")
                await asyncio.sleep(0.1)
    except KeyboardInterrupt:
        print("[benthos-consumer] Shutting down...")
    finally:
        await subscription.unsubscribe()
        await nc.close()

if __name__ == "__main__":
    asyncio.run(main())
