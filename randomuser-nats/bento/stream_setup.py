import asyncio
from nats.aio.client import Client as NATS

async def setup_stream():
    """Setup NATS JetStream stream with multiple subjects"""
    nc = NATS()
    await nc.connect("nats://nats:4222")
    
    js = nc.jetstream()
    
    try:
        # Try to update the existing stream to include both subjects
        await js.add_stream(
            name="RANDOMUSER",
            subjects=["randomuser.flattened.v1", "randomuser.benthos.v1"]
        )
        print("✅ Updated stream RANDOMUSER with both subjects")
    except Exception as e:
        print(f"❌ Error updating stream: {e}")
        
        # If update fails, try to delete and recreate
        try:
            await js.delete_stream("RANDOMUSER")
            print("🗑️ Deleted existing stream")
            
            await js.add_stream(
                name="RANDOMUSER",
                subjects=["randomuser.flattened.v1", "randomuser.benthos.v1"]
            )
            print("✅ Created new stream RANDOMUSER with both subjects")
        except Exception as e2:
            print(f"❌ Error recreating stream: {e2}")
    
    await nc.close()

if __name__ == "__main__":
    asyncio.run(setup_stream())
