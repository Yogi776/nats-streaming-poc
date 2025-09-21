#!/usr/bin/env python3
import asyncio
import os
from nats.aio.client import Client as NATS

async def update_stream():
    """Update NATS JetStream stream to include both subjects"""
    nc = NATS()
    await nc.connect("nats://localhost:4222")
    
    js = nc.jetstream()
    
    try:
        # Delete the existing stream
        await js.delete_stream("RANDOMUSER")
        print("✅ Deleted existing stream RANDOMUSER")
        
        # Create new stream with both subjects
        await js.add_stream(
            name="RANDOMUSER",
            subjects=["randomuser.flattened.v1", "randomuser.benthos.v1"]
        )
        print("✅ Created new stream RANDOMUSER with subjects:")
        print("   - randomuser.flattened.v1")
        print("   - randomuser.benthos.v1")
        
    except Exception as e:
        print(f"❌ Error updating stream: {e}")
    
    await nc.close()

if __name__ == "__main__":
    asyncio.run(update_stream())
