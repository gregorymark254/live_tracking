import asyncio
import json
import os
import time

from aiokafka import AIOKafkaProducer
from geopy.geocoders import Nominatim

producer: AIOKafkaProducer | None = None
KAFKA_URL = os.getenv("KAFKA_URL")
topic_name = "driver-location"

async def connect_to_kafka():
    """ Establish connection to Kafka """
    global producer

    try:
        # Start async producer
        producer = AIOKafkaProducer(
            bootstrap_servers=KAFKA_URL,
            value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        )
        await producer.start()
        print("[INFO] Connected to Kafka")

    except Exception as e:
        print(f"[ERROR] Could not connect to Kafka: {e}")
        raise e

async def get_kafka_producer() -> AIOKafkaProducer:
    """Lazy init Kafka producer"""
    global producer
    if producer is None:
        producer = AIOKafkaProducer(
            bootstrap_servers=KAFKA_URL,
            value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        )
        await producer.start()
    return producer

def get_coordinates(address: str):
    geolocator = Nominatim(user_agent="location-sim")
    location = geolocator.geocode(address)
    if not location:
        raise ValueError(f"Could not geocode address: {address}")
    return location.latitude, location.longitude

# Generate path points (straight line)
def generate_path(start_lat, start_lng, end_lat, end_lng, steps=50):
    lat_step = (end_lat - start_lat) / steps
    lng_step = (end_lng - start_lng) / steps
    for i in range(steps + 1):
        yield round(start_lat + i * lat_step, 6), round(start_lng + i * lng_step, 6)

# Kafka producer that streams along a path
async def send_location_updates(driver_id, start_address, end_address):
    # Get coordinates
    start_lat, start_lng = await asyncio.to_thread(get_coordinates, start_address)
    end_lat, end_lng = await asyncio.to_thread(get_coordinates, end_address)

    path_points = list(generate_path(start_lat, start_lng, end_lat, end_lng, steps=50))

    producer = AIOKafkaProducer(bootstrap_servers="172.16.1.157:29092")
    await producer.start()
    try:
        for lat, lng in path_points:
            location = {
                "driver_id": driver_id,
                "order_id": "222",
                "tracking_id": "ORD-NBZKJR",
                "latitude": lat,
                "longitude": lng,
                "timestamp": time.time()
            }
            await producer.send("driver-location", json.dumps(location).encode("utf-8"))
            print(f"✅ Sent: {location}")
            await asyncio.sleep(5)  # simulate moving every 5s
    finally:
        await producer.stop()

if __name__ == "__main__":
    asyncio.run(send_location_updates(driver_id=101,start_address="Jomo Kenyatta International Airport, Nairobi, Kenya",
    end_address="Westgate Shopping Mall, Mwanzi Road, Westlands, Nairobi, Kenya"))