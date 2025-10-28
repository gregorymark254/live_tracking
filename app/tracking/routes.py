import time
from uuid import uuid4

from fastapi import Depends, HTTPException
from ..utils.kafka_client import get_kafka_producer


from . import router, schemas


@router.post("/location/update")
async def update_driver_location(
    request: schemas.LiveTracking,
    producer = Depends(get_kafka_producer),
):
    """Receive GPS coordinates from driver app and push to Kafka"""
    try:
        location_event = {
            "event_id": str(uuid4()),
            "driver_id": request.driver_id,
            "order_id": request.order_id,
            "tracking_id": request.tracking_id,
            "latitude": request.latitude,
            "longitude": request.longitude,
            "timestamp": time.time(),
        }

        await producer.send_and_wait("driver-location", location_event)
        return {"status": "success", "message": "Location update published"}
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Failed to publish location: {e}")

