from pydantic import BaseModel


class LiveTracking(BaseModel):
    driver_id: int
    order_id: int
    tracking_id: str
    latitude: float
    longitude: float
