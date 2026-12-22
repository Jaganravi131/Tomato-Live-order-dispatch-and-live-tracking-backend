from datetime import datetime

from pydantic import BaseModel, ConfigDict, Field


class CreateOrderRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    restaurant_id: str
    delivery_lat: float = Field(ge=-90, le=90)
    delivery_lng: float = Field(ge=-180, le=180)
    total: int = Field(gt=0)


class StatusRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    status: str
    reason: str | None = None


class RiderSummary(BaseModel):
    id: str
    name: str | None = None


class OrderResponse(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: str
    status: str
    total: int
    restaurant_id: str
    payment_status: str
    created_at: datetime
    assigned_rider_id: str | None = None
    rider: RiderSummary | None = None
    eta_seconds: int | None = None
    delay_reason: str | None = None
