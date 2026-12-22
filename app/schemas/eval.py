from pydantic import BaseModel, ConfigDict, Field


class NearPoint(BaseModel):
    model_config = ConfigDict(extra="forbid")

    lat: float = Field(ge=-90, le=90)
    lng: float = Field(ge=-180, le=180)


class EvalActorsRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    riders: int = Field(ge=0, le=500, default=0)
    restaurants: int = Field(ge=0, le=100, default=0)
    customers: int = Field(ge=0, le=500, default=0)
    near: NearPoint
    rider_capacity: int = Field(ge=1, le=10, default=2)


class EvalRider(BaseModel):
    id: str
    token: str
    capacity: int


class EvalRestaurant(BaseModel):
    id: str
    token: str


class EvalCustomer(BaseModel):
    id: str
    token: str


class EvalActorsResponse(BaseModel):
    riders: list[EvalRider]
    restaurants: list[EvalRestaurant]
    customers: list[EvalCustomer]
