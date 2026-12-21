from typing import Literal

from pydantic import BaseModel, ConfigDict, EmailStr, Field, model_validator


class RegisterRequest(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)

    email: EmailStr
    password: str = Field(min_length=8)
    name: str = Field(min_length=1, max_length=200)
    role: Literal["customer", "restaurant", "rider"]
    capacity: int | None = None
    lat: float | None = None
    lng: float | None = None

    @model_validator(mode="after")
    def validate_role_fields(self):
        if self.role == "rider" and (self.capacity is None or self.capacity < 1):
            raise ValueError("capacity must be at least 1 for rider")
        if self.role == "restaurant" and (self.lat is None or self.lng is None):
            raise ValueError("lat and lng are required for restaurant")
        if self.lat is not None and not -90 <= self.lat <= 90:
            raise ValueError("lat must be between -90 and 90")
        if self.lng is not None and not -180 <= self.lng <= 180:
            raise ValueError("lng must be between -180 and 180")
        return self


class LoginRequest(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)

    email: EmailStr
    password: str = Field(min_length=8)


class AuthResponse(BaseModel):
    access_token: str
    token_type: Literal["bearer"] = "bearer"
    role: str
    id: str
