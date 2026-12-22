from pydantic import BaseModel, ConfigDict, Field


class SupportQuestion(BaseModel):
    model_config = ConfigDict(extra="forbid")

    question: str = Field(min_length=1, max_length=1000)
    order_id: str | None = None


class SupportAnswer(BaseModel):
    answer: str
    tools_used: list[str]
    delay_reason: str | None = None
