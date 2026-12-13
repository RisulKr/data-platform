
from pydantic import BaseModel, Field


class SQLGenerationRequest(BaseModel):
    question: str = Field(
        min_length=5,
        max_length=2000,
        description="Natural-language analytical question",
    )


class SQLGenerationResponse(BaseModel):
    sql: str
    explanation: str
    assumptions: list[str] = []
