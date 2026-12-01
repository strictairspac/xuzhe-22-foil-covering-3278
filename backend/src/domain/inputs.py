from typing import Annotated

from pydantic import BaseModel, ConfigDict, Field, model_validator


Code = Annotated[str, Field(pattern=r"^[A-Z][A-Z0-9-]{0,15}$")]


class Contract(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)

    code: Code
    machine: int = Field(ge=1, le=8)
    grade: int = Field(ge=1, le=5)
    tick_from: int = Field(ge=0, le=5000)
    tick_through: int = Field(ge=0, le=5000)
    take: int = Field(ge=1, le=80)

    @model_validator(mode="after")
    def chronological(self):
        if self.tick_from > self.tick_through:
            raise ValueError("起始分切序位不能晚于结束序位")
        return self


class Payload(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)

    roll_count: int = Field(ge=200, le=5000)
    lookups: list[Contract] = Field(min_length=1, max_length=8)

    @model_validator(mode="after")
    def distinct_contracts(self):
        if len({row.code for row in self.lookups}) != len(self.lookups):
            raise ValueError("查询合同编号必须唯一")
        return self
