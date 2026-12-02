"""Producer summary contract for persistence."""
from pydantic import BaseModel,Field,ConfigDict,model_validator
from typing import Literal
class ProducerSummary(BaseModel):
    model_config=ConfigDict(extra='forbid')
    schema_version:Literal['1.0']='1.0';experiment_id:str;sensor_id:str
    generated_count:int=Field(ge=0);publish_attempt_count:int=Field(ge=0);published_count:int=Field(ge=0);simulated_drop_count:int=Field(ge=0);publish_error_count:int=Field(ge=0)
    first_sequence_number:int|None=None;last_sequence_number:int|None=None
    @model_validator(mode='after')
    def counts(self):
        if self.published_count>self.publish_attempt_count or self.simulated_drop_count+self.publish_attempt_count>self.generated_count:raise ValueError('Inconsistent counters')
        return self
