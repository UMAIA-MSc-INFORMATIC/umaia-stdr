"""Versioned MQTT contracts shared by every component."""
from __future__ import annotations
from datetime import datetime, timezone
from enum import Enum
from typing import Any, Literal
from pydantic import BaseModel, Field, ConfigDict, field_validator, model_validator

SCHEMA_VERSION="1.0"
def utc_now(): return datetime.now(timezone.utc)
class QoS(int, Enum): QOS_0=0; QOS_1=1; QOS_2=2
class DegradationProfile(str, Enum): BYPASS="ByPass"; MEDIUM="Medium_Signal"; POOR="Poor_Signal"
class SensorType(str, Enum): LUMINOSITY="luminosity"; HUMIDITY="humidity"; TEMPERATURE="temperature"; DOOR="door"; PRESENCE="presence"
class TemporalClass(str, Enum): SOFT="SOFT"; FIRM="FIRM"
class NodeState(str, Enum): CONNECTED="CONNECTED"; CONFIGURED="CONFIGURED"; READY="READY"; RUNNING="RUNNING"; DRAINING="DRAINING"; COMPLETED="COMPLETED"; ERROR="ERROR"
class StrictModel(BaseModel): model_config=ConfigDict(extra="forbid", use_enum_values=True)
class DegradationSpec(StrictModel):
    base_delay_ms:int=Field(ge=0, le=60000); jitter_ms:int=Field(ge=0, le=60000); loss_probability:float=Field(ge=0, le=1)
class ExperimentConfig(StrictModel):
    schema_version:Literal["1.0"]="1.0"; experiment_id:str=Field(min_length=3,max_length=100); scenario_id:str="CUSTOM"
    repetition:int=Field(ge=1); mode:Literal["CORE","COMPLEMENTARY"]="CORE"; qos:QoS; room_count:int=Field(ge=1,le=500)
    duration_seconds:int=Field(ge=1,le=86400); drain_seconds:int=Field(ge=0,le=300); start_delay_seconds:int=Field(ge=1,le=300)
    random_seed:int; default_degradation:DegradationProfile=DegradationProfile.BYPASS; sensor_overrides:dict[str,DegradationProfile]=Field(default_factory=dict)
    required_nodes:list[str]=Field(default_factory=lambda:["windows-rooms"])
    @model_validator(mode="after")
    def core_rules(self):
        if self.mode=="CORE" and (self.qos not in (0,1) or self.default_degradation!="ByPass" or self.sensor_overrides):
            raise ValueError("CORE permits only QoS 0/1 and ByPass without sensor overrides")
        return self
class StartCommand(StrictModel):
    schema_version:Literal["1.0"]="1.0"; experiment_id:str; start_at_utc:datetime; stop_at_utc:datetime
    @model_validator(mode="after")
    def chronological(self):
        if self.stop_at_utc<=self.start_at_utc: raise ValueError("stop_at_utc must be after start_at_utc")
        return self
class SensorMessage(StrictModel):
    schema_version:Literal["1.0"]="1.0"; experiment_id:str; message_id:str; sequence_number:int=Field(ge=1)
    node_id:str; room_id:str; sensor_id:str; sensor_type:SensorType; trigger_type:Literal["PERIODIC","EVENT"]
    value:Any; unit:str; temporal_class:TemporalClass; deadline_ms:int=Field(gt=0); configured_qos:QoS
    degradation_profile:DegradationProfile; generated_at_utc:datetime; publish_requested_at_utc:datetime
    simulated_delay_ms:int=Field(ge=0); simulated_drop:bool=False
    @model_validator(mode="after")
    def semantics(self):
        periodic={"luminosity","humidity","temperature"}; firm={"door","presence"}
        if self.sensor_type in periodic and (self.trigger_type!="PERIODIC" or self.temporal_class!="SOFT"): raise ValueError("periodic sensors must be PERIODIC/SOFT")
        if self.sensor_type in firm and (self.trigger_type!="EVENT" or self.temporal_class!="FIRM"): raise ValueError("event sensors must be EVENT/FIRM")
        return self
class NodeStatus(StrictModel):
    schema_version:Literal["1.0"]="1.0"; experiment_id:str|None=None; node_id:str; state:NodeState; timestamp_utc:datetime=Field(default_factory=utc_now); detail:dict[str,Any]=Field(default_factory=dict)
class ProducerSummary(StrictModel):
    schema_version:Literal["1.0"]="1.0"; experiment_id:str; sensor_id:str; generated_count:int=Field(ge=0); publish_attempt_count:int=Field(ge=0); published_count:int=Field(ge=0); simulated_drop_count:int=Field(ge=0); publish_error_count:int=Field(ge=0); first_sequence_number:int|None=None; last_sequence_number:int|None=None
class ProcessedMetric(StrictModel):
    experiment_id:str; message_id:str; sensor_id:str; sensor_type:SensorType; sequence_number:int; received_at_utc:datetime; processed_at_utc:datetime; latency_ms:float; deadline_ms:int; deadline_met:bool; duplicate:bool; operationally_accepted:bool
