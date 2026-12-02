"""Strict, versioned contracts shared by all nodes."""
from __future__ import annotations
from datetime import datetime, timezone
from enum import Enum
from typing import Any, Literal
from pydantic import BaseModel, ConfigDict, Field, model_validator

def utc_now(): return datetime.now(timezone.utc)
class Strict(BaseModel): model_config=ConfigDict(extra="forbid",use_enum_values=True)
class QoS(int,Enum): Q0=0; Q1=1; Q2=2
class Profile(str,Enum): BYPASS="ByPass"; MEDIUM="Medium_Signal"; POOR="Poor_Signal"
class SensorType(str,Enum): LUMINOSITY="luminosity"; TEMPERATURE="temperature"; HUMIDITY="humidity"; DOOR="door"; PRESENCE="presence"
class NodeState(str,Enum): CONNECTED="CONNECTED"; CONFIGURED="CONFIGURED"; READY="READY"; RUNNING="RUNNING"; DRAINING="DRAINING"; COMPLETED="COMPLETED"; ERROR="ERROR"
class ExperimentConfig(Strict):
    schema_version:Literal["1.0"]="1.0"; experiment_id:str=Field(min_length=3,max_length=100); scenario_id:str; repetition:int=Field(ge=1)
    mode:Literal["CORE","COMPLEMENTARY"]="CORE"; qos:QoS; room_count:int=Field(ge=1,le=500); duration_seconds:int=Field(ge=1,le=86400)
    start_delay_seconds:int=Field(ge=1,le=300); drain_seconds:int=Field(ge=0,le=300); random_seed:int; degradation_profile:Profile; required_nodes:list[str]
    @model_validator(mode="after")
    def core_guard(self):
        if self.mode=="CORE" and (self.qos not in (0,1) or self.degradation_profile!="ByPass"):
            raise ValueError("CORE permits QoS 0/1 and ByPass only")
        return self
class ControlConfig(Strict): schema_version:Literal["1.0"]="1.0"; config:ExperimentConfig; issued_at_utc:datetime=Field(default_factory=utc_now)
class StartCommand(Strict):
    schema_version:Literal["1.0"]="1.0"; experiment_id:str; start_at_utc:datetime; stop_at_utc:datetime
    @model_validator(mode="after")
    def order(self):
        if self.stop_at_utc<=self.start_at_utc: raise ValueError("stop must follow start")
        return self
class NodeStatus(Strict): schema_version:Literal["1.0"]="1.0"; experiment_id:str|None=None; node_id:str; state:NodeState; timestamp_utc:datetime=Field(default_factory=utc_now); detail:dict[str,Any]=Field(default_factory=dict)
class SensorMessage(Strict):
    schema_version:Literal["1.0"]="1.0"; experiment_id:str; message_id:str; sequence_number:int=Field(ge=1); node_id:str; room_id:str; sensor_id:str
    sensor_type:SensorType; trigger_type:Literal["PERIODIC","EVENT"]; value:Any; unit:str; temporal_class:Literal["SOFT","FIRM"]; deadline_ms:int=Field(gt=0)
    configured_qos:QoS; degradation_profile:Profile; generated_at_utc:datetime; publish_requested_at_utc:datetime; simulated_delay_ms:int=Field(ge=0); simulated_drop:bool=False
    @model_validator(mode="after")
    def semantics(self):
        periodic={"luminosity","temperature","humidity"}; events={"door","presence"}
        if self.sensor_type in periodic and (self.trigger_type!="PERIODIC" or self.temporal_class!="SOFT"): raise ValueError("periodic must be PERIODIC/SOFT")
        if self.sensor_type in events and (self.trigger_type!="EVENT" or self.temporal_class!="FIRM"): raise ValueError("events must be EVENT/FIRM")
        return self
class ProducerSummary(Strict): schema_version:Literal["1.0"]="1.0"; experiment_id:str; sensor_id:str; generated_count:int; publish_attempt_count:int; published_count:int; simulated_drop_count:int; publish_error_count:int; first_sequence_number:int|None; last_sequence_number:int|None
class ProcessedMetric(Strict):
    experiment_id:str; message_id:str; node_id:str; room_id:str; sensor_id:str; sensor_type:SensorType; sequence_number:int; generated_at_utc:datetime; received_at_utc:datetime; processed_at_utc:datetime
    latency_ms:float; deadline_ms:int; deadline_met:bool; duplicate:bool; operationally_accepted:bool; configured_qos:QoS; degradation_profile:Profile; clock_anomaly:bool
