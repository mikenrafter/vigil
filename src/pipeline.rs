use std::collections::BTreeMap;
use std::path::PathBuf;

use schemars::JsonSchema;
use serde::Deserialize;
use serde_json::{Value, json};

use crate::{Vigil, VigilError};

#[derive(Debug, Deserialize, JsonSchema)]
pub struct PipelineCreateRequest {
    pub id: String,
    pub feature: String,
    pub slice_log: PathBuf,
    pub roles: BTreeMap<String, PipelineRole>,
    pub ahead_max: Option<u64>,
    pub green_start_s: Option<u64>,
    pub reviewer_lag: Option<u64>,
}

#[derive(Debug, Deserialize, JsonSchema)]
pub struct PipelineRole {
    pub provider: String,
    pub thread: Option<String>,
}

#[derive(Debug, Deserialize, JsonSchema)]
pub struct PipelineRequest {
    pub pipeline: String,
}

#[derive(Debug, Deserialize, JsonSchema)]
pub struct WaitTurnRequest {
    pub pipeline: String,
    pub role: String,
}

#[derive(Debug, Deserialize, JsonSchema)]
pub struct PipelineEventRequest {
    pub pipeline: String,
    pub role: String,
    pub kind: String,
    pub slice: u64,
    pub note: Option<String>,
}

impl Vigil {
    pub fn pipeline_create(&self, _request: PipelineCreateRequest) -> Result<Value, VigilError> {
        Ok(json!({}))
    }

    pub async fn wait_turn(&self, _request: WaitTurnRequest) -> Result<Value, VigilError> {
        Ok(json!({}))
    }

    pub fn pipeline_event(&self, _request: PipelineEventRequest) -> Result<Value, VigilError> {
        Ok(json!({}))
    }

    pub fn pipeline_done(&self, _request: PipelineRequest) -> Result<Value, VigilError> {
        Ok(json!({}))
    }

    pub fn pipeline_status(&self, _request: PipelineRequest) -> Result<Value, VigilError> {
        Ok(json!({"rows": [], "alarms": []}))
    }
}
