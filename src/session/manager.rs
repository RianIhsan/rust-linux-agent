use std::sync::Arc;

use chrono::{DateTime, Utc};
use tokio::sync::RwLock;

use crate::{
    error::AgentError,
    models::remote_desktop::{RemoteSessionStartPayload, RemoteSessionTerminatePayload},
};

#[derive(Debug, Clone)]
pub struct ActiveSession {
    pub session_id: String,
    #[allow(dead_code)]
    pub device_id: String,
    #[allow(dead_code)]
    pub operator_id: String,
}

#[derive(Debug)]
pub struct SessionManager {
    device_id: String,
    active: Arc<RwLock<Option<ActiveSession>>>,
}

impl SessionManager {
    pub fn new(device_id: String) -> Self {
        Self {
            device_id,
            active: Arc::new(RwLock::new(None)),
        }
    }

    pub async fn start_session(&self, payload: &RemoteSessionStartPayload) -> Result<(), AgentError> {
        self.validate_start_payload(payload)?;

        let mut guard = self.active.write().await;

        if let Some(existing) = guard.as_ref() {
            return Err(AgentError::SessionAlreadyActive(existing.session_id.clone()));
        }

        *guard = Some(ActiveSession {
            session_id: payload.session_id.clone(),
            device_id: payload.device_id.clone(),
            operator_id: payload.operator_id.clone(),
        });

        Ok(())
    }

    pub async fn terminate_session(
        &self,
        payload: &RemoteSessionTerminatePayload,
    ) -> Result<(), AgentError> {
        self.validate_device_id(&payload.device_id)?;

        let mut guard = self.active.write().await;

        match guard.as_ref() {
            Some(active) if active.session_id == payload.session_id => {
                *guard = None;
                Ok(())
            }
            _ => Err(AgentError::SessionNotFound(payload.session_id.clone())),
        }
    }

    pub async fn active_session(&self) -> Option<ActiveSession> {
        self.active.read().await.clone()
    }

    pub async fn clear_active_session(
        &self,
        session_id: &str,
        device_id: &str,
    ) -> Result<(), AgentError> {
        self.validate_device_id(device_id)?;

        let mut guard = self.active.write().await;

        match guard.as_ref() {
            Some(active) if active.session_id == session_id => {
                *guard = None;
                Ok(())
            }
            _ => Err(AgentError::SessionNotFound(session_id.to_string())),
        }
    }

    fn validate_start_payload(&self, payload: &RemoteSessionStartPayload) -> Result<(), AgentError> {
        if payload.session_id.trim().is_empty() {
            return Err(AgentError::InvalidPayload("session_id is empty".to_string()));
        }

        self.validate_device_id(&payload.device_id)?;

        if payload.action != "start" {
            return Err(AgentError::InvalidPayload(format!(
                "expected action=start, got={}",
                payload.action
            )));
        }

        if payload.session_type != "remote_desktop" {
            return Err(AgentError::InvalidPayload(format!(
                "expected type=remote_desktop, got={}",
                payload.session_type
            )));
        }

        if payload.status != "requested" {
            return Err(AgentError::InvalidPayload(format!(
                "expected status=requested, got={}",
                payload.status
            )));
        }

        if let Some(expires_at) = payload.expires_at.as_deref() {
            let parsed = DateTime::parse_from_rfc3339(expires_at).map_err(|err| {
                AgentError::InvalidPayload(format!("invalid expires_at format: {err}"))
            })?;

            if parsed.with_timezone(&Utc) <= Utc::now() {
                return Err(AgentError::InvalidPayload(
                    "session start payload already expired".to_string(),
                ));
            }
        }

        Ok(())
    }

    fn validate_device_id(&self, actual: &str) -> Result<(), AgentError> {
        if self.device_id != actual {
            return Err(AgentError::DeviceIdMismatch {
                expected: self.device_id.clone(),
                actual: actual.to_string(),
            });
        }
        Ok(())
    }
}
