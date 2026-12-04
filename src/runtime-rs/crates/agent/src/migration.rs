// Copyright (c) 2026 Agones Authors
//
// SPDX-License-Identifier: Apache-2.0
//

//! Experimental live migration (Cloud Hypervisor): the agent-side state shared by the sandbox,
//! its containers and the agent client.
//!
//! Receive (a placeholder pod): the VM, and with it the agent and its running containers, arrives
//! from the source pod once every container has been created here. Until then agent requests are
//! held (health checks pass, stats fail fast), and afterwards they address containers by the
//! source's IDs, which the migrated agent knows.
//!
//! Send (the source pod): once the VM has left, nothing answers agent requests here. Health checks
//! pass, container waits stay blocked until the pod is torn down (so kubelet keeps seeing the
//! containers running and doesn't restart them), teardown requests succeed and everything else
//! fails.
//!
//! Driven by pod annotations (passed through by containerd's pod_annotations):
//!   migrate.agones.dev/receive         receiver URL, e.g. unix:/run/vc/migrate-in.sock
//!   migrate.agones.dev/source-sandbox  the source pod's sandbox ID
//!   migrate.agones.dev/containers      name=sourceContainerID,... for every app container

use std::collections::HashMap;
use std::sync::atomic::{AtomicU8, Ordering};
use std::sync::Mutex;

use anyhow::{anyhow, Result};
use protobuf::reflect::ReflectValueBox;
use protobuf::MessageFull;
use tokio::sync::watch;

pub const ANN_MIGRATE_RECEIVE: &str = "migrate.agones.dev/receive";
pub const ANN_MIGRATE_SOURCE_SANDBOX: &str = "migrate.agones.dev/source-sandbox";
pub const ANN_MIGRATE_CONTAINERS: &str = "migrate.agones.dev/containers";
const ANN_CRI_CONTAINER_NAME: &str = "io.kubernetes.cri.container-name";

pub const ERR_NOT_RECEIVED: &str = "the sandbox VM has not been received yet";
pub const ERR_MIGRATED_OUT: &str = "the sandbox VM has been live-migrated away";

/// The receive side: a placeholder sandbox waiting for its VM.
#[derive(Debug)]
pub struct MigrationReceive {
    pub url: String,
    pub source_sandbox: String,
    by_name: HashMap<String, String>,
    // destination container ID -> source container ID (the sandbox's own ID included)
    id_map: Mutex<HashMap<String, String>>,
    // None until the receive finishes; then its outcome.
    done: watch::Sender<Option<std::result::Result<(), String>>>,
}

impl MigrationReceive {
    /// Returns None unless the pod annotations ask for receive mode.
    pub fn from_annotations(
        annotations: &HashMap<String, String>,
        sandbox_id: &str,
    ) -> Result<Option<Self>> {
        let Some(url) = annotations.get(ANN_MIGRATE_RECEIVE).filter(|u| !u.is_empty()) else {
            return Ok(None);
        };
        let source_sandbox = annotations
            .get(ANN_MIGRATE_SOURCE_SANDBOX)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| anyhow!("{ANN_MIGRATE_RECEIVE} needs {ANN_MIGRATE_SOURCE_SANDBOX}"))?;
        let by_name: HashMap<String, String> = annotations
            .get(ANN_MIGRATE_CONTAINERS)
            .map(|v| {
                v.split(',')
                    .filter_map(|pair| {
                        let (name, id) = pair.trim().split_once('=')?;
                        (!name.is_empty() && !id.is_empty())
                            .then(|| (name.to_string(), id.to_string()))
                    })
                    .collect()
            })
            .unwrap_or_default();
        if by_name.is_empty() {
            return Err(anyhow!("{ANN_MIGRATE_RECEIVE} needs {ANN_MIGRATE_CONTAINERS}"));
        }
        let id_map = HashMap::from([(sandbox_id.to_string(), source_sandbox.clone())]);
        Ok(Some(Self {
            url: url.clone(),
            source_sandbox: source_sandbox.clone(),
            by_name,
            id_map: Mutex::new(id_map),
            done: watch::channel(None).0,
        }))
    }

    /// The source container ID for a destination container, recording the mapping. Containers
    /// the source doesn't know (none expected) keep their own ID.
    pub fn source_id(&self, cid: &str, container_annotations: &HashMap<String, String>) -> String {
        let mut id_map = self.id_map.lock().unwrap();
        if let Some(id) = id_map.get(cid) {
            return id.clone();
        }
        match container_annotations
            .get(ANN_CRI_CONTAINER_NAME)
            .and_then(|name| self.by_name.get(name))
        {
            Some(id) => {
                id_map.insert(cid.to_string(), id.clone());
                id.clone()
            }
            None => cid.to_string(),
        }
    }

    /// Whether every expected app container has been mapped (so its files are shared).
    pub fn all_created(&self) -> bool {
        self.id_map.lock().unwrap().len() == self.by_name.len() + 1 // +1: the sandbox
    }

    pub fn received(&self) -> bool {
        self.done.borrow().is_some()
    }

    /// Records the outcome of the receive and releases held requests. Only the first call counts.
    pub fn finish(&self, result: std::result::Result<(), String>) {
        self.done.send_if_modified(|done| {
            if done.is_some() {
                return false;
            }
            *done = Some(result);
            true
        });
    }

    /// Ends a receive that hasn't happened (the placeholder is being torn down).
    pub fn abandon(&self) {
        self.finish(Err("sandbox stopped before the migration was received".to_string()));
    }

    pub async fn wait_received(&self) -> Result<()> {
        let mut rx = self.done.subscribe();
        let done = rx
            .wait_for(|d| d.is_some())
            .await
            .map_err(|_| anyhow!("migration receive dropped"))?;
        match done.as_ref() {
            Some(Err(e)) => Err(anyhow!("{e}")),
            _ => Ok(()),
        }
    }

    /// Rewrites a request's container_id/exec_id to the source IDs.
    fn translate<M: MessageFull>(&self, request: &mut M) {
        let id_map = self.id_map.lock().unwrap();
        let descriptor = M::descriptor();
        for name in ["container_id", "exec_id"] {
            let Some(field) = descriptor.field_by_name(name) else {
                continue;
            };
            let current = field
                .get_singular(request)
                .and_then(|v| v.to_str().map(str::to_string));
            if let Some(src) = current.and_then(|id| id_map.get(&id).cloned()) {
                field.set_singular_field(request, ReflectValueBox::String(src));
            }
        }
    }
}

const SEND_IDLE: u8 = 0;
const SEND_SENDING: u8 = 1;
const SEND_MIGRATED: u8 = 2;

/// The send side: always present, idle unless this sandbox's VM is leaving or has left.
#[derive(Debug)]
pub struct MigrationSend {
    state: AtomicU8,
    teardown: watch::Sender<bool>,
}

impl Default for MigrationSend {
    fn default() -> Self {
        Self {
            state: AtomicU8::new(SEND_IDLE),
            teardown: watch::channel(false).0,
        }
    }
}

impl MigrationSend {
    /// Marks a send as started; fails if one is running or done.
    pub fn begin(&self) -> Result<()> {
        self.state
            .compare_exchange(SEND_IDLE, SEND_SENDING, Ordering::AcqRel, Ordering::Acquire)
            .map(|_| ())
            .map_err(|_| anyhow!("a migration is already in progress or done"))
    }

    pub fn failed(&self) {
        self.state.store(SEND_IDLE, Ordering::Release);
    }

    pub fn succeeded(&self) {
        self.state.store(SEND_MIGRATED, Ordering::Release);
    }

    /// Whether the VM is leaving or has left.
    pub fn active(&self) -> bool {
        self.state.load(Ordering::Acquire) != SEND_IDLE
    }

    pub fn migrated(&self) -> bool {
        self.state.load(Ordering::Acquire) == SEND_MIGRATED
    }

    pub fn begin_teardown(&self) {
        self.teardown.send_replace(true);
    }

    pub async fn wait_teardown(&self) {
        let mut rx = self.teardown.subscribe();
        let _ = rx.wait_for(|t| *t).await;
    }
}

/// Migration state for one sandbox, shared by the sandbox, its containers and the agent client.
#[derive(Debug, Default)]
pub struct Migration {
    pub receive: Option<MigrationReceive>,
    pub send: MigrationSend,
}

/// What the gate decided for a request.
pub(crate) enum Gate {
    /// Send it to the agent.
    Forward,
    /// Answer it here with an empty (default) response.
    Answer,
    /// Fail it here.
    Fail(anyhow::Error),
}

/// Agent requests that only clean up guest state.
fn is_teardown(name: &str) -> bool {
    matches!(
        name,
        "signal_process" | "remove_container" | "destroy_sandbox"
    )
}

/// Agent requests that block until something happens in the guest.
fn is_long_poll(name: &str) -> bool {
    matches!(name, "wait_process" | "get_oom_event")
}

impl Migration {
    /// Decides an agent request by its method name, translating container IDs on the receive side.
    pub(crate) async fn gate<M: MessageFull>(&self, name: &str, request: &mut M) -> Gate {
        if let Some(recv) = &self.receive {
            // The migrated containers already exist and run in the incoming VM; their files are
            // shared by the container manager, so creating and starting them is a no-op.
            if matches!(name, "create_container" | "start_container") {
                return Gate::Answer;
            }
            if !recv.received() {
                if name == "check" {
                    return Gate::Answer;
                }
                // Stats come in while kubelet creates containers, and the receive waits for the
                // last container: don't hold them.
                if name == "stats_container" {
                    return Gate::Fail(anyhow!(ERR_NOT_RECEIVED));
                }
                // A kill/remove before the VM arrived means the placeholder is being torn down.
                if is_teardown(name) {
                    recv.abandon();
                }
            }
            if let Err(e) = recv.wait_received().await {
                return if is_teardown(name) {
                    Gate::Answer
                } else {
                    Gate::Fail(e)
                };
            }
            recv.translate(request);
        }

        let send = &self.send;
        if !send.active() {
            return Gate::Forward;
        }
        if name == "check" {
            return Gate::Answer;
        }
        if !send.migrated() {
            return Gate::Forward; // still sending: the agent is still here
        }
        if is_teardown(name) {
            // kubelet signals containers first when deleting the pod, then waits for them to
            // exit. Their waits are held until teardown, so a signal is what starts it.
            if name == "signal_process" {
                send.begin_teardown();
            }
            return Gate::Answer;
        }
        if is_long_poll(name) {
            send.wait_teardown().await;
        }
        Gate::Fail(anyhow!(ERR_MIGRATED_OUT))
    }

    /// Long polls that broke because the VM left stay blocked, as if the process were still
    /// running, until the pod is torn down.
    pub(crate) async fn after_failure(&self, name: &str) {
        if self.send.active() && is_long_poll(name) {
            self.send.wait_teardown().await;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use protocols::agent::{StatsContainerRequest, WaitProcessRequest};

    fn receive() -> Migration {
        let ann = HashMap::from([
            (ANN_MIGRATE_RECEIVE.to_string(), "unix:/tmp/x.sock".to_string()),
            (ANN_MIGRATE_SOURCE_SANDBOX.to_string(), "src-sb".to_string()),
            (ANN_MIGRATE_CONTAINERS.to_string(), "game=src-game".to_string()),
        ]);
        Migration {
            receive: MigrationReceive::from_annotations(&ann, "dst-sb").unwrap(),
            ..Default::default()
        }
    }

    #[test]
    fn no_annotations_no_receive() {
        assert!(MigrationReceive::from_annotations(&HashMap::new(), "sb")
            .unwrap()
            .is_none());
    }

    #[tokio::test]
    async fn receive_maps_translates_and_releases() {
        let m = receive();
        let recv = m.receive.as_ref().unwrap();
        assert!(!recv.all_created());
        let ann = HashMap::from([(ANN_CRI_CONTAINER_NAME.to_string(), "game".to_string())]);
        assert_eq!(recv.source_id("dst-game", &ann), "src-game");
        assert!(recv.all_created());

        // Stats fail fast before the VM arrives.
        let mut stats = StatsContainerRequest::new();
        assert!(matches!(
            m.gate("stats_container", &mut stats).await,
            Gate::Fail(_)
        ));

        recv.finish(Ok(()));
        let mut wait = WaitProcessRequest::new();
        wait.container_id = "dst-game".to_string();
        wait.exec_id = "dst-game".to_string();
        assert!(matches!(m.gate("wait_process", &mut wait).await, Gate::Forward));
        assert_eq!(wait.container_id, "src-game");
        assert_eq!(wait.exec_id, "src-game");
    }

    #[tokio::test]
    async fn abandoned_receive_lets_teardown_through() {
        let m = receive();
        let mut req = WaitProcessRequest::new();
        assert!(matches!(m.gate("remove_container", &mut req).await, Gate::Answer));
        assert!(matches!(m.gate("wait_process", &mut req).await, Gate::Fail(_)));
    }

    #[tokio::test]
    async fn migrated_out_holds_waits_until_teardown() {
        let m = std::sync::Arc::new(Migration::default());
        m.send.begin().unwrap();
        m.send.succeeded();
        let m2 = m.clone();
        let wait = tokio::spawn(async move {
            let mut req = WaitProcessRequest::new();
            matches!(m2.gate("wait_process", &mut req).await, Gate::Fail(_))
        });
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        assert!(!wait.is_finished());
        let mut req = WaitProcessRequest::new();
        assert!(matches!(m.gate("signal_process", &mut req).await, Gate::Answer));
        assert!(wait.await.unwrap());
    }
}
