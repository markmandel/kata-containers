// Copyright (c) 2026 Agones Authors
//
// SPDX-License-Identifier: Apache-2.0
//

//! Experimental live migration for Cloud Hypervisor.
//!
//! Receive: a placeholder sandbox launches CH without booting a guest (start_vm in receive mode
//! keeps the NICs' tap FDs instead of adding them), then receive_migration takes the running VM
//! from the source, re-backing its NICs with this pod's taps (CH >= v55 `external_fds`).
//!
//! Send: send_migration hands the VM to a receiver through a relay socket (CH runs in the pod's
//! netns, whose traffic goes into the VM, so it can't reach the destination itself) and follows
//! CH's event log until the migration finishes or fails.

use std::os::fd::RawFd;
use std::path::Path;
use std::time::Duration;

use anyhow::{anyhow, Context, Result};
use ch_config::ch_api::{
    cloud_hypervisor_vm_info, cloud_hypervisor_vm_receive_migration,
    cloud_hypervisor_vm_send_migration,
};
use ch_config::State;
use tokio::io::AsyncWriteExt;
use tokio::net::{TcpStream, UnixListener};

use super::inner::CloudHypervisorInner;
use crate::ch::utils::get_vsock_path;

/// CH's event log in the VM directory (--event-monitor).
const EVENTS_FILE: &str = "clh-events.json";
/// The relay socket CH sends a migration to.
const SEND_RELAY_SOCKET: &str = "migrate-out.sock";
/// How long a placeholder waits for the source to send: the wait blocks the container create
/// that triggered it. The sender is expected to start soon after the placeholder is waiting.
const RECEIVE_TIMEOUT: Duration = Duration::from_secs(90);

/// The ID CH gives a sandbox's i-th NIC, the same on the source and the destination.
pub(crate) fn migration_net_id(i: usize) -> String {
    format!("katanet{i}")
}

impl CloudHypervisorInner {
    pub(crate) fn events_path(&self) -> String {
        Path::new(&self.vm_path)
            .join(EVENTS_FILE)
            .to_string_lossy()
            .to_string()
    }

    /// Start_vm in receive mode: collect the devices boot_vm would add, keeping the NICs' tap
    /// FDs for receive_migration, and the shared-fs sockets the received config will refer to.
    pub(crate) async fn prepare_receive(&mut self) -> Result<()> {
        let (shared_fs_devices, network_devices, _, _, _) = self.get_shared_devices().await?;
        self.receive_fs_sockets = shared_fs_devices
            .unwrap_or_default()
            .into_iter()
            .map(|fs| fs.socket.to_string_lossy().to_string())
            .collect();
        self.receive_net = network_devices
            .unwrap_or_default()
            .into_iter()
            .enumerate()
            .map(|(i, mut net)| {
                net.id = Some(migration_net_id(i));
                net
            })
            .collect();
        info!(sl!(), "migration receive mode: CH launched without a VM";
            "nics" => self.receive_net.len(), "fs" => self.receive_fs_sockets.len());
        Ok(())
    }

    /// Receives the VM from the source sandbox `source_id` at `url` into this launched CH.
    pub(crate) async fn receive_migration(&mut self, url: &str, source_id: &str) -> Result<()> {
        // The received config names the source sandbox's socket paths. Point its virtiofsd
        // sockets at ours before receiving; CH creates the vsock socket, linked to afterwards.
        for own in &self.receive_fs_sockets {
            let src = own.replace(&self.id, source_id);
            if src != *own {
                link_path(own, &src).context("link the source's virtiofsd socket")?;
            }
        }

        if let Some(dir) = url.strip_prefix("unix:").and_then(|p| Path::new(p).parent()) {
            std::fs::create_dir_all(dir).context("create the receive socket's directory")?;
        }

        let mut external_fds = vec![];
        let mut fds: Vec<RawFd> = vec![];
        for net in &self.receive_net {
            let net_fds = net.fds.clone().unwrap_or_default();
            external_fds.push(serde_json::json!({
                "target": { "Net": { "id": net.id.clone().unwrap_or_default() } },
                "expected_fds": net_fds.len(),
            }));
            fds.extend(net_fds);
        }
        let body = serde_json::json!({ "receiver_url": url, "external_fds": external_fds });

        info!(sl!(), "waiting to receive migration"; "url" => url, "source" => source_id);
        let received = tokio::time::timeout(
            RECEIVE_TIMEOUT,
            cloud_hypervisor_vm_receive_migration(&self.api_socket, body.to_string(), fds.clone()),
        )
        .await
        .map_err(|_| anyhow!("no migration received within {RECEIVE_TIMEOUT:?}"))
        .and_then(|r| r.context("vm.receive-migration"));
        // CH has its own copies of the taps now (or the receive failed).
        for fd in fds {
            let _ = nix::unistd::close(fd);
        }
        self.receive_net.clear();
        received?;

        let info = cloud_hypervisor_vm_info(&self.api_socket).await?;
        if !matches!(info.state, State::Running) {
            return Err(anyhow!(
                "VM state is {:?} after receiving the migration",
                info.state
            ));
        }

        let own_vsock = get_vsock_path(&self.id)?;
        let src_vsock = own_vsock.replace(&self.id, source_id);
        if src_vsock != own_vsock {
            link_path(&src_vsock, &own_vsock).context("link the received vsock socket")?;
        }
        info!(sl!(), "migration received, VM running");
        Ok(())
    }

    /// Sends the VM to `dest` (host:port of the receiver) and waits for CH to report the outcome.
    /// On failure CH resumes the VM here.
    pub(crate) async fn send_migration(&self, dest: &str, timeout: Duration) -> Result<()> {
        let relay = Path::new(&self.vm_path).join(SEND_RELAY_SOCKET);
        let _ = std::fs::remove_file(&relay);
        let listener = UnixListener::bind(&relay).context("bind the migration relay")?;
        let dest_addr = dest.to_string();
        let relay_task = tokio::spawn(async move {
            while let Ok((mut inbound, _)) = listener.accept().await {
                let dest_addr = dest_addr.clone();
                tokio::spawn(async move {
                    match TcpStream::connect(&dest_addr).await {
                        Ok(mut outbound) => {
                            let _ = tokio::io::copy_bidirectional(&mut inbound, &mut outbound).await;
                            let _ = outbound.shutdown().await;
                        }
                        Err(e) => {
                            error!(sl!(), "migration relay: connect {}: {:?}", dest_addr, e)
                        }
                    }
                });
            }
        });

        let events = self.events_path();
        let offset = std::fs::metadata(&events).map(|m| m.len()).unwrap_or(0);
        let result = async {
            cloud_hypervisor_vm_send_migration(
                &self.api_socket,
                &format!("unix:{}", relay.display()),
            )
            .await
            .context("vm.send-migration")?;
            tokio::time::timeout(timeout, async {
                loop {
                    match migration_outcome(&events, offset) {
                        Some("migration-finished") => return Ok(()),
                        Some(outcome) => return Err(anyhow!("cloud-hypervisor reported {outcome}")),
                        None => tokio::time::sleep(Duration::from_millis(100)).await,
                    }
                }
            })
            .await
            .map_err(|_| anyhow!("timed out waiting for the migration to finish"))?
        }
        .await;
        relay_task.abort();
        let _ = std::fs::remove_file(&relay);
        result
    }
}

/// Replaces `link` with a symlink to `target`, creating its directory.
fn link_path(target: &str, link: &str) -> Result<()> {
    if let Some(dir) = Path::new(link).parent() {
        std::fs::create_dir_all(dir)?;
    }
    let _ = std::fs::remove_file(link);
    std::os::unix::fs::symlink(target, link)?;
    Ok(())
}

/// The first migration-finished/-failed/-cancelled event logged after `offset`.
fn migration_outcome(events: &str, offset: u64) -> Option<&'static str> {
    let data = std::fs::read(events).ok()?;
    let data = String::from_utf8_lossy(data.get(offset as usize..)?);
    let mut first: Option<(usize, &'static str)> = None;
    for ev in ["migration-finished", "migration-failed", "migration-cancelled"] {
        for needle in [format!("\"event\": \"{ev}\""), format!("\"event\":\"{ev}\"")] {
            if let Some(at) = data.find(needle.as_str()) {
                if first.map_or(true, |(f, _)| at < f) {
                    first = Some((at, ev));
                }
            }
        }
    }
    first.map(|(_, ev)| ev)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn outcome_is_the_first_event_after_the_offset() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("events");
        let old = "{\"event\": \"migration-failed\"}\n";
        std::fs::write(
            &path,
            format!("{old}{{\"event\": \"migration-started\"}}\n{{\"event\":\"migration-finished\"}}\n"),
        )
        .unwrap();
        let p = path.to_str().unwrap();
        assert_eq!(migration_outcome(p, 0), Some("migration-failed"));
        assert_eq!(migration_outcome(p, old.len() as u64), Some("migration-finished"));
        assert_eq!(migration_outcome("/nonexistent", 0), None);
    }
}
