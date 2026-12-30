//! Enumerate compatible NIC pairs and collect live inputs for path selection.

use std::collections::HashSet;
use std::net::IpAddr;
use std::sync::atomic::Ordering;

use ruapc_rdma::{Gid, GidType, LinkLayer, Port, ibv_gid};
use ruapc_rdma_policy::{
    Candidate, Path, PathClass, PathPreference, alternate_local_devices,
    assignment::{AdditionPlan, plan_additions},
    choose_hedge, choose_path,
    coverage::eligible_remote_nics,
};

use super::super::rdma_service::RdmaPortInfo;
use super::super::{DeviceSelection, RdmaConnectionConfig, RdmaPeerAdvertisement};
use super::connect::ConnectPlan;
use super::{PeerState, RdmaSocketPool};
use crate::rdma::{RdmaNicInfo, RdmaPathInfo, RdmaSubnetDomains};
use crate::{Error, ErrorKind, Result};

/// Best-effort IP address carried by a GID.
///
/// RoCE v2 GIDs embed the IP address of the associated net device
/// (IPv4-mapped for RoCE v2 over IPv4). IB and RoCE v1 GIDs are link-local
/// EUI-64 values that do not correspond to an IP, so they yield `None`.
pub(super) fn gid_ip(gid: &ibv_gid) -> Option<IpAddr> {
    if gid.is_null() {
        return None;
    }
    let v6 = gid.as_ipv6();
    if v6.is_unicast_link_local() {
        return None;
    }
    Some(v6.to_ipv4_mapped().map_or(IpAddr::V6(v6), IpAddr::V4))
}

fn addresses_share_connectivity_domain(
    local: Option<IpAddr>,
    remote: Option<IpAddr>,
    subnet_domains: &RdmaSubnetDomains,
) -> bool {
    local.zip(remote).is_some_and(|(local, remote)| {
        subnet_domains.domains().iter().any(|domain| {
            domain.iter().any(|subnet| subnet.contains(&local))
                && domain.iter().any(|subnet| subnet.contains(&remote))
        })
    })
}

impl RdmaSocketPool {
    /// Enumerates locally usable NIC pairs with negotiable connection limits.
    ///
    /// Configured subnet domains retain every matching GID pair for later
    /// selection; otherwise each port pair keeps its preferred GID pair.
    /// Link class preference is applied after request constraints and
    /// reachability filters, keeping lower classes available as fallbacks.
    pub(super) fn enumerate_path_candidates(
        &self,
        remote_info: &RdmaPeerAdvertisement,
    ) -> Result<Vec<PathCandidate>> {
        let local_devices = &self.devices;
        if local_devices.is_empty() {
            return Err(Error::new(
                ErrorKind::InvalidArgument,
                "no local RDMA device available".into(),
            ));
        }

        let mut matches = Vec::new();
        let mut remote_ports = 0usize;
        let mut local_usable_ports = 0usize;
        let mut link_layer_matches = 0usize;

        // Remote ports are pre-filtered: peers only advertise usable ports.
        for remote_device in &remote_info.devices {
            let compatible_local_devices: Vec<_> = local_devices
                .iter()
                .enumerate()
                .filter_map(|(index, local_device)| {
                    self.resolve_connection_config(
                        local_device,
                        remote_device.limits,
                        self.config.connection.traffic_class,
                        self.config.connection.service_level,
                    )
                    .inspect_err(|err| {
                        tracing::debug!(
                            local = %local_device.info().name,
                            remote = %remote_device.name,
                            %err,
                            "skipping RDMA NIC pair with incompatible connection limits"
                        );
                    })
                    .ok()
                    .map(|config| (index, local_device, config))
                })
                .collect();
            for remote_port in &remote_device.ports {
                remote_ports += 1;

                for &(local_device_index, local_device, config) in &compatible_local_devices {
                    let local_info = local_device.info();
                    for local_port in &local_info.ports {
                        if !local_port.is_usable() {
                            continue;
                        }
                        local_usable_ports += 1;
                        if local_port.port_attr.link_layer != remote_port.link_layer {
                            continue;
                        }
                        link_layer_matches += 1;

                        let gid_pairs = Self::match_gid_pairs(local_port, remote_port);
                        let pair_limit = if self.config.path.subnets.is_empty() {
                            1
                        } else {
                            gid_pairs.len()
                        };
                        for (local_gid_index, remote_gid_index) in
                            gid_pairs.into_iter().take(pair_limit)
                        {
                            let local_ip = local_port
                                .find_gid(local_gid_index)
                                .and_then(|gid| gid_ip(&gid.gid));
                            let remote_ip = remote_port
                                .gids
                                .iter()
                                .find(|gid| gid.index == remote_gid_index)
                                .and_then(|gid| gid_ip(&gid.gid));
                            let same_connectivity_domain = addresses_share_connectivity_domain(
                                local_ip,
                                remote_ip,
                                &self.config.path.subnets,
                            );
                            let class = match local_port.port_attr.link_layer {
                                LinkLayer::InfiniBand => PathClass::InfiniBand,
                                LinkLayer::Ethernet
                                    if Self::gid_index_is_rocev2(local_port, local_gid_index) =>
                                {
                                    PathClass::RoceV2
                                }
                                LinkLayer::Ethernet => PathClass::RoceOther,
                                LinkLayer::Unspecified => continue,
                            };
                            matches.push(PathCandidate {
                                alternate_devices: Vec::new(),
                                local_device_index,
                                remote: DeviceSelection {
                                    device_name: remote_device.name.clone(),
                                    port_num: remote_port.port_num,
                                    gid_index: remote_gid_index,
                                },
                                config,
                                class,
                                path: RdmaPathInfo {
                                    local: RdmaNicInfo {
                                        device: local_info.name.clone(),
                                        port_num: local_port.port_num,
                                        gid_index: local_gid_index,
                                        ip: local_ip,
                                    },
                                    remote: RdmaNicInfo {
                                        device: remote_device.name.clone(),
                                        port_num: remote_port.port_num,
                                        gid_index: remote_gid_index,
                                        ip: remote_ip,
                                    },
                                    same_connectivity_domain,
                                },
                            });
                        }
                    }
                }
            }
        }

        if matches.is_empty() {
            return Err(Error::new(
                ErrorKind::InvalidArgument,
                format!(
                    "no compatible RDMA device/port/GID pair found: remote_devices={} local_devices={} remote_ports={} local_usable_ports={} link_layer_matches={}",
                    remote_info.devices.len(),
                    local_devices.len(),
                    remote_ports,
                    local_usable_ports,
                    link_layer_matches
                ),
            ));
        }
        Ok(matches)
    }

    pub(super) fn eligible_remote_nics(&self, candidates: &[PathCandidate]) -> Vec<String> {
        eligible_remote_nics(
            candidates.iter().map(PathCandidate::policy_path),
            self.config.path.subnet_policy,
        )
    }

    /// Use the projected session membership, including concurrently assigned
    /// paths. The device counters separately track physically registered QPs.
    fn placement_snapshot<'a>(
        &self,
        peer: &PeerState,
        candidates: &'a [PathCandidate],
        remote_info: &RdmaPeerAdvertisement,
        session_paths: &[RdmaPathInfo],
    ) -> Vec<Candidate<'a>> {
        candidates
            .iter()
            .map(|candidate| {
                let advertised = remote_info
                    .devices
                    .iter()
                    .find(|device| device.name == candidate.path.remote.device)
                    .map_or(0, |device| u64::from(device.active_connections));
                let mut session_local_count = 0;
                let mut session_remote_count = 0;
                for path in session_paths {
                    session_local_count +=
                        usize::from(path.local.device == candidate.path.local.device);
                    session_remote_count +=
                        usize::from(path.remote.device == candidate.path.remote.device);
                }
                Candidate {
                    path: candidate.policy_path(),
                    blacklisted: self.is_blacklisted(peer, candidate),
                    session_local_count,
                    session_remote_count,
                    local_load: self
                        .conn_counts
                        .get(candidate.local_device_index)
                        .map_or(0, |count| count.load(Ordering::Acquire) as u64),
                    remote_load: advertised.saturating_add(session_remote_count as u64),
                }
            })
            .collect()
    }

    /// Plan every free handshake slot from the same membership snapshot.
    /// Active paths and attempts already in flight stay on their assigned NICs.
    pub(super) fn plan_additions(
        &self,
        peer: &PeerState,
        plan: &ConnectPlan,
        projected: &[RdmaPathInfo],
        avoided: &HashSet<String>,
        max: usize,
        limit: usize,
    ) -> Vec<PathCandidate> {
        let config = &self.config.peers;
        if limit == 0 || projected.len() >= max {
            return Vec::new();
        }
        let views = self.placement_snapshot(peer, &plan.candidates, &plan.remote_info, projected);
        let names: Vec<_> = projected
            .iter()
            .map(|path| path.remote.device.clone())
            .collect();
        let request = AdditionPlan {
            existing_remotes: &names,
            avoided_remote_nics: avoided,
            subnet_policy: self.config.path.subnet_policy,
            per_remote: config.connections_per_remote_nic as usize,
            target: config.connections_per_peer as usize,
            max,
            limit,
        };
        plan_additions(
            &views,
            request,
            || [self.pseudo_random(), self.pseudo_random()],
            |i| {
                projected
                    .iter()
                    .filter(|p| **p == plan.candidates[i].path)
                    .count()
            },
        )
        .into_iter()
        .map(|index| {
            let chosen = &plan.candidates[index];
            // A single slot can switch remote NICs as well. Parallel slots
            // retain their individual coverage targets.
            let preference = PathPreference {
                remote_device: (max > 1).then_some(chosen.path.remote.device.as_str()),
                avoided_remote_nics: avoided,
            };
            self.for_attempt(chosen, &views, preference)
        })
        .collect()
    }

    /// A speculative attempt must use a different remote NIC. The plan
    /// already excludes remotes in backoff and local devices ruled out by
    /// this pass. Do not hedge onto a route we are trying to avoid.
    pub(super) fn plan_hedge(
        &self,
        peer: &PeerState,
        plan: &ConnectPlan,
        projected: &[RdmaPathInfo],
        avoided: &HashSet<String>,
    ) -> Option<PathCandidate> {
        let [first] = projected else { return None };
        let views = self.placement_snapshot(peer, &plan.candidates, &plan.remote_info, projected);
        let index = choose_hedge(
            &views,
            &first.remote.device,
            avoided,
            self.config.path.subnet_policy,
            [self.pseudo_random(), self.pseudo_random()],
        )?;
        let chosen = &plan.candidates[index];
        let preference = PathPreference {
            remote_device: Some(&chosen.path.remote.device),
            avoided_remote_nics: avoided,
        };
        Some(self.for_attempt(chosen, &views, preference))
    }

    fn for_attempt(
        &self,
        chosen: &PathCandidate,
        views: &[Candidate<'_>],
        preference: PathPreference<'_>,
    ) -> PathCandidate {
        let mut attempt = chosen.clone();
        attempt.alternate_devices = alternate_local_devices(
            views,
            chosen.local_device_index,
            preference,
            self.config.path.subnet_policy,
        );
        attempt
    }

    pub(super) fn select_candidate(
        &self,
        peer: &PeerState,
        candidates: &[PathCandidate],
        preference: PathPreference<'_>,
        remote_info: &RdmaPeerAdvertisement,
        session_paths: &[RdmaPathInfo],
    ) -> Result<PathCandidate> {
        let views = self.placement_snapshot(peer, candidates, remote_info, session_paths);
        let index = choose_path(
            &views,
            preference,
            self.config.path.subnet_policy,
            [self.pseudo_random(), self.pseudo_random()],
        )
        .ok_or_else(|| {
            Error::new(
                ErrorKind::InvalidArgument,
                format!(
                    "no compatible RDMA path matches remote device {:?}",
                    preference.remote_device
                ),
            )
        })?;
        Ok(self.for_attempt(&candidates[index], &views, preference))
    }

    fn gid_index_is_rocev2(port: &Port, gid_index: u8) -> bool {
        port.find_gid(gid_index)
            .is_some_and(|gid| gid.gid_type == GidType::RoCEv2)
    }

    /// Returns candidate GID index pairs from the two filtered port tables.
    fn match_gid_pairs(local_port: &Port, remote_port: &RdmaPortInfo) -> Vec<(u8, u8)> {
        let (local_gids, remote_gids) = (&local_port.gids[..], &remote_port.gids[..]);
        match local_port.port_attr.link_layer {
            LinkLayer::InfiniBand => vec![(
                Self::first_gid(local_gids, |_| true).unwrap_or(0),
                Self::first_gid(remote_gids, |_| true).unwrap_or(0),
            )],
            LinkLayer::Ethernet => Self::match_roce_gid_pairs(local_gids, remote_gids),
            LinkLayer::Unspecified => Vec::new(),
        }
    }

    fn match_roce_gid_pairs(local_gids: &[Gid], remote_gids: &[Gid]) -> Vec<(u8, u8)> {
        let mut pairs = Vec::new();
        // Prefer RoCE v2 pairs, then RoCE v1 pairs, while retaining every
        // compatible pair so subnet preference can select the right GID.
        for wanted in [GidType::RoCEv2, GidType::RoCEv1] {
            for local in local_gids.iter().filter(|gid| gid.gid_type == wanted) {
                for remote in remote_gids.iter().filter(|gid| gid.gid_type == wanted) {
                    pairs.push((local.index, remote.index));
                }
            }
        }

        // Then every other pair with matching GID types.
        for local in local_gids
            .iter()
            .filter(|gid| !matches!(gid.gid_type, GidType::RoCEv2 | GidType::RoCEv1))
        {
            for remote in remote_gids
                .iter()
                .filter(|remote| remote.gid_type == local.gid_type)
            {
                pairs.push((local.index, remote.index));
            }
        }

        pairs
    }

    /// Returns the index of the first GID matching `predicate`.
    fn first_gid(gids: &[Gid], mut predicate: impl FnMut(&Gid) -> bool) -> Option<u8> {
        gids.iter().find(|gid| predicate(gid)).map(|gid| gid.index)
    }
}

/// One compatible (local NIC, remote NIC) pair a new connection could use.
#[derive(Clone, Debug)]
pub(super) struct PathCandidate {
    /// Index of the local device in `devices`.
    pub(super) local_device_index: usize,
    /// Populated at launch for attempts that can switch local devices.
    pub(super) alternate_devices: Vec<usize>,
    /// Remote device/port/GID to request in `prepare_connection`.
    pub(super) remote: DeviceSelection,
    /// Negotiated local settings, shared by CQ selection and QP setup.
    pub(super) config: RdmaConnectionConfig,
    /// Preferred transport class, considered after hard constraints and
    /// reachability filters so lower classes remain valid fallbacks.
    pub(super) class: PathClass,
    /// Full NIC-pair identity of this candidate.
    pub(super) path: RdmaPathInfo,
}

impl PathCandidate {
    pub(super) fn policy_path(&self) -> Path<'_> {
        Path {
            local_index: self.local_device_index,
            remote: &self.path.remote.device,
            same_connectivity_domain: self.path.same_connectivity_domain,
            class: self.class,
        }
    }
}

#[cfg(test)]
fn test_connection_config() -> RdmaConnectionConfig {
    RdmaConnectionConfig {
        qp: Default::default(),
        recv_queue_len: 8,
        max_msg_size: 64 * 1024,
        max_body_bytes: ruapc_wire::MAX_BODY_BYTES,
        traffic_class: 0,
        service_level: 0,
    }
}

#[cfg(test)]
mod path_selection_tests {
    use std::net::SocketAddr;
    use std::sync::Arc;
    use std::sync::atomic::AtomicUsize;

    use super::super::connect::PathFailure;
    use super::super::{ConnCountGuard, RdmaSocketPool, next_attempt_id};
    use super::*;
    use crate::rdma::RdmaSocketPoolConfig;
    use crate::rdma::rdma_service::RDMA_BOOTSTRAP_PROTOCOL_VERSION;
    use crate::rdma::rdma_service::RdmaDeviceInfo;
    use crate::rdma::test_utils::make_rdma_devices;
    use crate::{Endpoint, Transport};

    fn make_pool() -> RdmaSocketPool {
        let devices = make_rdma_devices();
        let buffer_pool = ruapc_bufpool::BufferPoolBuilder::new(
            devices.iter().map(|device| device.registrar()).collect(),
        )
        .build();
        RdmaSocketPool::new(devices, buffer_pool, RdmaSocketPoolConfig::default()).unwrap()
    }

    fn candidate(local_index: usize, remote_dev: &str) -> PathCandidate {
        PathCandidate {
            alternate_devices: Vec::new(),
            local_device_index: local_index,
            remote: DeviceSelection {
                device_name: remote_dev.into(),
                port_num: 1,
                gid_index: 0,
            },
            config: test_connection_config(),
            class: PathClass::InfiniBand,
            path: RdmaPathInfo {
                local: RdmaNicInfo {
                    device: format!("local{local_index}"),
                    port_num: 1,
                    gid_index: 0,
                    ip: None,
                },
                remote: RdmaNicInfo {
                    device: remote_dev.into(),
                    port_num: 1,
                    gid_index: 0,
                    ip: None,
                },
                same_connectivity_domain: false,
            },
        }
    }

    fn remote_info(devices: &[(&str, u32)]) -> RdmaPeerAdvertisement {
        RdmaPeerAdvertisement {
            protocol_version: RDMA_BOOTSTRAP_PROTOCOL_VERSION,
            devices: devices
                .iter()
                .map(|(name, load)| RdmaDeviceInfo {
                    name: (*name).to_string(),
                    active_connections: *load,
                    limits: test_connection_config().into(),
                    ports: Vec::new(),
                })
                .collect(),
        }
    }

    fn addr() -> SocketAddr {
        "127.0.0.1:9999".parse().unwrap()
    }

    fn peer() -> PeerState {
        PeerState::new(Endpoint::rdma(Transport::TCP, [addr()]).unwrap())
    }

    fn preference<'a>(
        remote_device: Option<&'a str>,
        avoided_remote_nics: &'a HashSet<String>,
    ) -> PathPreference<'a> {
        PathPreference {
            remote_device,
            avoided_remote_nics,
        }
    }

    #[tokio::test]
    async fn capacity_failures_skip_equivalent_reservations() {
        let pool = make_pool();
        let peer = peer();
        let plan = || {
            let first = candidate(0, "remote");
            let mut same = first.clone();
            same.path.local.gid_index += 1;
            ConnectPlan {
                remote_info: Arc::new(remote_info(&[("remote", 0)])),
                candidates: vec![first, same, candidate(1, "remote")],
            }
        };
        let avoided = HashSet::new();
        let preference = preference(None, &avoided);
        let calls = AtomicUsize::new(0);
        let device = pool
            .with_path_failover(&peer, &mut plan(), preference, &[], |pair| {
                calls.fetch_add(1, Ordering::Relaxed);
                std::future::ready(if pair.local_device_index == 0 {
                    Err(PathFailure::DeviceFull(ErrorKind::Overloaded.into()))
                } else {
                    Ok(pair.local_device_index)
                })
            })
            .await
            .unwrap();
        assert_eq!(device, 1);
        assert_eq!(calls.swap(0, Ordering::Relaxed), 2);

        let mut mixed = plan();
        mixed.candidates.push(candidate(0, "spare"));
        mixed.remote_info = Arc::new(remote_info(&[("remote", 0), ("spare", 1)]));
        let selected = pool
            .with_path_failover(&peer, &mut mixed, preference, &[], |pair| {
                calls.fetch_add(1, Ordering::Relaxed);
                std::future::ready(if pair.path.remote.device == "remote" {
                    Err(PathFailure::PrepareOverloaded(ErrorKind::Overloaded.into()))
                } else {
                    Ok(pair.path.remote.device)
                })
            })
            .await
            .unwrap();
        assert_eq!(selected, "spare");
        assert_eq!(calls.swap(0, Ordering::Relaxed), 2);

        let failure = pool
            .with_path_failover(&peer, &mut plan(), preference, &[], |_| {
                calls.fetch_add(1, Ordering::Relaxed);
                std::future::ready(Err::<(), _>(PathFailure::Local(
                    ErrorKind::Overloaded.into(),
                )))
            })
            .await
            .unwrap_err();
        assert!(failure.is_local());
        assert_eq!(calls.load(Ordering::Relaxed), 1);
    }

    #[tokio::test]
    async fn test_select_prefers_less_loaded_remote() {
        let pool = make_pool();
        let candidates = [candidate(0, "remoteA"), candidate(0, "remoteB")];
        let info = remote_info(&[("remoteA", 5), ("remoteB", 0)]);
        // With exactly two distinct remote NICs, P2C compares both every
        // time, so the choice is deterministic.
        for _ in 0..8 {
            let chosen = pool
                .select_candidate(
                    &peer(),
                    &candidates,
                    preference(None, &HashSet::new()),
                    &info,
                    &[],
                )
                .unwrap();
            assert_eq!(chosen.path.remote.device, "remoteB");
        }
    }

    #[tokio::test]
    async fn test_select_avoids_remote_nic_before_fallback() {
        let pool = make_pool();
        let candidates = [candidate(0, "remoteA"), candidate(0, "remoteB")];
        let info = remote_info(&[("remoteA", 5), ("remoteB", 0)]);

        let avoided = HashSet::from(["remoteB".to_owned()]);
        let selected = pool
            .select_candidate(&peer(), &candidates, preference(None, &avoided), &info, &[])
            .unwrap();
        assert_eq!(selected.path.remote.device, "remoteA");

        let all_avoided = HashSet::from(["remoteA".to_owned(), "remoteB".to_owned()]);
        let selected = pool
            .select_candidate(
                &peer(),
                &candidates,
                preference(None, &all_avoided),
                &info,
                &[],
            )
            .unwrap();
        assert_eq!(selected.path.remote.device, "remoteB");
    }

    #[tokio::test]
    async fn test_select_respects_internal_remote_constraint() {
        let pool = make_pool();
        let candidates = [candidate(0, "remoteA"), candidate(0, "remoteB")];
        let info = remote_info(&[("remoteA", 5), ("remoteB", 0)]);
        let selected = pool
            .select_candidate(
                &peer(),
                &candidates,
                preference(Some("remoteA"), &HashSet::new()),
                &info,
                &[],
            )
            .unwrap();
        assert_eq!(selected.path.remote.device, "remoteA");
    }

    #[tokio::test]
    async fn test_rejects_too_short_connect_lease() {
        let devices = make_rdma_devices();
        let buffer_pool = ruapc_bufpool::BufferPoolBuilder::new(
            devices.iter().map(|device| device.registrar()).collect(),
        )
        .build();
        let mut config = RdmaSocketPoolConfig::default();
        config.peers.connect_lease_ms = 14_999;
        let err = RdmaSocketPool::new(devices, buffer_pool, config).unwrap_err();
        assert_eq!(err.kind, ErrorKind::InvalidArgument);
    }

    #[test]
    fn test_addresses_share_connectivity_domain() {
        let subnets = RdmaSubnetDomains::new(vec![
            vec![
                "10.11.0.0/16".parse().unwrap(),
                "10.12.0.0/16".parse().unwrap(),
            ],
            vec!["192.168.1.0/24".parse().unwrap()],
        ]);
        assert!(addresses_share_connectivity_domain(
            Some("10.11.1.2".parse().unwrap()),
            Some("10.12.200.3".parse().unwrap()),
            &subnets,
        ));
        assert!(!addresses_share_connectivity_domain(
            Some("10.11.1.2".parse().unwrap()),
            Some("192.168.1.2".parse().unwrap()),
            &subnets,
        ));
        assert!(!addresses_share_connectivity_domain(
            Some("10.11.1.2".parse().unwrap()),
            None,
            &subnets,
        ));
    }

    #[tokio::test]
    async fn test_same_connectivity_domain_is_preferred() {
        let pool = make_pool();
        let mut same_domain = candidate(0, "remoteA");
        same_domain.path.same_connectivity_domain = true;
        let other = candidate(0, "remoteB");
        let candidates = [same_domain, other];
        let info = remote_info(&[("remoteA", 10), ("remoteB", 0)]);

        let selected = pool
            .select_candidate(
                &peer(),
                &candidates,
                preference(None, &HashSet::new()),
                &info,
                &[],
            )
            .unwrap();
        assert_eq!(selected.path.remote.device, "remoteA");
    }

    #[test]
    fn test_attempt_ids_are_nonzero_and_unique() {
        let first = next_attempt_id();
        let second = next_attempt_id();
        assert_ne!(first, 0);
        assert_ne!(second, 0);
        assert_ne!(first, second);
    }

    /// The initiator selects the RoCE traffic class and IB service level.
    #[tokio::test]
    async fn initiator_selects_traffic_class_and_service_level() {
        let devices = make_rdma_devices();
        let buffer_pool = ruapc_bufpool::BufferPoolBuilder::new(
            devices.iter().map(|device| device.registrar()).collect(),
        )
        .build();
        let mut config = RdmaSocketPoolConfig::default();
        config.connection.traffic_class = 96;
        config.connection.service_level = 3;
        let pool = RdmaSocketPool::new(devices, buffer_pool, config).unwrap();
        let rdma_devices = &pool.devices;
        let device = &rdma_devices[0];

        // Client path: local config wins over the remote advertisement.
        let advertised = test_connection_config().into();
        let negotiated = pool
            .resolve_connection_config(
                device,
                advertised,
                pool.config.connection.traffic_class,
                pool.config.connection.service_level,
            )
            .unwrap();
        assert_eq!(negotiated.traffic_class, 96);
        assert_eq!(negotiated.service_level, 3);

        // Server path: the requested (client-chosen) value passes through.
        let requested = test_connection_config().into();
        let clamped = pool
            .resolve_connection_config(device, requested, 42, 15)
            .unwrap();
        assert_eq!(clamped.traffic_class, 42);
        assert_eq!(clamped.service_level, 15);
    }

    #[tokio::test]
    async fn test_select_local_least_connections() {
        let pool = make_pool();
        // Simulate load on local device 0; device index 1 may not exist in
        // this environment, but placement only reads its (zero) counter.
        pool.conn_counts[0].fetch_add(2, Ordering::AcqRel);
        let candidates = [candidate(0, "remoteA"), candidate(1, "remoteA")];
        let info = remote_info(&[("remoteA", 0)]);
        let chosen = pool
            .select_candidate(
                &peer(),
                &candidates,
                preference(None, &HashSet::new()),
                &info,
                &[],
            )
            .unwrap();
        assert_eq!(chosen.local_device_index, 1);
    }

    #[tokio::test]
    async fn a_single_slot_can_escape_a_stalled_local_device_across_remote_nics() {
        let pool = make_pool();
        let peer = peer();
        let mut plan = ConnectPlan {
            remote_info: Arc::new(remote_info(&[("a", 0), ("b", 0)])),
            candidates: vec![candidate(0, "a"), candidate(1, "b")],
        };
        let pick = |plan: &ConnectPlan, cap| {
            pool.plan_additions(&peer, plan, &[], &HashSet::new(), cap, 1)
                .remove(0)
        };
        assert!(pick(&plan, 2).alternate_devices.is_empty());
        let first = pick(&plan, 1);
        let other = 1 - first.local_device_index;
        assert_eq!(first.alternate_devices, [other]);
        let stalled = PathFailure::DeviceBusy(ErrorKind::Timeout.into());
        assert!(stalled.is_local());
        assert!(plan.discard_failed(&first, &stalled));
        let next = pick(&plan, 1);
        assert_eq!(next.local_device_index, other);
        assert!(next.alternate_devices.is_empty());
        assert!(!pool.is_blacklisted(&peer, &first));
    }

    #[tokio::test]
    async fn plan_looks_ahead_across_single_path_launches() {
        let pool = make_pool();
        let peer = peer();
        let plan = ConnectPlan {
            remote_info: Arc::new(remote_info(&[("a", 0), ("b", 0), ("c", 0)])),
            candidates: vec![
                candidate(1, "a"),
                candidate(2, "a"),
                candidate(0, "b"),
                candidate(1, "b"),
                candidate(0, "c"),
                candidate(1, "c"),
            ],
        };
        let mut reserved = Vec::new();
        for expected in [2, 0, 1] {
            let paths = pool.plan_additions(&peer, &plan, &reserved, &HashSet::new(), 3, 1);
            assert_eq!(paths.len(), 1);
            assert_eq!(paths[0].local_device_index, expected);
            reserved.push(paths[0].path.clone());
        }
        assert!(
            pool.plan_additions(&peer, &plan, &reserved, &HashSet::new(), 3, 8)
                .is_empty()
        );
    }

    #[tokio::test]
    async fn projected_placement_preserves_the_only_route_to_a_remote() {
        let pool = make_pool();
        let peer = peer();
        let candidates = [
            candidate(0, "flexible"),
            candidate(1, "flexible"),
            candidate(0, "restricted"),
        ];
        let info = remote_info(&[("flexible", 0), ("restricted", 0)]);
        let remotes = pool.eligible_remote_nics(&candidates);
        assert_eq!(remotes, ["restricted", "flexible"]);
        let mut reserved = Vec::new();
        for remote in &remotes {
            let chosen = pool
                .select_candidate(
                    &peer,
                    &candidates,
                    preference(Some(remote), &HashSet::new()),
                    &info,
                    &reserved,
                )
                .unwrap();
            reserved.push(chosen.path.clone());
        }
        assert_eq!(reserved[0].local.device, "local0");
        assert_eq!(reserved[1].local.device, "local1");
    }

    #[tokio::test]
    async fn test_select_avoids_blacklisted_pair() {
        let pool = make_pool();
        let candidates = [candidate(0, "remoteA"), candidate(0, "remoteB")];
        let info = remote_info(&[("remoteA", 0), ("remoteB", 0)]);

        let peer = peer();
        pool.blacklist_path(&peer, &candidates[0].path);
        for _ in 0..8 {
            let chosen = pool
                .select_candidate(
                    &peer,
                    &candidates,
                    preference(None, &HashSet::new()),
                    &info,
                    &[],
                )
                .unwrap();
            assert_eq!(chosen.path.remote.device, "remoteB");
        }
        // The blacklist is per peer: another address is unaffected.
        let other = PeerState::new(
            Endpoint::rdma(Transport::TCP, ["127.0.0.1:9998".parse().unwrap()]).unwrap(),
        );
        assert!(!pool.is_blacklisted(&other, &candidates[0]));

        // Soft fallback: with every candidate blacklisted, selection still
        // returns one instead of failing.
        pool.blacklist_path(&peer, &candidates[1].path);
        let _ = pool
            .select_candidate(
                &peer,
                &candidates,
                preference(None, &HashSet::new()),
                &info,
                &[],
            )
            .unwrap();
    }

    #[tokio::test]
    async fn test_conn_count_guard_accounting() {
        let counts: Arc<Vec<AtomicUsize>> = Arc::new(vec![AtomicUsize::new(0)]);
        let a = ConnCountGuard::acquire(&counts, 0);
        let b = ConnCountGuard::acquire(&counts, 0);
        // Out-of-range indices are tolerated and count nothing.
        let c = ConnCountGuard::acquire(&counts, 7);
        assert_eq!(counts[0].load(Ordering::Acquire), 2);
        drop(a);
        assert_eq!(counts[0].load(Ordering::Acquire), 1);
        drop((b, c));
        assert_eq!(counts[0].load(Ordering::Acquire), 0);
    }

    #[tokio::test]
    async fn test_peer_advertisement_includes_connection_counts() {
        let pool = make_pool();
        pool.conn_counts[0].fetch_add(3, Ordering::AcqRel);
        let info = pool.rdma_peer_advertisement().unwrap();
        assert_eq!(info.devices[0].active_connections, 3);
    }
}

#[cfg(test)]
mod gid_match_tests {
    use super::*;

    fn make_gid(addr: &str) -> ibv_gid {
        let bits = addr.parse::<std::net::Ipv6Addr>().unwrap().to_bits();
        let mut gid = ibv_gid::default();
        gid.global.subnet_prefix = ((bits >> 64) as u64).to_be();
        gid.global.interface_id = (bits as u64).to_be();
        gid
    }

    #[test]
    fn test_gid_ip_v4_mapped() {
        assert_eq!(
            gid_ip(&make_gid("::ffff:10.1.2.3")),
            Some("10.1.2.3".parse().unwrap())
        );
    }

    #[test]
    fn test_gid_ip_v6_global() {
        assert_eq!(
            gid_ip(&make_gid("2001:db8::1")),
            Some("2001:db8::1".parse().unwrap())
        );
    }

    #[test]
    fn test_gid_ip_link_local_and_null() {
        // IB / RoCE v1 style link-local GIDs carry no IP.
        assert_eq!(gid_ip(&make_gid("fe80::a288:c2ff:fe32:1a74")), None);
        assert_eq!(gid_ip(&ibv_gid::default()), None);
    }

    fn gid(index: u8, addr: &str, gid_type: GidType) -> Gid {
        Gid {
            index,
            gid: make_gid(addr),
            gid_type,
        }
    }

    fn local_port(gids: Vec<Gid>) -> Port {
        Port {
            port_num: 1,
            port_attr: ruapc_rdma::ibv_port_attr::default(),
            gids,
        }
    }

    #[test]
    fn test_prefers_rocev2_over_rocev1() {
        let local = [
            gid(0, "fe80::1", GidType::RoCEv1),
            gid(3, "::ffff:10.0.0.1", GidType::RoCEv2),
        ];
        let remote = [
            gid(0, "fe80::2", GidType::RoCEv1),
            gid(5, "::ffff:10.0.0.2", GidType::RoCEv2),
        ];
        assert_eq!(
            RdmaSocketPool::match_roce_gid_pairs(&local, &remote)
                .first()
                .copied(),
            Some((3, 5))
        );
    }

    #[test]
    fn test_retains_all_compatible_gid_pairs_for_subnet_selection() {
        let local = [
            gid(1, "::ffff:10.0.0.1", GidType::RoCEv2),
            gid(2, "::ffff:10.1.0.1", GidType::RoCEv2),
        ];
        let remote = [
            gid(3, "::ffff:10.0.0.2", GidType::RoCEv2),
            gid(4, "::ffff:10.1.0.2", GidType::RoCEv2),
        ];
        assert_eq!(
            RdmaSocketPool::match_roce_gid_pairs(&local, &remote),
            [(1, 3), (1, 4), (2, 3), (2, 4)]
        );
    }

    #[test]
    fn test_falls_back_to_rocev1_when_remote_lacks_rocev2() {
        let local = [
            gid(0, "fe80::1", GidType::RoCEv1),
            gid(3, "::ffff:10.0.0.1", GidType::RoCEv2),
        ];
        let remote = [gid(0, "fe80::2", GidType::RoCEv1)];
        assert_eq!(
            RdmaSocketPool::match_roce_gid_pairs(&local, &remote)
                .first()
                .copied(),
            Some((0, 0))
        );
    }

    #[test]
    fn test_matches_same_gid_type_when_no_roce_pair() {
        let local = [gid(0, "fe80::1", GidType::Other("custom".into()))];
        let remote = [
            gid(0, "::ffff:10.0.0.2", GidType::RoCEv2),
            gid(2, "fe80::2", GidType::Other("custom".into())),
        ];
        assert_eq!(
            RdmaSocketPool::match_roce_gid_pairs(&local, &remote)
                .first()
                .copied(),
            Some((0, 2))
        );
    }

    #[test]
    fn test_rocev1_only_and_rocev2_only_do_not_match() {
        let v1 = [gid(0, "fe80::1", GidType::RoCEv1)];
        let v2 = [gid(3, "::ffff:10.0.0.2", GidType::RoCEv2)];
        assert!(RdmaSocketPool::match_roce_gid_pairs(&v1, &v2).is_empty());
        assert!(RdmaSocketPool::match_roce_gid_pairs(&v2, &v1).is_empty());
    }

    #[test]
    fn test_other_gid_types_with_different_names_do_not_match() {
        let local = [gid(0, "fe80::1", GidType::Other("custom_a".into()))];
        let remote = [gid(2, "fe80::2", GidType::Other("custom_b".into()))];
        assert!(RdmaSocketPool::match_roce_gid_pairs(&local, &remote).is_empty());
        assert!(RdmaSocketPool::match_roce_gid_pairs(&remote, &local).is_empty());
    }

    #[test]
    fn test_empty_remote_gid_table_returns_none() {
        let local = [gid(3, "::ffff:10.0.0.1", GidType::RoCEv2)];
        assert_eq!(
            RdmaSocketPool::match_roce_gid_pairs(&local, &[])
                .first()
                .copied(),
            None
        );
    }

    #[test]
    fn test_match_gid_pair_ethernet() {
        let mut local = local_port(vec![gid(0, "::ffff:10.0.0.1", GidType::RoCEv2)]);
        local.port_attr.link_layer = LinkLayer::Ethernet;
        let remote = RdmaPortInfo {
            port_num: 1,
            link_layer: LinkLayer::Ethernet,
            gids: vec![gid(2, "::ffff:10.0.0.2", GidType::RoCEv2)],
        };
        assert_eq!(
            RdmaSocketPool::match_gid_pairs(&local, &remote)
                .first()
                .copied(),
            Some((0, 2))
        );
    }

    #[test]
    fn test_gid_index_is_rocev2() {
        let port = local_port(vec![
            gid(0, "fe80::1", GidType::RoCEv1),
            gid(3, "::ffff:10.0.0.1", GidType::RoCEv2),
        ]);
        assert!(RdmaSocketPool::gid_index_is_rocev2(&port, 3));
        assert!(!RdmaSocketPool::gid_index_is_rocev2(&port, 0));
        assert!(!RdmaSocketPool::gid_index_is_rocev2(&port, 7));
    }
}
