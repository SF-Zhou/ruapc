//! Path/NIC selection and QP parameter negotiation: candidate enumeration,
//! scoring, GID matching and endpoint construction.

use std::collections::{HashMap, HashSet};
use std::net::IpAddr;
use std::sync::atomic::Ordering;

use ruapc_rdma::{Gid, GidType, LinkLayer, Port};

use super::super::path::{RdmaNicInfo, RdmaPathInfo, gid_ip};
use super::super::rdma_service::RdmaPortInfo;
use super::super::{DeviceSelection, RdmaConnectionConfig, RdmaPeerAdvertisement};
use super::{PeerState, RdmaSocketPool, Stripe, placement};
use crate::rdma::{RdmaSubnetDomains, RdmaSubnetPolicy};
use crate::{Error, ErrorKind, Result};

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum PathClass {
    InfiniBand,
    RoceV2,
    RoceOther,
}

pub(super) struct Candidate<'a> {
    pub(super) index: usize,
    pub(super) local_index: usize,
    pub(super) remote: &'a str,
    pub(super) same_connectivity_domain: bool,
    pub(super) class: PathClass,
    pub(super) blacklisted: bool,
    /// How many of this pair's NICs would be new to the peer's live stripes.
    pub(super) new_nics: u8,
    pub(super) local_load: u64,
    pub(super) remote_load: u64,
}

pub(super) struct Selection<'a> {
    pub(super) required_remote: Option<&'a str>,
    pub(super) avoided_remotes: &'a HashSet<String>,
    pub(super) subnet_policy: RdmaSubnetPolicy,
}

pub(super) fn choose_path(
    candidates: &[Candidate<'_>],
    selection: Selection<'_>,
    draws: [u64; 2],
) -> Option<usize> {
    let eligible_indices = eligible_paths(candidates, &selection, true);
    let mut eligible: Vec<&Candidate<'_>> = candidates
        .iter()
        .filter(|candidate| eligible_indices.contains(&candidate.index))
        .collect();
    // After applying all path preferences, diversify both ends before
    // comparing global load. Otherwise unrelated traffic can concentrate
    // all of a peer's stripes on one NIC even with spare independent paths.
    let most_new = eligible.iter().map(|candidate| candidate.new_nics).max()?;
    eligible.retain(|candidate| candidate.new_nics == most_new);

    let mut remote_loads = HashMap::<&str, u64>::new();
    let mut remotes = Vec::new();
    for candidate in &eligible {
        if !remote_loads.contains_key(candidate.remote) {
            remotes.push(candidate.remote);
            remote_loads.insert(candidate.remote, candidate.remote_load);
        }
    }
    let chosen_remote = if remotes.len() == 1 {
        remotes[0]
    } else {
        let a = draws[0] as usize % remotes.len();
        let mut b = draws[1] as usize % (remotes.len() - 1);
        if b >= a {
            b += 1;
        }
        if remote_loads[remotes[b]] < remote_loads[remotes[a]] {
            remotes[b]
        } else {
            remotes[a]
        }
    };

    eligible
        .into_iter()
        .filter(|candidate| candidate.remote == chosen_remote)
        .min_by_key(|candidate| (candidate.local_load, candidate.local_index))
        .map(|candidate| candidate.index)
}

pub(super) fn eligible_paths(
    candidates: &[Candidate<'_>],
    selection: &Selection<'_>,
    blacklist_fallback: bool,
) -> Vec<usize> {
    let mut eligible: Vec<&Candidate<'_>> = candidates
        .iter()
        .filter(|candidate| {
            selection
                .required_remote
                .is_none_or(|required| candidate.remote == required)
        })
        .collect();
    retain_if_any(&mut eligible, |candidate| {
        !selection.avoided_remotes.contains(candidate.remote)
    });
    if blacklist_fallback {
        retain_if_any(&mut eligible, |candidate| !candidate.blacklisted);
    } else {
        eligible.retain(|candidate| !candidate.blacklisted);
    }
    match selection.subnet_policy {
        RdmaSubnetPolicy::Prefer => retain_if_any(&mut eligible, |candidate| {
            candidate.same_connectivity_domain
        }),
        RdmaSubnetPolicy::Require => {
            eligible.retain(|candidate| candidate.same_connectivity_domain)
        }
    }
    if let Some(best_class) = eligible.iter().map(|candidate| candidate.class).min() {
        eligible.retain(|candidate| candidate.class == best_class);
    }
    eligible
        .into_iter()
        .map(|candidate| candidate.index)
        .collect()
}

/// Remote NICs with at least one candidate satisfying the hard path constraints.
///
/// Enumeration has already checked local ports, connection limits and the
/// existing link/GID matching rules.
/// Subnet preference, link class and temporary blacklisting affect path
/// selection, not which remote NICs background connections should cover.
pub(super) fn eligible_remote_nics(
    candidates: &[PathCandidate],
    subnet_policy: RdmaSubnetPolicy,
) -> Vec<String> {
    let mut seen = HashSet::new();
    candidates
        .iter()
        .filter(|candidate| {
            subnet_policy != RdmaSubnetPolicy::Require || candidate.path.same_connectivity_domain
        })
        .filter(|candidate| seen.insert(candidate.path.remote.device.as_str()))
        .map(|candidate| candidate.path.remote.device.clone())
        .collect()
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

fn retain_if_any<T>(items: &mut Vec<T>, predicate: impl Fn(&T) -> bool) {
    if items.iter().any(&predicate) {
        items.retain(predicate);
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum ReconcileAction {
    ConnectCoverage(String),
    ReplaceCoverage { remote: String, victim: String },
    ConnectTarget,
}

/// Choose one action from the current healthy snapshot. The caller must
/// re-evaluate after each attempt so failed connections never reserve capacity.
pub(super) fn next_connection_action(
    remote_names: &[String],
    healthy_remotes: &[String],
    blocked: &HashSet<String>,
    min_per_remote: usize,
    target: usize,
    max: usize,
) -> Option<ReconcileAction> {
    let mut counts: HashMap<&str, usize> = HashMap::new();
    for remote in healthy_remotes {
        *counts.entry(remote).or_default() += 1;
    }
    // Cover missing NICs before filling others to their minimum.
    if let Some((remote, count)) = remote_names
        .iter()
        .filter(|remote| !blocked.contains(*remote))
        .map(|remote| (remote, counts.get(remote.as_str()).copied().unwrap_or(0)))
        .filter(|(_, count)| *count < min_per_remote)
        .min_by_key(|(_, count)| *count)
    {
        if healthy_remotes.len() < max {
            return Some(ReconcileAction::ConnectCoverage(remote.clone()));
        }

        // Recover slots from NICs that are no longer eligible first. If
        // the cap cannot cover every minimum, move only from a NIC with
        // at least two more connections. That improves coverage without
        // moving a sole connection or oscillating between equal counts.
        let eligible: HashSet<&str> = remote_names.iter().map(String::as_str).collect();
        let victim = healthy_remotes
            .iter()
            .map(String::as_str)
            .filter(|candidate| !eligible.contains(candidate))
            .max_by_key(|candidate| counts.get(candidate).copied().unwrap_or(0))
            .or_else(|| {
                remote_names
                    .iter()
                    .map(String::as_str)
                    .filter(|candidate| {
                        counts.get(candidate).copied().unwrap_or(0) >= count.saturating_add(2)
                    })
                    .max_by_key(|candidate| counts.get(candidate).copied().unwrap_or(0))
            });
        // No donor can improve the least-covered NIC, so none can
        // improve any of the more-covered remaining NICs either.
        return victim.map(|victim| ReconcileAction::ReplaceCoverage {
            remote: remote.clone(),
            victim: victim.to_owned(),
        });
    }
    if !blocked.is_empty() && remote_names.iter().all(|nic| blocked.contains(nic)) {
        return None;
    }
    (healthy_remotes.len() < target.min(max)).then_some(ReconcileAction::ConnectTarget)
}

pub(super) struct ExistingStripe<'a> {
    pub(super) index: usize,
    pub(super) local: &'a str,
    pub(super) remote: &'a str,
    pub(super) local_load: u64,
    pub(super) remote_load: u64,
    pub(super) remote_healthy: usize,
    pub(super) remote_advertised: bool,
}

pub(super) struct Replacement<'a> {
    pub(super) index: usize,
    pub(super) local: &'a str,
    pub(super) remote: &'a str,
    pub(super) local_load: u64,
    pub(super) remote_load: u64,
}

pub(super) fn choose_rebalance(
    stripes: &[ExistingStripe<'_>],
    candidates: &[Replacement<'_>],
    min_remote_coverage: usize,
    threshold: u64,
    execute_gate: bool,
) -> Option<(usize, usize)> {
    if !execute_gate {
        return None;
    }
    let victim = stripes
        .iter()
        .filter(|stripe| !stripe.remote_advertised || stripe.remote_healthy > min_remote_coverage)
        .max_by_key(|stripe| {
            stripe.local_load.saturating_sub(1) + stripe.remote_load.saturating_sub(1)
        })?;
    let victim_score = victim.local_load.saturating_sub(1) + victim.remote_load.saturating_sub(1);
    // Do not undo the peer's NIC diversity on a periodic load migration.
    let last_local = !stripes
        .iter()
        .any(|stripe| stripe.index != victim.index && stripe.local == victim.local);
    let last_remote = victim.remote_advertised && victim.remote_healthy == 1;
    let (replacement_score, replacement) = candidates
        .iter()
        .filter(|candidate| {
            !stripes.iter().any(|stripe| {
                stripe.index != victim.index
                    && ((last_local && stripe.local == candidate.local)
                        || (last_remote && stripe.remote == candidate.remote))
            })
        })
        .map(|candidate| {
            let local = candidate
                .local_load
                .saturating_sub(u64::from(candidate.local == victim.local));
            let remote = candidate
                .remote_load
                .saturating_sub(u64::from(candidate.remote == victim.remote));
            (local + remote, candidate)
        })
        .min_by_key(|(score, _)| *score)?;
    (replacement_score.saturating_add(threshold) <= victim_score)
        .then_some((victim.index, replacement.index))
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

    /// Picks the path for a new stripe.
    ///
    /// Prefer unused NICs at both ends within the best eligible class.
    /// Remote NIC: power-of-two-choices over the peer's advertised per-NIC
    /// connection counts (plus our own healthy stripes to this peer, which
    /// the possibly-stale advertisement may not include yet). P2C keeps
    /// clients from herding onto the same "least loaded" server NIC when
    /// they all act on the same cached snapshot.
    ///
    /// Local NIC: plain least-connections over the live per-device
    /// counters — they are exact, and equal counts self-balance because
    /// every placement increments the chosen device's counter.
    pub(super) fn select_candidate<'a>(
        &self,
        peer: &PeerState,
        candidates: &'a [PathCandidate],
        preference: PathPreference<'_>,
        remote_info: &RdmaPeerAdvertisement,
        peer_stripes: &[Stripe],
    ) -> Result<&'a PathCandidate> {
        let views: Vec<placement::Candidate<'_>> = candidates
            .iter()
            .enumerate()
            .map(|(index, candidate)| {
                let advertised = remote_info
                    .devices
                    .iter()
                    .find(|device| device.name == candidate.path.remote.device)
                    .map_or(0, |device| u64::from(device.active_connections));
                let mut used_local = false;
                let mut ours = 0;
                for stripe in peer_stripes.iter().filter(|s| s.socket.state.is_ok()) {
                    let path = &stripe.socket.path;
                    used_local |= path.local.device == candidate.path.local.device;
                    ours += u64::from(path.remote.device == candidate.path.remote.device);
                }
                placement::Candidate {
                    index,
                    local_index: candidate.local_device_index,
                    remote: &candidate.path.remote.device,
                    same_connectivity_domain: candidate.path.same_connectivity_domain,
                    class: candidate.class,
                    blacklisted: self.is_blacklisted(peer, candidate),
                    new_nics: u8::from(!used_local) + u8::from(ours == 0),
                    local_load: self
                        .conn_counts
                        .get(candidate.local_device_index)
                        .map_or(0, |count| count.load(Ordering::Acquire) as u64),
                    remote_load: advertised + ours,
                }
            })
            .collect();
        let index = placement::choose_path(
            &views,
            placement::Selection {
                required_remote: preference.remote_device,
                avoided_remotes: preference.avoided_remote_nics,
                subnet_policy: self.config.path.subnet_policy,
            },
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
        Ok(&candidates[index])
    }

    fn gid_index_is_rocev2(port: &Port, gid_index: u8) -> bool {
        port.find_gid(gid_index)
            .is_some_and(|gid| gid.gid_type == GidType::RoCEv2)
    }

    /// Selects a (local, remote) GID index pair for the given port pair.
    ///
    /// Both GID tables only contain usable GIDs — unusable ones (RoCE v2
    /// loopback / link-local) are filtered out at collection time on each
    /// side (see `query_device_info`).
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

#[derive(Clone, Copy)]
pub(super) struct PathPreference<'a> {
    pub(super) remote_device: Option<&'a str>,
    pub(super) avoided_remote_nics: &'a HashSet<String>,
}

/// One compatible (local NIC, remote NIC) pair a new connection could use.
#[derive(Clone, Debug)]
pub(super) struct PathCandidate {
    /// Index of the local device in `devices`.
    pub(super) local_device_index: usize,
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

#[cfg(test)]
fn test_connection_config() -> RdmaConnectionConfig {
    RdmaConnectionConfig {
        qp: Default::default(),
        recv_queue_len: 8,
        max_msg_size: 64 * 1024,
        max_large_msg_size: 64 * 1024 * 1024 - 1,
        traffic_class: 0,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn soft_filters_fall_back_but_hard_constraint_does_not() {
        let avoided = HashSet::from(["a".to_owned(), "b".to_owned()]);
        let candidates = [candidate(0, "a", true), candidate(1, "b", true)];
        assert!(
            choose_path(
                &candidates,
                Selection {
                    required_remote: Some("missing"),
                    avoided_remotes: &avoided,
                    subnet_policy: RdmaSubnetPolicy::Prefer,
                },
                [0, 1],
            )
            .is_none()
        );
        assert!(
            choose_path(
                &candidates,
                Selection {
                    required_remote: None,
                    avoided_remotes: &avoided,
                    subnet_policy: RdmaSubnetPolicy::Prefer,
                },
                [0, 1],
            )
            .is_some()
        );
    }

    #[test]
    fn subnet_precedes_link_class() {
        let mut ib = candidate(0, "ib", false);
        ib.class = PathClass::InfiniBand;
        let mut roce = candidate(1, "roce", false);
        roce.same_connectivity_domain = true;
        assert_eq!(
            choose_path(
                &[ib, roce],
                Selection {
                    required_remote: None,
                    avoided_remotes: &HashSet::new(),
                    subnet_policy: RdmaSubnetPolicy::Prefer,
                },
                [0, 1],
            ),
            Some(1)
        );
    }

    #[test]
    fn diversify_both_ends_within_the_preferred_paths() {
        let existing = candidate(0, "r0", false);
        let mut remote_only = candidate(1, "r1", false);
        let mut both = candidate(2, "r1", false);
        remote_only.new_nics = 1;
        both.new_nics = 2;
        both.local_load = 10;
        let pick = |candidates: &[Candidate<'_>]| {
            choose_path(
                candidates,
                Selection {
                    required_remote: None,
                    avoided_remotes: &HashSet::new(),
                    subnet_policy: RdmaSubnetPolicy::Prefer,
                },
                [0, 1],
            )
        };
        let mut candidates = [existing, remote_only, both];
        assert_eq!(pick(&candidates), Some(2));
        candidates[2].blacklisted = true;
        assert_eq!(pick(&candidates), Some(1));
        candidates[0].class = PathClass::InfiniBand;
        assert_eq!(pick(&candidates), Some(0));
    }

    #[test]
    fn required_subnet_does_not_fall_back() {
        let candidates = [candidate(0, "a", false), candidate(1, "b", false)];
        assert!(
            choose_path(
                &candidates,
                Selection {
                    required_remote: None,
                    avoided_remotes: &HashSet::new(),
                    subnet_policy: RdmaSubnetPolicy::Require,
                },
                [0, 1],
            )
            .is_none()
        );
    }

    #[test]
    fn coverage_keeps_remote_nics_with_less_preferred_paths() {
        let mut preferred = path_candidate(0, "preferred", true);
        preferred.class = PathClass::InfiniBand;
        let mut fallback = path_candidate(1, "fallback", false);
        fallback.class = PathClass::RoceOther;

        assert_eq!(
            eligible_remote_nics(&[preferred, fallback], RdmaSubnetPolicy::Prefer),
            ["preferred", "fallback"],
        );
    }

    #[test]
    fn coverage_requires_one_matching_local_path_and_preserves_order() {
        let candidates = [
            path_candidate(0, "a", false),
            path_candidate(0, "b", true),
            path_candidate(1, "a", true),
            path_candidate(2, "b", true),
            path_candidate(1, "c", false),
        ];
        assert_eq!(
            eligible_remote_nics(&candidates, RdmaSubnetPolicy::Require),
            ["b", "a"],
        );
        assert_eq!(
            eligible_remote_nics(&candidates, RdmaSubnetPolicy::Prefer),
            ["a", "b", "c"],
        );
    }

    #[test]
    fn coverage_skips_remote_nics_without_matching_paths() {
        let candidates = [
            path_candidate(0, "outside_domain", false),
            path_candidate(0, "a", true),
            path_candidate(1, "a", true),
            path_candidate(0, "b", true),
        ];
        let remotes = eligible_remote_nics(&candidates, RdmaSubnetPolicy::Require);
        assert_eq!(
            next_connection_action(&remotes, &[], &HashSet::new(), 1, 1, 2),
            Some(ReconcileAction::ConnectCoverage("a".into())),
        );
        assert_eq!(
            next_connection_action(&remotes, &["a".into()], &HashSet::new(), 1, 1, 2),
            Some(ReconcileAction::ConnectCoverage("b".into())),
        );
        assert!(eligible_remote_nics(&candidates[..1], RdmaSubnetPolicy::Require).is_empty());
        assert!(eligible_remote_nics(&[], RdmaSubnetPolicy::Prefer).is_empty());
        assert!(eligible_remote_nics(&[], RdmaSubnetPolicy::Require).is_empty());
    }

    #[test]
    fn reconcile_coverage_before_target() {
        let remotes = ["a".into(), "b".into()];
        assert_eq!(
            next_connection_action(&remotes, &["a".into()], &HashSet::new(), 1, 3, 4,),
            Some(ReconcileAction::ConnectCoverage("b".into())),
        );
        assert_eq!(
            next_connection_action(
                &remotes,
                &["a".into(), "b".into()],
                &HashSet::new(),
                1,
                3,
                4,
            ),
            Some(ReconcileAction::ConnectTarget),
        );
    }

    #[test]
    fn blocked_coverage_falls_back_to_target() {
        assert_eq!(
            next_connection_action(
                &["a".into(), "b".into()],
                &["a".into()],
                &HashSet::from(["b".into()]),
                1,
                2,
                4,
            ),
            Some(ReconcileAction::ConnectTarget)
        );
    }

    #[test]
    fn coverage_replaces_redundant_connections_at_the_cap() {
        assert_eq!(
            next_connection_action(
                &["a".into(), "b".into()],
                &["a".into(), "a".into()],
                &HashSet::new(),
                1,
                2,
                2,
            ),
            Some(ReconcileAction::ReplaceCoverage {
                remote: "b".into(),
                victim: "a".into(),
            }),
        );
    }

    #[test]
    fn coverage_replaces_ineligible_nics_before_eligible_redundancy() {
        assert_eq!(
            next_connection_action(
                &["a".into(), "b".into()],
                &["a".into(), "a".into(), "retired".into()],
                &HashSet::new(),
                1,
                3,
                3,
            ),
            Some(ReconcileAction::ReplaceCoverage {
                remote: "b".into(),
                victim: "retired".into(),
            }),
        );
    }

    #[test]
    fn insufficient_cap_preserves_sole_coverage_without_oscillation() {
        assert!(
            next_connection_action(
                &["a".into(), "b".into(), "c".into()],
                &["a".into(), "b".into()],
                &HashSet::new(),
                2,
                2,
                2,
            )
            .is_none(),
        );
    }

    #[test]
    fn replanning_failed_coverage_leaves_capacity_for_later_nics() {
        let remotes = ["a".into(), "b".into(), "c".into()];
        assert_eq!(
            next_connection_action(&remotes, &[], &HashSet::new(), 1, 1, 2),
            Some(ReconcileAction::ConnectCoverage("a".into())),
        );
        // A failed connection is blocked, but never enters the healthy snapshot.
        let blocked = HashSet::from(["a".into()]);
        assert_eq!(
            next_connection_action(&remotes, &[], &blocked, 1, 1, 2),
            Some(ReconcileAction::ConnectCoverage("b".into())),
        );
        assert_eq!(
            next_connection_action(&remotes, &["b".into()], &blocked, 1, 1, 2),
            Some(ReconcileAction::ConnectCoverage("c".into())),
        );
    }

    #[test]
    fn bounded_replanning_prioritizes_missing_nics() {
        let remotes: Vec<String> = (0..8).map(|index| format!("nic{index}")).collect();
        for (min, max, initial_count, initial_nic, expected_counts) in [
            (8, 16, 1, 0, vec![2; 8]),
            (8, 16, 16, 0, vec![2; 8]),
            (8, 16, 16, 7, vec![2; 8]),
            (16, 16, 16, 7, vec![2; 8]),
            (1, 16, 1, 0, vec![1; 8]),
            (1, 4, 1, 0, vec![1, 1, 1, 1, 0, 0, 0, 0]),
            (1, 4, 4, 0, vec![1, 1, 1, 1, 0, 0, 0, 0]),
            (8, 4, 1, 0, vec![1, 1, 1, 1, 0, 0, 0, 0]),
        ] {
            let mut healthy = vec![remotes[initial_nic].clone(); initial_count];
            // Match reconcile_peer: replan after every attempt,
            // with this bound shared by additions and replacements.
            for _ in 0..max + remotes.len() {
                let Some(action) =
                    next_connection_action(&remotes, &healthy, &HashSet::new(), min, 1, max)
                else {
                    break;
                };
                match action {
                    ReconcileAction::ConnectCoverage(remote) => healthy.push(remote),
                    ReconcileAction::ReplaceCoverage { remote, victim } => {
                        let index = healthy.iter().position(|nic| *nic == victim).unwrap();
                        healthy[index] = remote;
                    }
                    ReconcileAction::ConnectTarget => panic!("coverage already meets target"),
                }
                assert!(healthy.len() <= max);
            }
            let counts: Vec<usize> = remotes
                .iter()
                .map(|remote| healthy.iter().filter(|nic| *nic == remote).count())
                .collect();
            assert_eq!(
                counts, expected_counts,
                "min={min}, max={max}, initial={initial_count} on nic{initial_nic}"
            );
            assert!(
                next_connection_action(&remotes, &healthy, &HashSet::new(), min, 1, max).is_none(),
                "bounded pass did not finish: min={min}, max={max}, initial={initial_count} on nic{initial_nic}",
            );
        }
    }

    #[test]
    fn coverage_actions_are_bounded_and_converge_with_insufficient_capacity() {
        let remotes = ["a".to_owned(), "b".to_owned(), "c".to_owned()];
        for distribution in 0..256usize {
            let mut initial = Vec::new();
            for (index, name) in ["a", "b", "c", "retired"].into_iter().enumerate() {
                initial.extend(std::iter::repeat_n(
                    name.to_owned(),
                    (distribution >> (2 * index)) & 3,
                ));
            }
            for min in 1..=3 {
                for extra_capacity in 0..=2 {
                    for blocked in [HashSet::new(), HashSet::from(["b".to_owned()])] {
                        let max = initial.len() + extra_capacity;
                        let mut healthy = initial.clone();
                        for _ in 0..max + remotes.len() {
                            let Some(action) =
                                next_connection_action(&remotes, &healthy, &blocked, min, max, max)
                            else {
                                break;
                            };
                            match action {
                                ReconcileAction::ConnectCoverage(remote) => {
                                    assert!(!blocked.contains(&remote));
                                    healthy.push(remote);
                                }
                                ReconcileAction::ReplaceCoverage { remote, victim } => {
                                    assert!(!blocked.contains(&remote));
                                    if remotes.contains(&victim) {
                                        let count = |name: &str| {
                                            healthy.iter().filter(|nic| *nic == name).count()
                                        };
                                        assert!(count(&victim) >= count(&remote) + 2);
                                    }
                                    let index =
                                        healthy.iter().position(|nic| *nic == victim).unwrap();
                                    healthy[index] = remote;
                                }
                                ReconcileAction::ConnectTarget => healthy.push("a".into()),
                            }
                            assert!(healthy.len() <= max);
                        }
                        assert!(
                            next_connection_action(&remotes, &healthy, &blocked, min, max, max)
                                .is_none()
                        );
                        for remote in &remotes {
                            let count = healthy.iter().filter(|nic| *nic == remote).count();
                            if count < min && !blocked.contains(remote) {
                                assert_eq!(healthy.len(), max);
                                assert!(healthy.iter().all(|nic| remotes.contains(nic)));
                                for other in &remotes {
                                    assert!(
                                        healthy.iter().filter(|nic| *nic == other).count()
                                            <= count + 1
                                    );
                                }
                            }
                        }
                    }
                }
            }
        }
    }

    #[test]
    fn rebalance_preserves_coverage_and_threshold() {
        let stripes = [ExistingStripe {
            index: 7,
            local: "l0",
            remote: "r0",
            local_load: 5,
            remote_load: 5,
            remote_healthy: 2,
            remote_advertised: true,
        }];
        let candidates = [Replacement {
            index: 3,
            local: "l1",
            remote: "r1",
            local_load: 0,
            remote_load: 0,
        }];
        assert_eq!(
            choose_rebalance(&stripes, &candidates, 1, 2, true),
            Some((7, 3))
        );
        assert_eq!(choose_rebalance(&stripes, &candidates, 2, 2, true), None);
        assert_eq!(choose_rebalance(&stripes, &candidates, 1, 20, true), None);
    }

    #[test]
    fn load_rebalance_cannot_consolidate_the_last_independent_path() {
        let stripes = ["a", "b"].map(|name| ExistingStripe {
            index: usize::from(name == "b"),
            local: name,
            remote: name,
            local_load: if name == "a" { 10 } else { 1 },
            remote_load: 1,
            remote_healthy: 1,
            remote_advertised: true,
        });
        let mut replacement = Replacement {
            index: 3,
            local: "b",
            remote: "c",
            local_load: 1,
            remote_load: 1,
        };
        let pick = |candidate: &Replacement<'_>| {
            choose_rebalance(&stripes, std::slice::from_ref(candidate), 0, 2, true)
        };
        assert_eq!(pick(&replacement), None);
        replacement.local = "c";
        replacement.remote = "b";
        assert_eq!(pick(&replacement), None);
        replacement.remote = "a";
        assert_eq!(pick(&replacement), Some((0, 3)));
    }

    fn candidate(index: usize, remote: &str, blacklisted: bool) -> Candidate<'_> {
        Candidate {
            index,
            local_index: 0,
            remote,
            same_connectivity_domain: false,
            class: PathClass::RoceV2,
            blacklisted,
            new_nics: 0,
            local_load: 0,
            remote_load: index as u64,
        }
    }

    fn path_candidate(
        local_device_index: usize,
        remote: &str,
        same_connectivity_domain: bool,
    ) -> PathCandidate {
        PathCandidate {
            local_device_index,
            remote: DeviceSelection {
                device_name: remote.into(),
                port_num: 1,
                gid_index: 0,
            },
            config: test_connection_config(),
            class: PathClass::RoceV2,
            path: RdmaPathInfo {
                local: RdmaNicInfo {
                    device: format!("local{local_device_index}"),
                    port_num: 1,
                    gid_index: 0,
                    ip: None,
                },
                remote: RdmaNicInfo {
                    device: remote.into(),
                    port_num: 1,
                    gid_index: 0,
                    ip: None,
                },
                same_connectivity_domain,
            },
        }
    }
}

#[cfg(test)]
mod path_selection_tests {
    use std::net::SocketAddr;
    use std::sync::Arc;
    use std::sync::atomic::AtomicUsize;

    use super::super::connect::{ConnectPlan, PathFailure};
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

    /// The connecting client dictates the traffic class (its own config,
    /// not min'd with the remote advertisement); the accepting server
    /// applies the client's requested value verbatim.
    #[tokio::test]
    async fn test_traffic_class_client_decides_server_obeys() {
        let devices = make_rdma_devices();
        let buffer_pool = ruapc_bufpool::BufferPoolBuilder::new(
            devices.iter().map(|device| device.registrar()).collect(),
        )
        .build();
        let mut config = RdmaSocketPoolConfig::default();
        config.connection.traffic_class = 96;
        let pool = RdmaSocketPool::new(devices, buffer_pool, config).unwrap();
        let rdma_devices = &pool.devices;
        let device = &rdma_devices[0];

        // Client path: local config wins over the remote advertisement.
        let advertised = test_connection_config().into();
        let negotiated = pool
            .resolve_connection_config(device, advertised, pool.config.connection.traffic_class)
            .unwrap();
        assert_eq!(negotiated.traffic_class, 96);

        // Server path: the requested (client-chosen) value passes through.
        let requested = test_connection_config().into();
        let clamped = pool
            .resolve_connection_config(device, requested, 42)
            .unwrap();
        assert_eq!(clamped.traffic_class, 42);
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

    fn make_gid(addr: &str) -> ruapc_rdma::ibv_gid {
        let bits = addr.parse::<std::net::Ipv6Addr>().unwrap().to_bits();
        let mut gid = ruapc_rdma::ibv_gid::default();
        gid.global.subnet_prefix = ((bits >> 64) as u64).to_be();
        gid.global.interface_id = (bits as u64).to_be();
        gid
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
