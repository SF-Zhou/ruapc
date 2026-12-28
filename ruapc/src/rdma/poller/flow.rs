//! Receive-ring and SEND credit accounting, owned only by the poll thread.
//!
//! A data SEND releases its window credit only after both local completion
//! and peer acknowledgment. One received WR consumes one credit, regardless of
//! the number of frames it carries. READs do not participate in this ledger.

use std::time::{Duration, Instant};

const ACK_KEEPALIVE: Duration = Duration::from_secs(5);
const STALL_DELAY: Duration = Duration::from_secs(2);
const ACK_COUNTER_MAX: u64 = u16::MAX as u64;

#[derive(Debug, Default)]
struct RecvStats {
    submitted: u64,
    completed: u64,
    ack_received: u64,
    ack_acked: u64,
    data_received: u64,
    data_acked: u64,
}

#[derive(Debug, Default)]
struct SendStats {
    data_completed: u64,
    data_confirmed: u64,
    ack_submitted: u64,
    ack_completed: u64,
    ack_confirmed: u64,
}

#[derive(Debug)]
pub(super) struct FlowControl {
    recv: RecvStats,
    send: SendStats,
    last_ack: Instant,
    send_blocked_since: Option<Instant>,
    /// First blocked attempt or most recent starvation warning.
    ack_blocked_since: Option<Instant>,
    send_window: u32,
    /// Half the peer's send window keeps two ACK batches worth of headroom.
    /// The cadence must fit the two 16-bit counters in immediate data.
    ack_threshold: u64,
    /// Bound standalone ACKs independently of the data window.
    ack_limit: u64,
}

impl FlowControl {
    /// Standalone ACKs, including keepalives, share this limit.
    /// CQ admission reserves the same count for success and flush CQEs.
    pub(super) fn ack_limit(send_window: u32) -> u32 {
        send_window.max(2)
    }

    pub(super) fn new(send_window: u32, recv_submitted: u64, now: Instant) -> Self {
        Self {
            recv: RecvStats {
                submitted: recv_submitted,
                ..Default::default()
            },
            send: SendStats::default(),
            last_ack: now,
            send_blocked_since: None,
            ack_blocked_since: None,
            send_window,
            ack_threshold: u64::from((send_window / 2).max(1)).min(ACK_COUNTER_MAX),
            ack_limit: u64::from(Self::ack_limit(send_window)),
        }
    }

    pub(super) fn receive_completed(&mut self) {
        self.recv.completed += 1;
    }

    pub(super) fn receive_posted_n(&mut self, count: usize) {
        self.recv.submitted += count as u64;
    }

    pub(super) fn received_data(&mut self) {
        self.recv.data_received += 1;
    }

    pub(super) fn received_ack(&mut self) {
        self.recv.ack_received += 1;
    }

    pub(super) fn data_completed(&mut self) {
        self.data_completed_n(1);
    }

    /// Settles `count` data SENDs, e.g. unsignaled ones swept by a later CQE.
    pub(super) fn data_completed_n(&mut self, count: usize) {
        self.send.data_completed += count as u64;
    }

    pub(super) fn ack_completed(&mut self) {
        self.send.ack_completed += 1;
    }

    pub(super) fn peer_ack(&mut self, imm: u32) {
        self.send.data_confirmed += u64::from(imm & 0xFFFF);
        self.send.ack_confirmed += u64::from(imm >> 16);
    }

    /// Completed locally AND acknowledged by the peer; publishing only one
    /// side would reuse registered buffers or peer receive slots too early.
    pub(super) fn finished_data(&self) -> u64 {
        self.send.data_completed.min(self.send.data_confirmed)
    }

    /// A full window of locally completed DATA cannot wait for a batching
    /// threshold. Smaller tails may legitimately wait for a keepalive.
    pub(super) fn ack_progress(&self) -> (bool, u64) {
        let confirmed = self.send.data_confirmed;
        (
            self.send.data_completed.saturating_sub(confirmed) >= u64::from(self.send_window),
            confirmed,
        )
    }

    /// Only a queued DATA SEND that actually failed to acquire a credit starts
    /// this timer. An idle QP can legitimately go much longer without an ACK.
    pub(super) fn should_warn_blocked_send(&mut self, now: Instant) -> bool {
        let since = self.send_blocked_since.get_or_insert(now);
        if now.duration_since(*since) < STALL_DELAY {
            return false;
        }
        *since = now;
        true
    }

    pub(super) fn queued_send_admitted(&mut self) {
        self.send_blocked_since = None;
    }

    /// Called only when a due ACK could neither piggyback nor post.
    pub(super) fn should_warn_blocked_ack(&mut self, now: Instant) -> bool {
        let data = self.pending_data();
        if data < self.ack_threshold {
            return false;
        }
        // With W=2 a single DATA SEND can be unsignaled. If only the
        // reserve blocks us, allow the peer time to return its ACK credit
        // on a keepalive. A full DATA window always has a signaled tail.
        let delay = if self.send_window == 2 && data == 1 && self.has_ack_credit(0) {
            ACK_KEEPALIVE + STALL_DELAY
        } else {
            STALL_DELAY
        };
        let since = self.ack_blocked_since.get_or_insert(now);
        if now.duration_since(*since) < delay {
            return false;
        }
        *since = now;
        true
    }

    fn pending_data(&self) -> u64 {
        self.recv.data_received - self.recv.data_acked
    }

    /// ACK deltas are encoded in two 16-bit immediate-data fields. A large
    /// window may need multiple ACKs; unencoded credits stay in the ledger.
    /// `keepalive` clears the idle timer only once autonomous sends are
    /// released; data and ACK thresholds still publish pending deltas, which
    /// cannot exist before the peer sends.
    /// Under receive pressure leave DATA pending but keep ACK credits
    /// moving in both directions, including on a full DATA window.
    pub(super) fn due_ack(&self, now: Instant, keepalive: bool, data_ready: bool) -> Option<u32> {
        let data = if data_ready { self.pending_data() } else { 0 };
        let acks = self.recv.ack_received - self.recv.ack_acked;
        if data >= self.ack_threshold
            // Returning every lone ACK would start an endless exchange.
            || acks >= (self.ack_limit / 2).clamp(2, ACK_COUNTER_MAX)
            // With two credits the peer may already be down to its reserve
            // after just one ACK. Return it if our own DATA needs confirmation.
            // A full window always includes a signaled tail. Once DATA is
            // confirmed this trigger stops, even on a one-entry window.
            || (self.ack_limit == 2 && acks != 0
                && self.send.data_completed > self.send.data_confirmed)
            || (keepalive && now.duration_since(self.last_ack) >= ACK_KEEPALIVE)
        {
            Some(((acks.min(ACK_COUNTER_MAX) as u32) << 16) | data.min(ACK_COUNTER_MAX) as u32)
        } else {
            None
        }
    }

    /// Commit only the credits successfully posted, including piggybacked ACKs.
    pub(super) fn mark_acked(&mut self, imm: u32, now: Instant) {
        self.recv.data_acked += u64::from(imm & 0xFFFF);
        self.recv.ack_acked += u64::from(imm >> 16);
        self.last_ack = now;
        self.ack_blocked_since = None;
    }

    pub(super) fn can_submit_ack(&self, imm: u32) -> bool {
        // The last peer credit must return at least one standalone ACK
        // credit in the opposite direction. Otherwise simultaneous DATA
        // bursts can exhaust both ACK windows, with no way to reopen them.
        self.has_ack_credit(u64::from(imm >> 16 == 0))
    }

    fn has_ack_credit(&self, reserve: u64) -> bool {
        // A late local CQE still counts against the full CQ reservation.
        self.send.ack_submitted < self.send.ack_completed + self.ack_limit
            && self.send.ack_submitted < self.send.ack_confirmed + self.ack_limit - reserve
    }

    /// A rejected post produces neither CQE nor peer ACK. Settle both sides
    /// immediately so it cannot keep teardown waiting for nonexistent work.
    pub(super) fn ack_posted(&mut self, success: bool) {
        self.send.ack_submitted += 1;
        if !success {
            self.send.ack_completed += 1;
            self.send.ack_confirmed += 1;
        }
    }

    /// Data sends are reclaimed separately after the QP has finished flushing:
    /// successful unsignaled SENDs do not have individual CQEs to count here.
    pub(super) fn flushed(&self) -> bool {
        self.send.ack_submitted == self.send.ack_completed
            && self.recv.submitted == self.recv.completed
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn receive_pressure_holds_data_credits_without_blocking_peer_acks() {
        let now = Instant::now();
        let mut flow = FlowControl::new(4, 8, now);
        for _ in 0..4 {
            flow.received_data();
        }
        assert_eq!(flow.due_ack(now, true, false), None);
        flow.received_ack();
        flow.received_ack();
        let ack = flow.due_ack(now, true, false).unwrap();
        assert_eq!(ack, 2 << 16);
        flow.mark_acked(ack, now);
        assert_eq!(flow.due_ack(now + ACK_KEEPALIVE, true, false), Some(0));
        assert_eq!(flow.due_ack(now, true, true), Some(4));
        flow.mark_acked(4, now);
        assert_eq!(flow.due_ack(now, true, true), None);
    }

    #[test]
    fn queued_send_warnings_start_at_the_first_blocked_attempt() {
        let start = Instant::now();
        let mut flow = FlowControl::new(4, 0, start);
        let after_idle = start + 10 * STALL_DELAY;
        assert!(!flow.should_warn_blocked_send(after_idle));
        assert!(flow.should_warn_blocked_send(after_idle + STALL_DELAY));
        assert!(!flow.should_warn_blocked_send(after_idle + STALL_DELAY));
        flow.queued_send_admitted();
        let next = after_idle + 4 * STALL_DELAY;
        assert!(!flow.should_warn_blocked_send(next));
        assert!(flow.should_warn_blocked_send(next + STALL_DELAY));
    }

    #[test]
    fn only_a_locally_completed_full_window_requires_prompt_ack_progress() {
        let mut flow = FlowControl::new(4, 0, Instant::now());
        flow.data_completed_n(3);
        assert_eq!(flow.ack_progress(), (false, 0));
        flow.data_completed();
        assert_eq!(flow.ack_progress(), (true, 0));
        flow.peer_ack(1 << 16);
        assert_eq!(flow.ack_progress(), (true, 0));
        flow.peer_ack(1);
        assert_eq!(flow.ack_progress(), (false, 1));
    }

    #[test]
    fn credits_wait_for_both_local_completion_and_peer_ack() {
        let mut flow = FlowControl::new(4, 0, Instant::now());
        flow.data_completed();
        assert_eq!(flow.finished_data(), 0);
        flow.peer_ack(2);
        assert_eq!(flow.finished_data(), 1);
        flow.data_completed();
        assert_eq!(flow.finished_data(), 2);
    }

    #[test]
    fn ack_cadence_scales_with_the_negotiated_window() {
        let now = Instant::now();
        for window in [1, 2, 4, 8, 32, 128] {
            let mut flow = FlowControl::new(window, 0, now);
            for _ in 0..(window / 2).max(1) - 1 {
                flow.received_data();
                assert_eq!(flow.due_ack(now, true, true), None);
            }
            flow.received_data();
            let ack = flow
                .due_ack(now, true, true)
                .expect("ACK must precede window exhaustion");
            flow.mark_acked(ack, now);
            assert_eq!(flow.due_ack(now, true, true), None);
            assert_eq!(flow.due_ack(now + ACK_KEEPALIVE, true, true), Some(0));
        }
    }

    #[test]
    fn keepalive_waits_until_autonomous_sends_are_released() {
        let now = Instant::now();
        let flow = FlowControl::new(4, 4, now);
        // Allow physical setup to finish before sending any keepalives.
        assert_eq!(flow.due_ack(now + ACK_KEEPALIVE, false, true), None);
        assert_eq!(flow.due_ack(now + ACK_KEEPALIVE, true, true), Some(0));
    }

    #[test]
    fn received_data_publishes_credit_before_keepalives_are_released() {
        let now = Instant::now();
        let mut flow = FlowControl::new(4, 4, now);
        for _ in 0..2 {
            flow.received_data();
        }
        // Physical setup can send data before publication. Its credit must
        // be published even while the idle keepalive remains gated.
        assert_eq!(flow.due_ack(now, false, true), Some(2));
    }

    #[test]
    fn single_keepalive_does_not_start_standalone_ack_ping_pong() {
        let now = Instant::now();
        let mut sender = FlowControl::new(1, 2, now);
        let mut receiver = FlowControl::new(1, 2, now);
        sender.ack_posted(true);
        sender.ack_completed();
        receiver.received_ack();
        receiver.peer_ack(0);

        assert!(receiver.can_submit_ack(1 << 16));
        assert_eq!(receiver.due_ack(now, true, true), None);
        assert!(sender.can_submit_ack(1 << 16));
        assert!(!sender.can_submit_ack(0));
    }

    #[test]
    fn one_entry_data_window_is_acknowledged_without_waiting_for_a_second_ack() {
        let now = Instant::now();
        let mut client = FlowControl::new(1, 2, now);
        let mut server = FlowControl::new(1, 2, now);
        client.ack_posted(true);
        client.ack_completed();
        server.received_ack();
        assert_eq!(server.due_ack(now, true, true), None);

        // The first data message must return its window credit immediately,
        // carrying the pending keepalive confirmation in the same ACK.
        server.received_data();
        let ack = server
            .due_ack(now, true, true)
            .expect("the one-entry window is full");
        assert_eq!(ack, (1 << 16) | 1);
        assert!(server.can_submit_ack(ack));
        server.ack_posted(true);
        server.mark_acked(ack, now);
        client.data_completed();
        client.peer_ack(ack);
        assert_eq!(client.finished_data(), 1);
        assert_eq!(server.due_ack(now, true, true), None);
        assert!(
            client.can_submit_ack(0),
            "keepalive credit was not restored"
        );
        client.ack_posted(true);
        assert!(!client.can_submit_ack(0));
        assert!(client.can_submit_ack(1 << 16));
    }

    #[test]
    fn standalone_acks_need_both_completion_and_confirmation_to_reuse_capacity() {
        for window in [1, 2, 4, 8, 32, 128] {
            let mut flow = FlowControl::new(window, 0, Instant::now());
            let grant = 1 << 16;
            for _ in 1..FlowControl::ack_limit(window) {
                assert!(flow.can_submit_ack(0));
                flow.ack_posted(true);
            }
            assert!(!flow.can_submit_ack(0));
            assert!(!flow.can_submit_ack(1));
            assert!(flow.can_submit_ack(grant));
            flow.ack_posted(true);
            assert!(!flow.can_submit_ack(grant));
            flow.ack_completed();
            assert!(!flow.can_submit_ack(grant));
            flow.peer_ack(grant);
            assert!(flow.can_submit_ack(grant));
            flow.ack_posted(true);
            flow.peer_ack(grant);
            assert!(!flow.can_submit_ack(grant));
            flow.ack_completed();
            assert!(flow.can_submit_ack(grant));
        }
    }

    fn post_due(flow: &mut FlowControl, now: Instant) -> Option<u32> {
        let imm = flow.due_ack(now, true, true)?;
        if !flow.can_submit_ack(imm) {
            return None;
        }
        flow.ack_posted(true);
        flow.mark_acked(imm, now);
        flow.ack_completed();
        Some(imm)
    }

    #[test]
    fn keepalive_can_spend_the_reserve_only_when_confirming_a_peer_ack() {
        let now = Instant::now();
        let mut flow = FlowControl::new(2, 4, now);
        assert_eq!(post_due(&mut flow, now + ACK_KEEPALIVE), Some(0));
        let next = now + ACK_KEEPALIVE * 2;
        assert_eq!(flow.due_ack(next, true, true), Some(0));
        assert_eq!(post_due(&mut flow, next), None);
        assert!(!flow.should_warn_blocked_ack(next));
        assert!(!flow.should_warn_blocked_ack(next + STALL_DELAY));

        // One crossed ACK alone is below the threshold. The timer can
        // now send its confirmation using the last peer credit.
        let crossed = next + STALL_DELAY;
        flow.received_ack();
        assert_eq!(flow.due_ack(crossed, false, true), None);
        assert_eq!(post_due(&mut flow, crossed), Some(1 << 16));
        assert_eq!(flow.due_ack(crossed, true, true), None);
    }

    #[test]
    fn reserve_deferral_allows_time_for_the_peers_keepalive() {
        let now = Instant::now();
        let mut flow = FlowControl::new(2, 4, now);
        flow.received_data();
        assert_eq!(post_due(&mut flow, now), Some(1));
        flow.received_data();
        assert_eq!(post_due(&mut flow, now), None);
        assert!(!flow.should_warn_blocked_ack(now));
        assert!(!flow.should_warn_blocked_ack(now + STALL_DELAY));
        assert!(!flow.should_warn_blocked_ack(now + ACK_KEEPALIVE));
        assert!(flow.should_warn_blocked_ack(now + ACK_KEEPALIVE + STALL_DELAY));
    }

    #[test]
    fn missing_local_completions_get_no_keepalive_grace() {
        let now = Instant::now();
        let mut flow = FlowControl::new(2, 4, now);
        for _ in 0..2 {
            flow.ack_posted(true);
            flow.peer_ack(1 << 16);
        }
        flow.received_data();
        assert_eq!(post_due(&mut flow, now), None);
        assert!(!flow.should_warn_blocked_ack(now));
        assert!(flow.should_warn_blocked_ack(now + STALL_DELAY));
    }

    #[test]
    fn full_data_window_warns_only_after_continuous_blocking() {
        let now = Instant::now();
        for window in [1, 2] {
            let mut flow = FlowControl::new(window, 4, now);
            let idle = now + ACK_KEEPALIVE;
            assert_eq!(post_due(&mut flow, idle), Some(0));
            let blocked = idle + ACK_KEEPALIVE;
            for _ in 0..window {
                flow.received_data();
            }
            assert_eq!(post_due(&mut flow, blocked), None);
            assert!(!flow.should_warn_blocked_ack(blocked));
            let warning = blocked + STALL_DELAY;
            assert!(flow.should_warn_blocked_ack(warning));
            assert!(!flow.should_warn_blocked_ack(warning + Duration::from_millis(100)));

            // A piggybacked ACK ends the stall. The next blocked ACK
            // gets its own delay, even if the connection has been idle.
            flow.mark_acked(window, warning);
            for _ in 0..window {
                flow.received_data();
            }
            assert!(!flow.should_warn_blocked_ack(warning + ACK_KEEPALIVE));
        }
    }

    #[test]
    fn crossed_data_bursts_cannot_exhaust_both_standalone_ack_windows() {
        let now = Instant::now();
        let mut peers = [FlowControl::new(2, 4, now), FlowControl::new(2, 4, now)];
        // Both sides have already posted two DATA WRs. Process one receive
        // at a time before the crossed standalone ACKs reach either poller.
        for peer in &mut peers {
            peer.data_completed_n(2);
            peer.received_data();
            assert_eq!(post_due(peer, now), Some(1));
            peer.received_data();
            assert_eq!(post_due(peer, now), None);
        }
        for peer in &mut peers {
            peer.received_ack();
            peer.peer_ack(1);
            assert_eq!(post_due(peer, now), Some((1 << 16) | 1));
        }
        for peer in &mut peers {
            peer.received_ack();
            peer.peer_ack((1 << 16) | 1);
            assert_eq!(peer.finished_data(), 2);
            assert_eq!(post_due(peer, now), None);
        }
    }

    #[test]
    fn blocked_data_always_progresses_and_pure_ack_traffic_stops() {
        let now = Instant::now();
        for window in [1, 2, 3, 4, 5, 8, 16, 32] {
            let limit = u64::from(FlowControl::ack_limit(window));
            for a in 0..=limit {
                for b in 0..=limit {
                    // At rest the last standalone ACK that consumed a
                    // reserve must have returned an opposite credit.
                    if a == limit && b == limit {
                        continue;
                    }
                    for duplex in [false, true] {
                        let mut peers = [a, b].map(|outstanding| {
                            let mut flow = FlowControl::new(window, 0, now);
                            flow.send.ack_submitted = outstanding;
                            flow.send.ack_completed = outstanding;
                            flow
                        });
                        peers[0].recv.ack_received = b;
                        peers[1].recv.ack_received = a;
                        let data = [
                            u64::from(window),
                            if duplex { u64::from(window) } else { 0 },
                        ];
                        for (i, count) in data.into_iter().enumerate() {
                            peers[i].send.data_completed = count;
                            peers[1 - i].recv.data_received = count;
                        }
                        // Allow simultaneous posts. No piggyback, fresh
                        // DATA or passage of time may rescue a stalled QP.
                        for round in 0.. {
                            assert!(round < 16, "ACK loop at W={window} a={a} b={b}");
                            let replies = peers.each_mut().map(|p| post_due(p, now));
                            if replies == [None, None] {
                                break;
                            }
                            for (i, reply) in replies.into_iter().enumerate() {
                                if let Some(imm) = reply {
                                    peers[1 - i].received_ack();
                                    peers[1 - i].peer_ack(imm);
                                }
                            }
                        }
                        assert_eq!(
                            peers.each_ref().map(FlowControl::finished_data),
                            data,
                            "stalled at W={window} a={a} b={b} duplex={duplex}"
                        );
                    }
                }
            }
        }
    }

    #[test]
    fn failed_ack_posts_and_flushed_receives_do_not_block_teardown() {
        let mut flow = FlowControl::new(4, 2, Instant::now());
        flow.ack_posted(false);
        flow.receive_completed();
        assert!(!flow.flushed());
        flow.receive_completed();
        assert!(flow.flushed());
    }

    #[test]
    fn large_ack_deltas_preserve_credits_across_multiple_wire_messages() {
        let now = Instant::now();
        let mut flow = FlowControl::new(u32::MAX, 0, now);
        flow.recv.data_received = ACK_COUNTER_MAX + 7;
        flow.recv.ack_received = ACK_COUNTER_MAX + 11;
        let first = flow.due_ack(now, true, true).unwrap();
        assert_eq!(first, u32::MAX);
        flow.mark_acked(first, now);
        let second = flow.due_ack(now + ACK_KEEPALIVE, true, true).unwrap();
        assert_eq!(second, (11 << 16) | 7);
        flow.mark_acked(second, now + ACK_KEEPALIVE);
        assert_eq!(flow.pending_data(), 0);
        assert_eq!(flow.recv.ack_received, flow.recv.ack_acked);
    }
}
