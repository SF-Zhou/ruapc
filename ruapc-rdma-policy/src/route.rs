//! Compare active queue pairs in an established session.

/// A load sample for an active queue pair. Utilization is in units of 2^-32.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct RouteSample {
    /// A probe timed out or progress stalled.
    pub suspect: bool,
    /// Occupied or reserved pending SEND slots.
    pub queued: usize,
    /// No READ credit is available on the queue pair or device.
    pub read_exhausted: bool,
    /// Estimated service time, then time attributable to this queue pair.
    pub service: (u64, u64),
    /// SEND window utilization.
    pub send_pressure: u64,
    /// READ queue utilization.
    pub read_pressure: u64,
}

/// Lower cost wins. The default is the best possible rank.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord)]
pub struct RouteRank {
    suspect: bool,
    queued: usize,
    read_exhausted: bool,
    service: (u64, u64),
    pressure: u64,
}

impl RouteSample {
    /// Compare the greater queue utilization after health, backlog,
    /// READ availability and estimated service time.
    #[inline]
    pub fn rank(self) -> RouteRank {
        RouteRank {
            suspect: self.suspect,
            queued: self.queued,
            read_exhausted: self.read_exhausted,
            service: self.service,
            pressure: self.send_pressure.max(self.read_pressure),
        }
    }

    /// Rank the queue pair that delivered a request for its reply.
    /// Batched ACKs and selective completions can leave credits outstanding
    /// on an idle link. Discount SEND utilization for an immediate post
    /// while retaining READ pressure and all higher-priority costs.
    #[inline]
    pub fn ingress_rank(mut self) -> RouteRank {
        if self.queued == 0 && self.send_pressure < 1 << 32 {
            self.send_pressure = 0;
        }
        self.rank()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_a_reply_with_send_capacity_can_discount_outstanding_sends() {
        let idle = RouteRank::default();
        let mut sample = RouteSample::default();
        for used in [1, 1 << 30, (1 << 32) - 1] {
            sample.send_pressure = used;
            assert!(sample.rank() > idle);
            assert_eq!(sample.ingress_rank(), idle);
        }
        sample.queued = 1;
        assert_eq!(sample.ingress_rank(), sample.rank());
        sample.queued = 0;
        sample.send_pressure = 1 << 32;
        assert!(sample.ingress_rank() > idle);
        assert_eq!(sample.ingress_rank(), sample.rank());
    }

    #[test]
    fn locality_cannot_hide_read_pressure_rate_debt_or_a_suspect_route() {
        let residual = RouteSample {
            send_pressure: 1 << 31,
            ..Default::default()
        };
        let idle = RouteRank::default();
        for sample in [
            RouteSample {
                read_pressure: 1,
                ..residual
            },
            RouteSample {
                service: (1, 0),
                ..residual
            },
            RouteSample {
                read_exhausted: true,
                ..residual
            },
            RouteSample {
                queued: 1,
                ..residual
            },
            RouteSample {
                suspect: true,
                ..residual
            },
        ] {
            assert!(sample.ingress_rank() > idle);
        }
    }
}
