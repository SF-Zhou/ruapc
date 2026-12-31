# Time and size units

Write durations and byte limits as strings with units, including zero
(`"0s"` or `"0B"`). For example, this
[`ruapcd --config`](rdma-manager.md) file sets a 1 GiB pool and lets an
idle QoS session drain after one hour.

```json
{
  "buffer_pool_memory": "1GiB",
  "rdma_manager_watchdog": "30s",
  "rdma": {
    "connection": {
      "max_msg_size": "256KiB",
      "max_body_bytes": "64MiB",
      "max_inflight_large_bytes": "128MiB"
    },
    "polling": { "poll_spin": "50us", "dispatch_spin": "50us" },
    "peers": { "qos_idle_timeout": "1h" },
    "probe": { "interval": "1m", "timeout": "500ms" }
  }
}
```

For a [direct CLI client](cli.md), pass just the inner `rdma` object to
`--rdma-config`. Use `--pool-mem 1GiB` and `--timeout 2s` for the client's
pool and call budgets. The [demo](../ruapc-demo/README.md) also accepts
lists such as `--payload-size 16B,4KiB,1MiB`.

In the CLI and demo, `--pool-mem 0B` selects the library default. In JSON,
omit `buffer_pool_memory` for the default. An explicit limit must be positive.

## Choosing units

- Durations accept `ns`, `us`, `ms`, `s`, `m`, `h` and combinations such as
  `1h 30m`. The result must fit the setting's precision. A millisecond
  setting accepts `1.5s` and rejects `500us`. This avoids disabling a
  timeout by rounding it down to zero.
- Sizes use bytes. `1MiB` is 1,048,576 bytes and `1MB` is 1,000,000 bytes.
  Fractions such as `1.5GiB` must give a whole number of bytes. Use binary
  units for [pool alignment requirements](rdma-manager.md).
- Counts and ratios stay numeric. In particular, `connection.ack_timeout`
  is a hardware exponent and `send_signal_interval` counts sends.
- The Python benchmark drivers accept a single quantity like `90s` or
  `1.5m` for a duration. The [buffer benchmarks](benchmark.md) take a
  fixed choice of integer sizes.

## Rust settings

Serde resolves units once when loading the configuration. JSON time keys
omit the Rust field's `_ms` or `_us` suffix. The runtime stores integers
and the client's `timeout` and `connect_timeout` use `std::time::Duration`.
RPC headers, bootstrap messages, metrics and benchmark reports keep their
existing units.

When building a configuration in Rust, [`ruapc::units`](../ruapc/src/units.rs)
uses the destination field to infer the integer width. This example
requires the `rdma` feature.

```rust
use ruapc::{SocketPoolConfig, units};

fn config() -> Result<SocketPoolConfig, String> {
    let mut config = SocketPoolConfig {
        buffer_pool_memory: units::bytes("1GiB")?,
        ..Default::default()
    };
    let rdma = config.rdma.get_or_insert_with(Default::default);
    rdma.peers.qos_idle_timeout_ms = units::milliseconds("1h")?;
    rdma.polling.poll_spin_us = units::microseconds("50us")?;
    Ok(config)
}
```
