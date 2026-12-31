//! Device-free measurements through the wire crate's public APIs.
//!
//! Run with `cargo bench -p ruapc-wire --bench codec`. Each selected case uses
//! `RUAPC_CODEC_BENCH_WARMUP` warmups (default 1,000), followed by
//! `RUAPC_CODEC_BENCH_ITERS` measured operations (default 100,000).
//! `RUAPC_CODEC_BENCH_FILTER` optionally selects a case-name substring.
//!
//! Fixtures and correctness checks are outside timing. Message encoding
//! allocates and grows the final frame per operation. Message decoding clones
//! a pre-encoded body, parses borrowed bytes, and advances the owned
//! byte view to the payload. It includes metadata/payload allocations and
//! their destruction; it excludes stream-header parsing. Chunk decoding creates
//! a fresh decoder each time: whole frames share input storage, split headers
//! allocate only partial-header storage, and split bodies use the decoder's
//! actual assembly allocation and copies. Input chunks are cloned without
//! copying their bytes. Every case includes destruction of its outputs.
//! RDMA decoding measures one four-frame aggregate per operation, without
//! parsing RPC metadata, collecting frames or posting work.
//! Metadata codecs reuse header buffers and omit the payload. Request decoding
//! reuses a resolved method handle. Linux also measures IPC Submit descriptors.
//! Times are wall time per operation, not latency distributions or RPC timings.

use std::{
    hint::black_box,
    mem::{size_of, size_of_val},
    time::Instant,
};

use bytes::{Buf, Bytes, BytesMut};
use ruapc_bufpool::{MemoryKey, RemoteBufferInfo};
use ruapc_wire::{
    AppMetadata, CodecError, EncodedPayload, MsgMeta, PayloadFormat, deserialize_payload, frame,
    parse_body, parse_body_with,
};

// Measurements pin jemalloc as the process allocator so samples are comparable
// across hosts; see docs/benchmark.md#allocator.
#[global_allocator]
static GLOBAL: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

const STREAM_HEADER_LEN: usize = 8;
const AGGREGATE_FRAMES: usize = 4;

struct Config {
    iters: usize,
    warmup: usize,
    filter: Option<String>,
}

impl Config {
    fn from_env() -> Self {
        let iters = read_usize("RUAPC_CODEC_BENCH_ITERS", 100_000);
        assert!(iters > 0, "RUAPC_CODEC_BENCH_ITERS must be nonzero");
        Self {
            iters,
            warmup: read_usize("RUAPC_CODEC_BENCH_WARMUP", 1_000),
            filter: optional_env("RUAPC_CODEC_BENCH_FILTER"),
        }
    }

    fn measure(&self, name: &str, mut operation: impl FnMut()) -> usize {
        if self
            .filter
            .as_deref()
            .is_some_and(|filter| !name.contains(filter))
        {
            return 0;
        }
        for _ in 0..self.warmup {
            operation();
        }
        let start = Instant::now();
        for _ in 0..self.iters {
            operation();
        }
        #[allow(clippy::cast_precision_loss)]
        let ns_per_op = start.elapsed().as_secs_f64() * 1e9 / self.iters as f64;
        println!("{name:<35} {ns_per_op:>10.2} ns/op");
        1
    }
}

fn optional_env(name: &str) -> Option<String> {
    match std::env::var(name) {
        Ok(value) => Some(value),
        Err(std::env::VarError::NotPresent) => None,
        Err(error) => panic!("invalid {name}: {error}"),
    }
}

fn read_usize(name: &str, default: usize) -> usize {
    optional_env(name).map_or(default, |value| {
        value
            .parse()
            .unwrap_or_else(|_| panic!("{name} must be a nonnegative integer"))
    })
}

fn metadata(msgpack: bool) -> MsgMeta {
    MsgMeta::request(
        "Echo/echo".into(),
        42,
        PayloadFormat::from_use_msgpack(msgpack),
    )
    .with_timeout_ms(1_500)
}

fn benchmark_messages(config: &Config) -> usize {
    let mut cases = 0;
    for (format, msgpack) in [("msgpack", true), ("json", false)] {
        let meta = metadata(msgpack);
        for size in [16, 4096] {
            let payload = "x".repeat(size);
            let encoded = frame::encode(&meta, &payload).unwrap();
            let body = encoded.slice(STREAM_HEADER_LEN..);
            let mut owned = body.clone();
            let (parsed_meta, payload_offset) = parse_body(&owned).unwrap();
            owned.advance(payload_offset);
            assert_eq!(parsed_meta, meta);
            assert_eq!(
                deserialize_payload::<String>(&owned, parsed_meta.payload_format()).unwrap(),
                payload
            );
            drop(parsed_meta);
            drop(owned);

            cases += config.measure(&format!("encode/{format}/{size}B"), || {
                drop(black_box(
                    frame::encode(black_box(&meta), black_box(&payload)).unwrap(),
                ));
            });
            cases += config.measure(&format!("decode/{format}/{size}B"), || {
                let mut owned = black_box(body.clone());
                let (parsed_meta, payload_offset) = parse_body(&owned).unwrap();
                owned.advance(payload_offset);
                let decoded =
                    deserialize_payload::<String>(&owned, black_box(&parsed_meta).payload_format())
                        .unwrap();
                drop(black_box(decoded));
                drop(parsed_meta);
                drop(owned);
            });
        }
    }
    cases
}

fn build_metadata(keys: &[String], value: &[u8]) -> AppMetadata {
    let mut fields = AppMetadata::new();
    for key in keys {
        fields.insert(key, value).unwrap();
    }
    fields
}

fn benchmark_metadata(config: &Config) -> usize {
    let mut cases = 0;
    let mut keys = vec!["trace-id".to_owned()];
    keys.extend((1..16).map(|i| format!("field-{i:02}")));
    for (name, count, size) in [
        ("empty", 0, 0),
        ("trace-id", 1, 16),
        ("4x16B", 4, 16),
        ("16x16B", 16, 16),
        ("1x4096B", 1, 4096),
    ] {
        let keys = &keys[..count];
        let value = vec![0xab; size];
        let mut meta = MsgMeta::request(
            arcstr::literal!("Echo/echo"),
            42,
            PayloadFormat::MessagePack,
        )
        .with_timeout_ms(1_500);
        meta.metadata = build_metadata(keys, &value);
        assert_eq!(meta.metadata.len(), count);
        assert_eq!(
            meta.metadata.get("trace-id"),
            (count > 0).then_some(&value[..])
        );

        let mut body = BytesMut::new();
        meta.serialize_to(EncodedPayload(&[]), &mut body).unwrap();
        let (decoded, offset) = parse_body_with(&body, |name| {
            assert_eq!(name, meta.method.as_str());
            meta.method.clone()
        })
        .unwrap();
        assert_eq!(decoded, meta);
        assert_eq!(offset, body.len());
        drop(decoded);

        cases += config.measure(&format!("metadata/build/{name}"), || {
            let fields = build_metadata(black_box(keys), black_box(&value));
            drop(black_box(fields));
        });
        cases += config.measure(&format!("metadata/get/{name}"), || {
            let fields = black_box(&meta.metadata);
            let _ = black_box(fields.get(black_box("trace-id")));
        });
        cases += config.measure(&format!("metadata/request-encode/{name}"), || {
            black_box(&meta)
                .serialize_to(EncodedPayload(&[]), black_box(&mut body))
                .unwrap();
            black_box(&body[..]);
        });
        cases += config.measure(&format!("metadata/request-decode/{name}"), || {
            let parsed = parse_body_with(black_box(&body), |_| meta.method.clone()).unwrap();
            drop(black_box(parsed));
        });
        #[cfg(target_os = "linux")]
        {
            cases += benchmark_submit(config, name, &meta.metadata);
        }
    }
    cases
}

#[cfg(target_os = "linux")]
fn benchmark_submit(config: &Config, name: &str, fields: &AppMetadata) -> usize {
    use ruapc_wire::ipc::{Descriptor, Submission, parse_frame};

    // The IPC stream parser accepts both named controls and binary descriptors.
    #[derive(Debug, PartialEq, serde::Deserialize)]
    enum Control {
        Named,
        #[serde(skip)]
        Fixed(Descriptor),
    }

    impl From<Descriptor> for Control {
        fn from(item: Descriptor) -> Self {
            Self::Fixed(item)
        }
    }

    let descriptor = Descriptor::Submit {
        template: 1,
        request: Submission {
            id: 42,
            connect_by: 1_500_000,
            service_level: 0,
            traffic_class: 0,
            parent_deadline: None,
            shared: None,
            memory: None,
            metadata: fields.clone(),
        },
    };
    let len = descriptor.header_len().unwrap();
    let mut scratch = vec![0; len];
    let mut input = BytesMut::from(descriptor.encode(0, &mut scratch).unwrap());
    assert_eq!(
        parse_frame::<Control>(&mut input).unwrap().unwrap(),
        (Control::Fixed(descriptor.clone()), len..len)
    );

    let mut cases = config.measure(&format!("metadata/submit-encode/{name}"), || {
        let header = black_box(&descriptor)
            .encode(0, black_box(&mut scratch))
            .unwrap();
        black_box(header);
    });
    cases += config.measure(&format!("metadata/submit-decode/{name}"), || {
        let parsed = parse_frame::<Control>(black_box(&mut input))
            .unwrap()
            .unwrap();
        drop(black_box(parsed));
    });
    cases
}

fn benchmark_regions(config: &Config) -> usize {
    let mut cases = 0;
    let payload = "x".repeat(16);
    for count in [0_u64, 1, 16] {
        let mut meta = metadata(true);
        meta.read_regions = (0..count)
            .map(|index| RemoteBufferInfo {
                key: MemoryKey {
                    lkey: 0x1122_3344,
                    rkey: 0x5566_7788,
                },
                addr: 0x1000_0000 + index * 4096,
                len: 4096,
            })
            .collect();
        let write_len = count * 4096;
        meta.write_len = write_len;
        let encoded = frame::encode(&meta, &payload).unwrap();
        let body = encoded.slice(STREAM_HEADER_LEN..);
        let (parsed_meta, payload_offset) = parse_body(&body).unwrap();
        assert_eq!(parsed_meta, meta);
        assert_eq!(
            deserialize_payload::<String>(&body[payload_offset..], parsed_meta.payload_format())
                .unwrap(),
            payload
        );
        drop(parsed_meta);

        cases += config.measure(&format!("regions/encode/{count}+{write_len}B"), || {
            drop(black_box(
                frame::encode(black_box(&meta), black_box(&payload)).unwrap(),
            ));
        });
        cases += config.measure(&format!("regions/decode/{count}+{write_len}B"), || {
            let mut owned = black_box(body.clone());
            let (parsed_meta, payload_offset) = parse_body(&owned).unwrap();
            owned.advance(payload_offset);
            let decoded =
                deserialize_payload::<String>(&owned, black_box(&parsed_meta).payload_format())
                    .unwrap();
            drop(black_box(decoded));
            drop(parsed_meta);
            drop(owned);
        });
    }
    cases
}

fn decode_whole(encoded: &Bytes) -> Bytes {
    let mut decoder = frame::FrameDecoder::default();
    let mut input = encoded.clone();
    decoder.decode(black_box(&mut input)).unwrap().unwrap()
}

fn decode_split(first: &Bytes, rest: &Bytes) -> Bytes {
    let mut decoder = frame::FrameDecoder::default();
    let mut first = first.clone();
    let mut rest = rest.clone();
    drop(black_box(decoder.decode(black_box(&mut first)).unwrap()));
    decoder.decode(black_box(&mut rest)).unwrap().unwrap()
}

fn benchmark_chunks(config: &Config) -> usize {
    let encoded = frame::encode(&metadata(true), &"x".repeat(4096)).unwrap();
    let expected = encoded.slice(STREAM_HEADER_LEN..);
    let whole = decode_whole(&encoded);
    assert_eq!(whole, expected);
    assert_eq!(whole.as_ptr(), expected.as_ptr());
    drop(whole);

    let header_first = encoded.slice(..3);
    let header_rest = encoded.slice(3..);
    let split_header = decode_split(&header_first, &header_rest);
    assert_eq!(split_header, expected);
    assert_eq!(split_header.as_ptr(), expected.as_ptr());
    drop(split_header);

    let body_first = encoded.slice(..encoded.len() / 2);
    let body_rest = encoded.slice(encoded.len() / 2..);
    assert_eq!(decode_split(&body_first, &body_rest), expected);

    let mut cases = config.measure("chunks/whole/4096B", || {
        drop(black_box(decode_whole(black_box(&encoded))));
    });
    cases += config.measure("chunks/header_split/4096B", || {
        drop(black_box(decode_split(
            black_box(&header_first),
            black_box(&header_rest),
        )));
    });
    cases += config.measure("chunks/body_split/4096B", || {
        drop(black_box(decode_split(
            black_box(&body_first),
            black_box(&body_rest),
        )));
    });
    cases
}

fn benchmark_rdma(config: &Config) -> usize {
    let encoded = frame::encode(&metadata(true), &"x".repeat(16)).unwrap();
    let body = encoded.slice(STREAM_HEADER_LEN..);
    let mut aggregate = Vec::with_capacity(AGGREGATE_FRAMES * encoded.len());
    for _ in 0..AGGREGATE_FRAMES {
        aggregate.extend_from_slice(&encoded);
    }
    let aggregate = Bytes::from(aggregate);
    let mut decoded = 0;
    frame::decode_frames::<CodecError>(&aggregate, |message| {
        assert_eq!(message, body);
        decoded += 1;
        Ok(())
    })
    .unwrap();
    assert_eq!(decoded, AGGREGATE_FRAMES);

    config.measure("frame/decode/4_frames", || {
        frame::decode_frames::<CodecError>(black_box(&aggregate), |frame| {
            drop(black_box(frame));
            Ok(())
        })
        .unwrap();
    })
}

pub fn main() {
    let config = Config::from_env();
    println!(
        "Wire codecs: {} iterations, {} warmups; filter={:?}",
        config.iters, config.warmup, config.filter,
    );
    let layout = MsgMeta::default();
    println!(
        "Inline sizes: MsgMeta={} B, read_regions={} B, write_len={} B, RemoteBufferInfo={} B (heap allocations excluded).",
        size_of::<MsgMeta>(),
        size_of_val(&layout.read_regions),
        size_of_val(&layout.write_len),
        size_of::<RemoteBufferInfo>(),
    );
    println!(
        "Message encode includes final-frame allocation/growth/drop. Message decode includes owned decoding/drop."
    );
    println!("Metadata codecs reuse header buffers and omit the payload.");
    println!(
        "Chunk cases create a decoder per operation; only fragmented storage is allocated. RDMA op = four frames."
    );
    let cases = benchmark_messages(&config)
        + benchmark_metadata(&config)
        + benchmark_regions(&config)
        + benchmark_chunks(&config)
        + benchmark_rdma(&config);
    assert!(cases > 0, "RUAPC_CODEC_BENCH_FILTER matched no cases");
}
