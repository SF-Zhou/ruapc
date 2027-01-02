# RuaPC wire codecs

`ruapc-wire` encodes RPC messages, transport frames and local manager IPC.
It needs no async executor, verbs library or transport feature. The
[`ruapc` runtime](https://github.com/SF-Zhou/ruapc/blob/main/DESIGN.md#message-ownership-and-framing) owns
`Message` and `Payload` storage and converts `CodecError` into RPC errors.

## Metadata and payloads

Build a request with `MsgMeta::request(method, msgid, format)` and set its
budget with `with_timeout_ms`. The default zero budget expires on arrival.
Metadata uses named-field MessagePack. `MsgMeta::payload_format()` selects
MessagePack or JSON for the payload.

- `method` is a UTF-8 string on the wire and a shared `MethodName` in Rust.
  The [service macro and router](https://github.com/SF-Zhou/ruapc/blob/main/docs/builtin-services.md#discovery-and-dispatch)
  enforce service naming rules. The codec preserves the name as supplied.
- `metadata` carries application fields and an optional
  [managed callback parent](https://github.com/SF-Zhou/ruapc/blob/main/DESIGN.md#message-ownership-and-framing).
  `MsgMeta::set_parent_msgid(id)` writes the `u64` directly to the reserved
  `ruapc-parent` entry. Zero is valid. `MsgMeta::clear_parent_msgid()` removes
  the key and `MsgMeta::parent_msgid()` then returns `None`.
  Application lookups and iteration exclude this entry.
  The field is omitted when both the application fields and parent are absent.
  Each key is a MessagePack string and each value is MessagePack binary, even
  when the payload uses JSON. Decoding rejects duplicate keys. The sorted
  map doubles as the encoded representation for ordinary messages and
  fixed IPC submissions. `AppMetadata::encoded_len()` gives the encoded size
  of the application map alone and returns zero when it is empty. See the
  [type documentation](https://github.com/SF-Zhou/ruapc/blob/main/ruapc-wire/src/app_metadata.rs)
  for key syntax and limits.
- `read_regions` describes each readable buffer in order. `write_len` gives
  only the total writable bytes. Zero omits the field. The sender keeps
  destination boundaries, addresses and keys local.
- `request.response_to(kind)` preserves the ID, codec, RDMA routing and
  extension bits while dropping request-only fields. Use `ReplyKind::Application`
  for handler results, including errors, and `ReplyKind::FrameworkError`
  for runtime errors.

## Encoding and decoding

`MsgMeta::serialize_to` calls `SendMsg::prepare`, appends metadata and payload,
then calls `finish` to backfill lengths. The built-in `BytesMut` and
`ruapc_bufpool::Buffer` implementations reset the length to zero without
erasing old bytes or releasing capacity. They validate offsets and require a
nonempty metadata section whose length fits in a `u32`.
Discard partially written content after an error.

RuaPC's stream frames, direct RDMA and Linux SDK body writers, and
`serialize_to` with a `Buffer` or `BytesMut` use `PatchablePayload`.
For a MessagePack sequence or map whose element count is unknown to Serde
(including a flattened struct), `encode_patchable` reserves a five-byte
`array32` or `map32` header. It writes each element through the destination's
normal size and capacity checks and fills the count when the container ends.
The count can span a block boundary. Known-length containers use the usual
named MessagePack encoding. For `collect_str(Display)`, the encoder keeps up
to 255 UTF-8 bytes on the stack for the short string encodings. Longer
formatted strings stream into the destination with a five-byte `str32`
header. Each header counts toward the body limit.

The general `EncodePayload::encode_payload` accepts append-only writers and
uses the stock codec. On those writers, rmp-serde can buffer an entire
unknown-length container and Serde can format a complete `collect_str` value
in memory before writing it. A transport budget covers its own output
allocations. Flattening an externally tagged tuple or struct variant can
stage the fields of that variant before the encoder sees them. Custom
`Serialize` implementations can also allocate independently.

`parse_body` returns owned metadata and a payload offset into the caller's
storage. The declared metadata section must contain one complete MessagePack
value with no trailing bytes. `parse_body_with` passes a nonempty method name borrowed from the
frame to a resolver. Return an existing handle or copy the name with
`name.into()`. Empty and omitted names skip the resolver.

`deserialize_payload(bytes, format)` decodes one slice.
`deserialize_payload_segments(segments, format)` reads a value across ordered
fragments, even when a field spans several fragments. Both require a single
complete value and reject trailing MessagePack bytes or trailing JSON
non-whitespace. Both treat an empty payload as JSON `null`.
MessagePack decoding applies `MAX_DECODE_DEPTH` (128) to
metadata, payloads, data heads and IPC controls. `serde_json` enforces the
same nesting limit for JSON payloads.

When decoding a segmented MessagePack string into an owned `String`, the
reader collects the whole field into a temporary buffer and Serde copies it
into the output string. The encoded blocks, temporary field and owned output
can all be live at once. The largest individual field determines how much
string scratch the reader needs, even when that field spans many 4 MiB blocks.
The contiguous MessagePack decoder borrows the field from its input while
constructing the owned string.

Storage hooks and frame callbacks use static dispatch. Their error types
must implement `From<CodecError>`. A callback error stops decoding and
propagates unchanged. Earlier callbacks may already have run.

## Transport frames

The [wire format](https://github.com/SF-Zhou/ruapc/blob/main/DESIGN.md#message-ownership-and-framing) defines the
layouts, carrier rules and batch limits. Choose the API by input or storage.

| Operation | API |
|---|---|
| Encode a complete message frame | `frame::encode` returns `Bytes`. `frame::encode_with_reservation` reserves wire bytes before growth and returns `BytesMut` for direct writes or batching |
| Copy a pre-encoded payload into a new frame | Pass `EncodedPayload` to `frame::encode_with_reservation`. The caller must match the codec to the metadata |
| Append a frame to a `Buffer` | Call `set_len(0)` on a fresh allocation. `frame::append_message` restores the previous length on failure |
| Frame an encoded payload in place | `frame::prepend_message` returns `Ok(None)` for insufficient headroom and leaves the payload intact |
| Backfill the outer header | `frame::encode_header` validates the complete frame size |
| Parse an incremental `BytesMut` | `frame::parse_frame` reports missing bytes with `Parsed::Incomplete` |
| Decode successive `Bytes` chunks | `FrameDecoder::decode_frame` buffers partial messages and data heads. `has_partial()` reports whether any such bytes remain |
| Decode complete message aggregates | `frame::decode_frames` borrows the input handle and `decode_owned_frames` takes it by value |

For stream data frames, `encode_data_head` writes the prefix and named-field
MessagePack head. Send the raw bytes next. The head is limited to 64 KiB
and the data to 1 MiB. Explicit writes carry at most 1024 `DataRange` pairs
encoded as `[offset, len]`. Their lengths must sum to the raw byte count.

**Consume the raw bytes before decoding another frame.** Both `parse_frame`
and `decode_frame` return `Frame::Data` as soon as the head is complete.
The caller takes the indicated byte count, possibly across chunks.
`parse_message`, `FrameDecoder::decode` and the aggregate decoders reject
data frames. The runtime checks the [target and placement](https://github.com/SF-Zhou/ruapc/blob/main/docs/remote-memory.md#stream-transports-data-frames).

### RDMA remote bodies

Large bodies use two runtime-private, path-bound RPC methods in ordinary
`RUA!` frames. Both are always inline and use MessagePack. A single RDMA
SEND can pack these frames with application requests and responses.

- `RdmaDelivery/deliver` advertises the serialized body's ordered registered
  regions as the outer request's read attachment. Its payload contains the
  inner `MsgMeta` and a 64-bit encoded length. The inner message retains its
  own codec, ID, parent, binding and application attachments.
- `RdmaDelivery/validate` checks that same delivery ID after all READs
  complete. Both methods identify their replies by method and outer ID.
  The final delivery response records handoff, discard, or explicit refusal
  before READ. The business response uses the inner message ID.

See the [runtime ownership protocol](https://github.com/SF-Zhou/ruapc/blob/main/docs/safe-boundaries.md#large-payload-source-ownership)
for source retirement and [capacity](https://github.com/SF-Zhou/ruapc/blob/main/docs/rdma-capacity.md#large-payload-admission-and-cleanup)
for the inline descriptor limit.

## Local manager IPC

`ipc::header` and `ipc::decode` frame named MessagePack controls and inline
payload bytes. An ordinary frame accepts up to 4 MiB of inline payload.
Linux `ipc::BodyDecoder` accepts extended bodies above that limit and up to
4 GiB, and `ipc::decode_frame` also recognizes binary
[ring descriptors](https://github.com/SF-Zhou/ruapc/blob/main/docs/rdma-manager.md#data-flow-and-resource-sizing).
The payload retains its original encoding. Named calls and template submissions
carry application metadata and RDMA QoS on each `Submission`. A template
can serve calls with different fields and QoS pairs. Its index in
`Descriptor::Submit` must fit in one byte.

Use `request.make_reply_header(kind)` to answer a callback. To forward a
reply, `reply.reply_header()` preserves its original header byte. Requests
and messages with missing or conflicting direction bits return `None`.
IPC reply descriptors and named callback responses check the same direction
when decoded.

Run `cargo test -p ruapc-wire` for standalone tests. The
[codec benchmark](https://github.com/SF-Zhou/ruapc/blob/main/docs/benchmark.md#wire-codecs) measures the public APIs.

Run `RUAPC_CODEC_BENCH_FILTER=metadata/ cargo bench -p ruapc-wire --bench codec`
to measure application metadata construction, lookup, request header codecs
and Linux IPC `Submit` descriptors.
