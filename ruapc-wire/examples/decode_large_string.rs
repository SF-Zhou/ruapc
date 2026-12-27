//! Compares the process memory needed to decode 65 MiB of MessagePack strings.
//! Run each input and field shape in a fresh process. See docs/benchmark.md.

use ruapc_wire::{
    BODY_CHUNK_SIZE, CodecResult, PayloadFormat, deserialize_payload, deserialize_payload_segments,
};
use serde::de::DeserializeOwned;
use std::time::Instant;

const TOTAL_BYTES: usize = 65 << 20;
const USAGE: &str = "usage: decode_large_string <contiguous|segmented> [single|many]";

fn decode<T: DeserializeOwned>(input: &[u8], segments: Option<&[&[u8]]>) -> CodecResult<T> {
    match segments {
        Some(parts) => deserialize_payload_segments(parts, PayloadFormat::MessagePack),
        None => deserialize_payload(input, PayloadFormat::MessagePack),
    }
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut args = std::env::args().skip(1);
    let segmented = match args.next().as_deref() {
        Some("contiguous") => false,
        Some("segmented") => true,
        _ => return Err(USAGE.into()),
    };
    let count = match args.next().as_deref() {
        None | Some("single") => 1,
        Some("many") => 65,
        _ => return Err(USAGE.into()),
    };
    if args.next().is_some() {
        return Err(USAGE.into());
    }
    let field_bytes = TOTAL_BYTES / count;

    // Build the str32 fields directly into their final allocation so source
    // strings do not contribute a separate allocation to the process peak.
    let mut input = Vec::with_capacity(TOTAL_BYTES + 5 * count + 3);
    if count > 1 {
        input.push(0xdc); // array16
        input.extend_from_slice(&(count as u16).to_be_bytes());
    }
    let fields_offset = input.len();
    for i in 0..count {
        input.push(0xdb); // str32
        input.extend_from_slice(&(field_bytes as u32).to_be_bytes());
        input.resize(input.len() + field_bytes, b'!' + i as u8);
    }
    let segments = segmented.then(|| input.chunks(BODY_CHUNK_SIZE).collect::<Vec<_>>());

    let start = Instant::now();
    let (elapsed, decoded) = if count == 1 {
        let value: String = decode(&input, segments.as_deref())?;
        (start.elapsed(), vec![value])
    } else {
        let values: Vec<String> = decode(&input, segments.as_deref())?;
        (start.elapsed(), values)
    };

    assert_eq!(decoded.len(), count);
    let encoded_fields = input[fields_offset..].chunks_exact(5 + field_bytes);
    for (index, (value, field)) in decoded.iter().zip(encoded_fields).enumerate() {
        assert!(
            value.as_bytes() == &field[5..],
            "decoded field {index} differs"
        );
    }
    println!("Decoded {count} × {field_bytes} bytes in {elapsed:?}");
    Ok(())
}
