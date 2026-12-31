/// Select one of the fixed benchmark sizes using bytes or a unit such as KiB.
pub fn selected_size() -> Option<usize> {
    let value = match std::env::var("RUAPC_BENCH_SIZE") {
        Ok(value) => value,
        Err(std::env::VarError::NotPresent) => return None,
        Err(error) => panic!("invalid RUAPC_BENCH_SIZE: {error}"),
    };
    // These filters select exact fixture sizes. Avoid fractional-byte truncation.
    let size = value
        .parse::<bytesize::ByteSize>()
        .ok()
        .filter(|_| !value.contains('.') && value.contains(char::is_alphabetic))
        .and_then(|size| usize::try_from(size.as_u64()).ok())
        .expect("RUAPC_BENCH_SIZE must be an integer byte size such as 64KiB");
    Some(size)
}
