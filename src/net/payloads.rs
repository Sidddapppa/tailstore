use crate::data::shard;


/// file_hash and idx are used in the header to identify the shard
/// remote_uri and data are streamed
struct Shard {
    file_hash: [u8; shard::HASH_LENGTH],
    idx: u32,
    remote_uri: &str
    data: &'a [u8],
}

impl Shard {
    const HEADER_SIZE: usize = shard::HASH_LENGTH + std::mem::size_of::<u32>();

    fn encode_header(&self) -> [u8; Self::HEADER_SIZE] {
        let mut buf = [0_u8; Self::HEADER_SIZE];
        buf[..shard::HASH_LENGTH].copy_from_slice(&self.file_hash);
        buf[shard::HASH_LENGTH..].copy_from_slice(&self.idx.to_le_bytes);
        buf
    }
}

#[derive(serde)]
struct Status {
    target_id: &str,
    capacity_bytes: u64,
    used_bytes: u64,
    availability: shard::Availability
}
