struct ShardPayload {
    file_hash: [u8; shard::HASH_LENGTH],
    idx: u32,
    data: &'a [u8],
    remote_uri: &str
}

impl ShardPayload {
    const HEADER_SIZE: usize = shard::HASH_LENGTH + std::mem::size_of::<u32>();

    fn encoder_header(&self) -> [u8; Self::HEADER_SIZE] {
        let mut buf = [0_u8; Self::HEADER_SIZE];
        buf[..shard::HASH_LENGTH].copy_from_slice(&self.file_hash);
        buf[shard::HASH_LENGTH..].copy_from_slice(&self.idx.to_le_bytes);
        buf
    }
}

struct StatusPayload {
}
