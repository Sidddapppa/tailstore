use std::cmp::Ordering;
use std::collections::BTreeMap;
use std::fs::File;
use std::io::{self, Read as _};
use std::path::Path;
use std::slice::{ChunksExact, ChunksExactMut};

use reed_solomon_simd::{ReedSolomonDecoder, ReedSolomonEncoder};
use thiserror::Error;

pub const KEY_LENGTH: usize = blake3::KEY_LEN;
pub const HASH_LENGTH: usize = blake3::OUT_LEN;
pub const DEFAULT_MAX_TOTAL_SHARDS: u32 = 256;

pub type file_key_t = [u8; KEY_LENGTH];
pub type file_hash_t = [u8; HASH_LENGTH];

#[derive(Debug, Error)]
pub enum ShardError {
    #[error("invalid shard count")]
    InvalidShardCount,
    #[error("insufficient shards for reconstruction")]
    InsufficientShards,
    #[error("invalid shard size")]
    InvalidShardSize,
    #[error("invalid shard index")]
    InvalidShardIndex,
    #[error("unexpected end of file while reading input")]
    UnexpectedEof,
    #[error("reconstructed file hash mismatch")]
    HashMismatch,
    #[error("failed to generate cryptographic key: {0}")]
    RandomFailed(getrandom::Error),
    #[error("cluster has fewer than 2 nodes")]
    InsufficientNodes,
    #[error("fault tolerance exceeds available nodes")]
    InvalidFaultTolerance,
    #[error("cluster cannot satisfy file size and fault tolerance constraints")]
    InsufficientClusterCapacity,
    #[error("i/o error: {0}")]
    Io(#[from] io::Error),
}

impl From<reed_solomon_simd::Error> for ShardError {
    fn from(err: reed_solomon_simd::Error) -> Self {
        match err {
            reed_solomon_simd::Error::NotEnoughShards { .. } => Self::InsufficientShards,
            reed_solomon_simd::Error::UnsupportedShardCount { .. }
            | reed_solomon_simd::Error::TooFewOriginalShards { .. }
            | reed_solomon_simd::Error::TooManyOriginalShards { .. } => Self::InvalidShardCount,
            reed_solomon_simd::Error::InvalidShardSize { .. }
            | reed_solomon_simd::Error::DifferentShardSize { .. } => Self::InvalidShardSize,
            reed_solomon_simd::Error::InvalidOriginalShardIndex { .. }
            | reed_solomon_simd::Error::InvalidRecoveryShardIndex { .. }
            | reed_solomon_simd::Error::DuplicateOriginalShardIndex { .. }
            | reed_solomon_simd::Error::DuplicateRecoveryShardIndex { .. } => {
                Self::InvalidShardIndex
            }
        }
    }
}

/// Aligns a raw shard byte size to `reed-solomon-simd`'s requirement:
/// non-zero and a multiple of 2 bytes.
#[inline]
#[must_use]
pub const fn align_shard_size(raw: u64) -> u64 {
    let clamped = if raw < 2 { 2 } else { raw };
    clamped.saturating_add(1) & !1
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct ShardCounts {
    pub data: u32,
    pub parity: u32,
}

impl ShardCounts {
    #[must_use]
    pub const fn total(self) -> u32 {
        self.data + self.parity
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FileMetadata {
    pub file_uri: String,
    pub key: file_key_t,
    pub hash: file_hash_t,
    pub original_size: u64,
    pub shard_size: u64,
    pub shard_counts: ShardCounts,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Availability {
    High,
    Low,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FaultTolerance {
    pub high: u32,
    pub low: u32,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum NodeTarget {
    Local,
    Remote(String),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NodeInfo {
    pub target: NodeTarget,
    pub free_bytes: u64,
    pub availability: Availability,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NodeAllocation {
    pub target: NodeTarget,
    pub shard_counts: ShardCounts,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DistributionPlan {
    pub shard_counts: ShardCounts,
    pub shard_size: u64,
    pub allocations: Vec<NodeAllocation>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DistributionOptions {
    /// Minimum target shard size in bytes to avoid shard explosion on small files.
    /// Hard cap: returns `ShardError::InsufficientClusterCapacity` if nodes cannot fit shards this large.
    /// Set to `0` or `1` to disable.
    pub min_shard_size: u64,

    /// Ceiling for total shards (`k + m`). Default `256` bounds shard counts on small/medium clusters.
    /// Hard cap: returns `ShardError::InsufficientClusterCapacity` if cluster cannot fit within this limit.
    /// Set to `u32::MAX` to disable.
    pub max_total_shards: u32,
}

impl Default for DistributionOptions {
    fn default() -> Self {
        Self {
            min_shard_size: 16 * 1024,
            max_total_shards: DEFAULT_MAX_TOTAL_SHARDS,
        }
    }
}

/// Erasure-coded representation of a file stored in a single contiguous buffer
/// partitioned into `data` shards followed by `parity` shards.
#[derive(Debug, Clone)]
pub struct ShardedFile {
    metadata: FileMetadata,
    shard_size: usize,
    storage: Vec<u8>,
}

impl ShardedFile {
    #[must_use]
    pub const fn metadata(&self) -> &FileMetadata {
        &self.metadata
    }

    #[must_use]
    pub fn storage(&self) -> &[u8] {
        &self.storage
    }

    pub fn storage_mut(&mut self) -> &mut [u8] {
        &mut self.storage
    }

    #[must_use]
    pub fn shard(&self, idx: usize) -> Option<&[u8]> {
        let start = idx.checked_mul(self.shard_size)?;
        let end = start.checked_add(self.shard_size)?;
        self.storage.get(start..end)
    }

    pub fn shard_mut(&mut self, idx: usize) -> Option<&mut [u8]> {
        let start = idx.checked_mul(self.shard_size)?;
        let end = start.checked_add(self.shard_size)?;
        self.storage.get_mut(start..end)
    }

    pub fn all_shards(&self) -> ChunksExact<'_, u8> {
        self.storage.chunks_exact(self.shard_size)
    }

    pub fn data_shards(&self) -> ChunksExact<'_, u8> {
        let data_len = self.metadata.shard_counts.data as usize * self.shard_size;
        self.storage[..data_len].chunks_exact(self.shard_size)
    }

    pub fn parity_shards(&self) -> ChunksExact<'_, u8> {
        let data_len = self.metadata.shard_counts.data as usize * self.shard_size;
        self.storage[data_len..].chunks_exact(self.shard_size)
    }
}

/// Reads `file_path`, generates a random BLAKE3 key, hashes the plaintext,
/// zero-pads the data region, and encodes parity shards.
pub fn from_file(
    file_path: impl AsRef<Path>,
    shard_counts: ShardCounts,
    shard_size: u64,
) -> Result<ShardedFile, ShardError> {
    let file_path = file_path.as_ref();

    if shard_counts.data <= 1 || shard_counts.parity == 0 {
        return Err(ShardError::InvalidShardCount);
    }

    // ReedSolomonEncoder requires these to be usize
    let data_count = shard_counts.data as usize;
    let parity_count = shard_counts.parity as usize;
    if !ReedSolomonEncoder::supports(data_count, parity_count) {
        return Err(ShardError::InvalidShardCount);
    }

    let shard_size_usize = usize::try_from(shard_size).map_err(|_| ShardError::InvalidShardSize)?;
    if shard_size_usize == 0 || !shard_size_usize.is_multiple_of(2) {
        return Err(ShardError::InvalidShardSize);
    }

    let total_shards = data_count
        .checked_add(parity_count)
        .ok_or(ShardError::InvalidShardCount)?;
    let data_region_len = data_count
        .checked_mul(shard_size_usize)
        .ok_or(ShardError::InvalidShardSize)?;
    let total_bytes = total_shards
        .checked_mul(shard_size_usize)
        .ok_or(ShardError::InvalidShardSize)?;

    let mut file = File::open(file_path)?;
    let file_size_u64 = file.metadata()?.len();
    let file_size = usize::try_from(file_size_u64).map_err(|_| ShardError::InvalidShardSize)?;
    // Padding makes the data_region larger
    if file_size > data_region_len {
        return Err(ShardError::InvalidShardSize);
    }

    let mut key = [0_u8; KEY_LENGTH];
    getrandom::fill(&mut key).map_err(ShardError::RandomFailed)?;

    //  0                  file_size              data_region_len                  total_bytes
    // |--- file bytes ---|--- zero padding -----|-------- parity shards ---------|
    // |<------------- data region ------------->|<------- parity region -------->|
    // Zero-initialized buffer guarantees the padding region contains only zeros.
    let mut storage = vec![0_u8; total_bytes];
    if file_size > 0 {
        file.read_exact(&mut storage[..file_size]).map_err(|e| {
            if e.kind() == io::ErrorKind::UnexpectedEof {
                ShardError::UnexpectedEof
            } else {
                ShardError::Io(e)
            }
        })?;
    }

    let hash = hash_bytes(&storage[..file_size], &key);

    let mut encoder = ReedSolomonEncoder::new(data_count, parity_count, shard_size_usize)?;
    for chunk in storage[..data_region_len].chunks_exact(shard_size_usize) {
        encoder.add_original_shard(chunk)?;
    }
    let result = encoder.encode()?;

    // Insert parity shards into parity region of storage
    // (offsetted by data_region_len)
    for (j, parity_shard) in result.recovery_iter().enumerate() {
        let start = data_region_len + j * shard_size_usize;
        storage[start..start + shard_size_usize].copy_from_slice(parity_shard);
    }

    Ok(ShardedFile {
        metadata: FileMetadata {
            file_uri: file_path.to_string_lossy().into_owned(),
            key,
            hash,
            original_size: file_size_u64,
            shard_size,
            shard_counts,
        },
        shard_size: shard_size_usize,
        storage,
    })
}

/// Computes a shard distribution plan across `nodes` satisfying split fault tolerance `f`.
///
/// - `nodes`: cluster nodes grouped by availability tier solely for split fault tolerance.
/// - `f`: survive `f.high` high-availability failures + `f.low` low-availability failures simultaneously.
/// - Assigns at most 1 data shard per node (prioritizing largest `free_bytes`), scaling total
///   per-node weights proportionally by capacity while minimizing parity overhead.
///
/// # Errors
/// Returns `ShardError::InsufficientNodes` if fewer than 2 nodes are provided,
/// `ShardError::InvalidFaultTolerance` if `f` is zero or exceeds available nodes per tier, or
/// `ShardError::InsufficientClusterCapacity` if the cluster cannot satisfy `file_size`, `f`, and `opts`.
pub fn distribute_shards(
    nodes: &[NodeInfo],
    f: FaultTolerance,
    file_size: u64,
    opts: DistributionOptions,
) -> Result<DistributionPlan, ShardError> {
    let node_count =
        u32::try_from(nodes.len()).map_err(|_| ShardError::InsufficientClusterCapacity)?;
    if node_count < 2 {
        return Err(ShardError::InsufficientNodes);
    }

    let f_total = f
        .high
        .checked_add(f.low)
        .ok_or(ShardError::InvalidFaultTolerance)?;
    if f_total == 0 || f_total >= node_count {
        return Err(ShardError::InvalidFaultTolerance);
    }

    // Absolute lower bound on shard_size since k <= p always and shards are even >= 2 bytes.
    let hard_min_shard_size = compute_shard_size(file_size, node_count);

    let PartitionedNodes {
        mut high_nodes,
        mut low_nodes,
        high_total,
        low_total,
    } = partition_valid_nodes(nodes, hard_min_shard_size);

    if f.high > high_total || f.low > low_total {
        return Err(ShardError::InvalidFaultTolerance);
    }

    let high_valid = u32::try_from(high_nodes.len()).unwrap_or(u32::MAX);
    let low_valid = u32::try_from(low_nodes.len()).unwrap_or(u32::MAX);
    if high_valid < f.high || low_valid < f.low {
        return Err(ShardError::InsufficientClusterCapacity);
    }
    let valid_total = high_valid + low_valid;
    if valid_total < 2 || valid_total <= f_total {
        return Err(ShardError::InsufficientClusterCapacity);
    }

    high_nodes.sort_unstable_by(TierNode::cmp_capacity_desc);
    low_nodes.sort_unstable_by(TierNode::cmp_capacity_desc);

    let k_cap = compute_k_cap(node_count, file_size, opts.min_shard_size);
    let solved = solve(
        &mut high_nodes,
        &mut low_nodes,
        f,
        file_size,
        k_cap,
        opts.max_total_shards,
    )
    .ok_or(ShardError::InsufficientClusterCapacity)?;

    let allocations = build_allocations(
        nodes,
        &high_nodes[..solved.high_len],
        &low_nodes[..solved.low_len],
        solved.shard_counts.data,
    );

    Ok(DistributionPlan {
        shard_counts: solved.shard_counts,
        shard_size: solved.shard_size,
        allocations,
    })
}

/// Reconstructs the original file bytes from data and parity shards, verifying the keyed BLAKE3 hash.
///
/// # Errors
/// Returns `ShardError::InvalidShardCount` if shard counts or slice lengths do not match `metadata`,
/// `ShardError::InvalidShardSize` if any shard length or metadata size is invalid,
/// `ShardError::InsufficientShards` if fewer than `data` total shards are available, or
/// `ShardError::HashMismatch` if the reconstructed bytes fail keyed BLAKE3 verification.
pub fn reconstruct(
    data_shards: &[Option<&[u8]>],
    parity_shards: &[Option<&[u8]>],
    metadata: &FileMetadata,
) -> Result<Vec<u8>, ShardError> {
    let shard_counts = metadata.shard_counts;
    let original_size =
        usize::try_from(metadata.original_size).map_err(|_| ShardError::InvalidShardSize)?;
    let shard_size =
        usize::try_from(metadata.shard_size).map_err(|_| ShardError::InvalidShardSize)?;

    if shard_counts.data == 0 {
        return Err(ShardError::InvalidShardCount);
    }

    let data_count = shard_counts.data as usize;
    let parity_count = shard_counts.parity as usize;

    if data_shards.len() != data_count || parity_shards.len() != parity_count {
        return Err(ShardError::InvalidShardCount);
    }

    let data_region_len = data_count
        .checked_mul(shard_size)
        .ok_or(ShardError::InvalidShardSize)?;
    if original_size > data_region_len {
        return Err(ShardError::InvalidShardSize);
    }

    let mut true_data_count = 0usize;
    for shard in data_shards.iter().flatten() {
        if shard.len() != shard_size {
            return Err(ShardError::InvalidShardSize);
        }
        true_data_count += 1;
    }

    let mut output = vec![0u8; original_size];

    if true_data_count == data_count {
        assemble_output(&mut output, data_shards, None, shard_size);
    } else {
        if parity_count == 0 {
            return Err(ShardError::InsufficientShards);
        }

        let mut true_parity_count = 0usize;
        for shard in parity_shards.iter().flatten() {
            if shard.len() != shard_size {
                return Err(ShardError::InvalidShardSize);
            }
            true_parity_count += 1;
        }

        if true_data_count + true_parity_count < data_count {
            return Err(ShardError::InsufficientShards);
        }

        let mut decoder = ReedSolomonDecoder::new(data_count, parity_count, shard_size)?;

        for (i, maybe_shard) in data_shards.iter().enumerate() {
            if let Some(shard) = maybe_shard {
                decoder.add_original_shard(i, shard)?;
            }
        }
        for (i, maybe_shard) in parity_shards.iter().enumerate() {
            if let Some(shard) = maybe_shard {
                decoder.add_recovery_shard(i, shard)?;
            }
        }

        let result = decoder.decode()?;
        let restored: BTreeMap<usize, &[u8]> = result.restored_original_iter().collect();

        assemble_output(&mut output, data_shards, Some(&restored), shard_size);
    }

    if !verify_hash(&output, &metadata.key, &metadata.hash) {
        return Err(ShardError::HashMismatch);
    }

    Ok(output)
}

/// Computes the 32-byte keyed BLAKE3 hash of `data` using `key`.
#[must_use]
pub fn hash_bytes(data: &[u8], key: &file_key_t) -> file_hash_t {
    *blake3::keyed_hash(key, data).as_bytes()
}

/// Constant-time check that `data` hashes to `expected_hash` under `key`.
#[must_use]
pub fn verify_hash(data: &[u8], key: &file_key_t, expected_hash: &file_hash_t) -> bool {
    let computed = blake3::keyed_hash(key, data);
    // `blake3::Hash::eq` performs a constant-time equality check.
    computed == blake3::Hash::from(*expected_hash)
}

fn assemble_output(
    output: &mut [u8],
    original_shards: &[Option<&[u8]>],
    restored: Option<&BTreeMap<usize, &[u8]>>,
    shard_size: usize,
) {
    let mut written = 0usize;
    for (idx, maybe_orig) in original_shards.iter().enumerate() {
        if written >= output.len() {
            break;
        }
        let shard = maybe_orig.unwrap_or_else(|| {
            restored.expect("restored map must be present when original shards are missing")[&idx]
        });
        let copy_len = shard_size.min(output.len() - written);
        output[written..written + copy_len].copy_from_slice(&shard[..copy_len]);
        written += copy_len;
    }
}

// ---------------------------------------------------------------------------
// Internal Distribution Solver
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Copy)]
struct TierNode {
    free_bytes: u64,
    index: usize,
    weight: u32,
}

impl TierNode {
    /// Strict total order: largest `free_bytes` first, tie-breaking by lowest original index.
    #[inline]
    const fn is_better_than(self, other: Self) -> bool {
        if self.free_bytes == other.free_bytes {
            self.index < other.index
        } else {
            self.free_bytes > other.free_bytes
        }
    }

    fn cmp_capacity_desc(&self, other: &Self) -> Ordering {
        other
            .free_bytes
            .cmp(&self.free_bytes)
            .then_with(|| self.index.cmp(&other.index))
    }
}

struct PartitionedNodes {
    high_nodes: Vec<TierNode>,
    low_nodes: Vec<TierNode>,
    high_total: u32,
    low_total: u32,
}

fn partition_valid_nodes(nodes: &[NodeInfo], hard_min_shard_size: u64) -> PartitionedNodes {
    let mut high_nodes = Vec::new();
    let mut low_nodes = Vec::new();
    let mut high_total = 0u32;
    let mut low_total = 0u32;

    for (index, node) in nodes.iter().enumerate() {
        let is_valid = node.free_bytes >= hard_min_shard_size;
        let item = TierNode {
            free_bytes: node.free_bytes,
            index,
            weight: 0,
        };
        match node.availability {
            Availability::High => {
                high_total += 1;
                if is_valid {
                    high_nodes.push(item);
                }
            }
            Availability::Low => {
                low_total += 1;
                if is_valid {
                    low_nodes.push(item);
                }
            }
        }
    }

    PartitionedNodes {
        high_nodes,
        low_nodes,
        high_total,
        low_total,
    }
}

fn compute_k_cap(node_count: u32, file_size: u64, min_shard_size: u64) -> u32 {
    if min_shard_size <= 1 {
        return node_count;
    }
    let by_min = file_size.saturating_add(min_shard_size - 1) / min_shard_size;
    u32::try_from(u64::from(node_count).min(by_min.max(2))).unwrap_or(node_count)
}

/// Merges the two capacity-sorted active slices in O(n), awarding 1 data shard per node
/// to the top `data_shards` nodes purely by `free_bytes` descending.
fn build_allocations(
    nodes: &[NodeInfo],
    active_high: &[TierNode],
    active_low: &[TierNode],
    data_shards: u32,
) -> Vec<NodeAllocation> {
    let mut allocations: Vec<NodeAllocation> = nodes
        .iter()
        .map(|n| NodeAllocation {
            target: n.target.clone(),
            shard_counts: ShardCounts::default(),
        })
        .collect();

    let mut rem_data = data_shards as usize;
    let mut hi = 0usize;
    let mut li = 0usize;
    while hi < active_high.len() || li < active_low.len() {
        let pick_high = hi < active_high.len()
            && (li == active_low.len() || active_high[hi].is_better_than(active_low[li]));
        let node = if pick_high {
            let item = active_high[hi];
            hi += 1;
            item
        } else {
            let item = active_low[li];
            li += 1;
            item
        };

        if rem_data > 0 {
            rem_data -= 1;
            allocations[node.index].shard_counts = ShardCounts {
                data: 1,
                parity: node.weight - 1,
            };
        } else {
            allocations[node.index].shard_counts.parity = node.weight;
        }
    }

    allocations
}

struct SolveResult {
    high_len: usize,
    low_len: usize,
    shard_counts: ShardCounts,
    shard_size: u64,
}

#[derive(Debug, Clone, Copy)]
struct TierMove {
    idx: usize,
    cost: u64,
    free_bytes: u64,
}

#[inline]
const fn compute_shard_size(file_size: u64, k: u32) -> u64 {
    let raw = if file_size == 0 {
        1
    } else {
        (file_size - 1) / (k as u64) + 1
    };
    align_shard_size(raw)
}

/// Breadth-first water-filling cursor for a single availability tier sorted by `free_bytes` DESC.
struct TierCursor<'a> {
    nodes: &'a mut [TierNode],
    f_t: usize,
    next_j: usize,
}

impl<'a> TierCursor<'a> {
    const fn new(nodes: &'a mut [TierNode], f_t: usize) -> Self {
        Self {
            nodes,
            f_t,
            next_j: f_t + 1,
        }
    }

    /// Next breadth-first weight increment within this tier.
    /// Non-leading survivors (`idx > f_t`) fill up to `nodes[f_t].weight` at cost 1 shard each;
    /// raising the ceiling `nodes[0..f_t+1]` costs `1 + f_t` shards.
    fn next_move(&self, unit: u64, max_k: u32, budget: u64) -> Option<TierMove> {
        if self.nodes.len() <= self.f_t || budget == 0 {
            return None;
        }

        if self.next_j < self.nodes.len() {
            let cand = self.nodes[self.next_j];
            if cand.weight < self.nodes[self.f_t].weight
                && cand.free_bytes / unit > u64::from(cand.weight)
            {
                return Some(TierMove {
                    idx: self.next_j,
                    cost: 1,
                    free_bytes: cand.free_bytes,
                });
            }
        }

        let lead = self.nodes[self.f_t];
        let ceiling_cost = 1 + self.f_t as u64;
        if ceiling_cost <= budget
            && lead.weight < max_k
            && lead.free_bytes / unit > u64::from(lead.weight)
        {
            return Some(TierMove {
                idx: self.f_t,
                cost: ceiling_cost,
                free_bytes: lead.free_bytes,
            });
        }
        None
    }

    const fn apply_move(&mut self, mv: TierMove) {
        self.nodes[mv.idx].weight += 1;
        self.next_j = if mv.idx == self.f_t {
            self.f_t + 1
        } else {
            mv.idx + 1
        };
    }

    /// Matches the top `f_t` nodes to the leading survivor's weight so worst-case
    /// failures eliminate those exact top nodes and leave `surviving` shards intact.
    fn sync_top_weights(&mut self) {
        if self.nodes.len() > self.f_t {
            let lead_w = self.nodes[self.f_t].weight;
            for t in &mut self.nodes[..self.f_t] {
                t.weight = lead_w;
            }
        }
    }
}

/// Trims excess nodes down to `node_cap`: reserves `f.high` HA and `f.low` LA nodes,
/// then fills remaining slots purely by largest `free_bytes` across both tiers.
const fn trim_to_node_cap(
    high_nodes: &[TierNode],
    low_nodes: &[TierNode],
    f_high: usize,
    f_low: usize,
    node_cap: usize,
) -> (usize, usize) {
    let mut high_len = high_nodes.len();
    let mut low_len = low_nodes.len();
    if high_len + low_len <= node_cap {
        return (high_len, low_len);
    }

    let mut keep_high = f_high;
    let mut keep_low = f_low;
    while keep_high + keep_low < node_cap {
        let can_high = keep_high < high_len;
        let can_low = keep_low < low_len;
        if can_high && (!can_low || high_nodes[keep_high].is_better_than(low_nodes[keep_low])) {
            keep_high += 1;
        } else {
            keep_low += 1;
        }
    }
    high_len = keep_high;
    low_len = keep_low;
    (high_len, low_len)
}

/// Water-fills surviving nodes proportionally to `free_bytes` up to `max_k`,
/// always choosing the lowest parity cost first, then the largest `free_bytes` node.
/// Returns `(surviving_shards, total_shards)`.
fn water_fill(
    high: &mut TierCursor<'_>,
    low: &mut TierCursor<'_>,
    unit: u64,
    max_k: u32,
    total_shard_cap: u64,
    (mut surviving, mut total_shards): (u64, u64),
) -> (u64, u64) {
    while surviving < u64::from(max_k) && unit > 0 {
        let budget = total_shard_cap - total_shards;
        let high_move = high.next_move(unit, max_k, budget);
        let low_move = low.next_move(unit, max_k, budget);

        let (pick_high, mv) = match (high_move, low_move) {
            (Some(h), Some(l)) => {
                let take_high = if h.cost == l.cost {
                    h.free_bytes >= l.free_bytes
                } else {
                    h.cost < l.cost
                };
                if take_high { (true, h) } else { (false, l) }
            }
            (Some(h), None) => (true, h),
            (None, Some(l)) => (false, l),
            (None, None) => break,
        };

        if pick_high {
            high.apply_move(mv);
        } else {
            low.apply_move(mv);
        }
        surviving += 1;
        total_shards += mv.cost;
    }

    (surviving, total_shards)
}

fn solve(
    high_nodes: &mut [TierNode],
    low_nodes: &mut [TierNode],
    f: FaultTolerance,
    file_size: u64,
    k_cap: u32,
    total_shard_cap: u32,
) -> Option<SolveResult> {
    let f_high = f.high as usize;
    let f_low = f.low as usize;
    let f_total = u64::from(f.high) + u64::from(f.low);
    let node_cap_u64 = ((high_nodes.len() + low_nodes.len()) as u64)
        .min((u64::from(k_cap) + f_total).min(u64::from(total_shard_cap)));
    let node_cap = usize::try_from(node_cap_u64).ok()?;
    if node_cap_u64 <= f_total || node_cap < 2 {
        return None;
    }

    let (mut high_len, mut low_len) =
        trim_to_node_cap(high_nodes, low_nodes, f_high, f_low, node_cap);

    while high_len + low_len >= 2 && (high_len - f_high) + (low_len - f_low) > 0 {
        let active_high = &mut high_nodes[..high_len];
        let active_low = &mut low_nodes[..low_len];
        let surv_total = (high_len - f_high) + (low_len - f_low);

        // If only 1 node survives in the worst case (e.g. P=2, f=1), double base weights so k >= 2.
        let base_w: u32 = if surv_total >= 2 { 1 } else { 2 };
        let max_k = u32::try_from(high_len + low_len)
            .unwrap_or(u32::MAX)
            .min(k_cap);

        for t in active_high.iter_mut().chain(active_low.iter_mut()) {
            t.weight = base_w;
        }

        let init_surviving = (surv_total as u64) * u64::from(base_w);
        let init_total = ((high_len + low_len) as u64) * u64::from(base_w);
        if init_total > u64::from(total_shard_cap) {
            return None;
        }

        let min_high = active_high.last().map_or(u64::MAX, |n| n.free_bytes);
        let min_low = active_low.last().map_or(u64::MAX, |n| n.free_bytes);
        let unit = min_high.min(min_low) / u64::from(base_w);

        let mut high_cursor = TierCursor::new(active_high, f_high);
        let mut low_cursor = TierCursor::new(active_low, f_low);

        let (surviving, total_shards) = water_fill(
            &mut high_cursor,
            &mut low_cursor,
            unit,
            max_k,
            u64::from(total_shard_cap),
            (init_surviving, init_total),
        );

        high_cursor.sync_top_weights();
        low_cursor.sync_top_weights();

        let k = u32::try_from(u64::from(max_k).min(surviving)).ok()?;
        let m = u32::try_from(total_shards - u64::from(k)).ok()?;
        let shard_size = compute_shard_size(file_size, k);

        // Because every weight satisfies `weight * unit <= free_bytes`, all active nodes fit
        // iff `unit >= shard_size` (equivalently `min_free >= base_w * shard_size`).
        if unit >= shard_size {
            return Some(SolveResult {
                high_len,
                low_len,
                shard_counts: ShardCounts { data: k, parity: m },
                shard_size,
            });
        }

        // Drop all nodes that cannot fit `base_w * shard_size`.
        let needed = shard_size.saturating_mul(u64::from(base_w));
        let prev_total = high_len + low_len;
        while high_len > f_high && high_nodes[high_len - 1].free_bytes < needed {
            high_len -= 1;
        }
        while low_len > f_low && low_nodes[low_len - 1].free_bytes < needed {
            low_len -= 1;
        }
        if high_len + low_len == prev_total {
            return None;
        }
    }

    None
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write as _;
    use tempfile::TempDir;

    fn shard_bytes_for_test(
        bytes: &[u8],
        shard_counts: ShardCounts,
    ) -> Result<ShardedFile, ShardError> {
        let tmp = TempDir::new().unwrap();
        let file_path = tmp.path().join("payload.bin");
        {
            let mut f = File::create(&file_path).unwrap();
            if !bytes.is_empty() {
                f.write_all(bytes).unwrap();
            }
        }

        let raw_size = if bytes.is_empty() || shard_counts.data == 0 {
            1
        } else {
            (bytes.len() as u64).div_ceil(u64::from(shard_counts.data))
        };
        let shard_size = align_shard_size(raw_size);

        from_file(&file_path, shard_counts, shard_size)
    }

    fn remote(name: &str) -> NodeTarget {
        NodeTarget::Remote(name.to_owned())
    }

    fn verify_plan(nodes: &[NodeInfo], f: FaultTolerance, file_size: u64, plan: &DistributionPlan) {
        let k = plan.shard_counts.data;
        let m = plan.shard_counts.parity;

        assert_eq!(nodes.len(), plan.allocations.len());
        assert!(k >= 2);
        assert!(m >= 1);
        assert!(plan.shard_size >= 2);
        assert_eq!(plan.shard_size % 2, 0);
        assert!(u128::from(plan.shard_size) * u128::from(k) >= u128::from(file_size));

        let mut sum_data: u64 = 0;
        let mut sum_parity: u64 = 0;
        let mut ha_loads: Vec<u32> = Vec::new();
        let mut la_loads: Vec<u32> = Vec::new();
        let mut all_active: Vec<TierNode> = Vec::new();

        for (index, (n, a)) in nodes.iter().zip(plan.allocations.iter()).enumerate() {
            assert_eq!(n.target, a.target);
            assert!(a.shard_counts.data <= 1);
            let total_node_shards = u64::from(a.shard_counts.total());
            assert!(
                u128::from(total_node_shards) * u128::from(plan.shard_size)
                    <= u128::from(n.free_bytes)
            );

            sum_data += u64::from(a.shard_counts.data);
            sum_parity += u64::from(a.shard_counts.parity);

            match n.availability {
                Availability::High => ha_loads.push(a.shard_counts.total()),
                Availability::Low => la_loads.push(a.shard_counts.total()),
            }
            if total_node_shards > 0 {
                all_active.push(TierNode {
                    free_bytes: n.free_bytes,
                    index,
                    weight: a.shard_counts.total(),
                });
            }
        }

        assert_eq!(u64::from(k), sum_data);
        assert_eq!(u64::from(m), sum_parity);

        // Worst-case split fault tolerance: losing the f.high heaviest HA nodes AND f.low heaviest LA nodes
        // must still leave >= k surviving shards.
        ha_loads.sort_unstable_by(|a, b| b.cmp(a));
        la_loads.sort_unstable_by(|a, b| b.cmp(a));
        let surviving: u64 = ha_loads[f.high as usize..]
            .iter()
            .chain(la_loads[f.low as usize..].iter())
            .map(|&w| u64::from(w))
            .sum();
        assert!(surviving >= u64::from(k));

        // Data-shard priority: across ALL active nodes regardless of tier, every node with a data shard
        // must have higher free_bytes (or earlier index on tie) than every active node without one.
        for a in &all_active {
            if plan.allocations[a.index].shard_counts.data != 1 {
                continue;
            }
            for b in &all_active {
                if plan.allocations[b.index].shard_counts.data != 0 {
                    continue;
                }
                assert!(a.is_better_than(*b));
            }
        }

        // Within each tier, nodes with strictly more free_bytes hold >= as many shards.
        for a in &all_active {
            for b in &all_active {
                if nodes[a.index].availability == nodes[b.index].availability
                    && a.free_bytes > b.free_bytes
                {
                    assert!(a.weight >= b.weight);
                }
            }
        }
    }

    #[test]
    fn shard_file_verify_keyed_hash_and_recover_from_dropped_shards() {
        let payload =
            b"Decentralized NAS payload that is intentionally not aligned to shard boundaries! 0123456789";
        let shard_counts = ShardCounts { data: 5, parity: 3 };

        let sharded = shard_bytes_for_test(payload, shard_counts).unwrap();

        assert!(sharded.metadata().file_uri.ends_with("payload.bin"));
        assert_eq!(sharded.metadata().original_size, payload.len() as u64);
        assert_eq!(sharded.all_shards().len(), 8);
        assert_eq!(sharded.data_shards().len(), 5);
        assert_eq!(sharded.parity_shards().len(), 3);
        assert!(verify_hash(
            payload,
            &sharded.metadata().key,
            &sharded.metadata().hash
        ));

        // Drop 3 data shards (maximum recoverable with 3 parity shards).
        let mut data_received: Vec<Option<&[u8]>> = sharded.data_shards().map(Some).collect();
        data_received[0] = None;
        data_received[2] = None;
        data_received[4] = None;

        let parity_received: Vec<Option<&[u8]>> = sharded.parity_shards().map(Some).collect();

        let recovered = reconstruct(&data_received, &parity_received, sharded.metadata()).unwrap();
        assert_eq!(recovered, payload);
    }

    #[test]
    fn reconstruct_file_without_parity() {
        let shard_counts = ShardCounts { data: 5, parity: 2 };
        let sharded = shard_bytes_for_test(b"hello world", shard_counts).unwrap();

        let data_received: Vec<Option<&[u8]>> = sharded.data_shards().map(Some).collect();
        let parity_received = vec![None; 2];

        let recovered = reconstruct(&data_received, &parity_received, sharded.metadata()).unwrap();
        assert_eq!(recovered, b"hello world");
    }

    #[test]
    fn low_rate_encoding_parity_gt_data() {
        let mut payload = [0u8; 1027];
        for (i, b) in payload.iter_mut().enumerate() {
            *b = (i.wrapping_mul(31).wrapping_add(7)) as u8;
        }

        let shard_counts = ShardCounts { data: 3, parity: 6 };
        let sharded = shard_bytes_for_test(&payload, shard_counts).unwrap();

        assert_eq!(sharded.all_shards().len(), 9);
        assert!(verify_hash(
            &payload,
            &sharded.metadata().key,
            &sharded.metadata().hash
        ));

        // Lose all 3 original data shards and 3 parity shards; keep only 3 parity shards.
        let data_received = vec![None; 3];
        let parity: Vec<&[u8]> = sharded.parity_shards().collect();
        let mut parity_received = vec![None; 6];
        parity_received[0] = Some(parity[0]);
        parity_received[2] = Some(parity[2]);
        parity_received[5] = Some(parity[5]);

        let recovered = reconstruct(&data_received, &parity_received, sharded.metadata()).unwrap();
        assert_eq!(recovered, payload);
    }

    #[test]
    fn large_shard_count_with_odd_raw_shard_size() {
        // 200 data + 100 parity. Raw ceil(500 / 200) = 3 (odd), padded to even (4).
        let mut payload = [0u8; 500];
        for (i, b) in payload.iter_mut().enumerate() {
            *b = (i.wrapping_mul(13).wrapping_add(3)) as u8;
        }

        let shard_counts = ShardCounts {
            data: 200,
            parity: 100,
        };
        let sharded = shard_bytes_for_test(&payload, shard_counts).unwrap();

        assert_eq!(sharded.metadata().shard_size, 4);
        assert_eq!(sharded.all_shards().len(), 300);

        let mut data_received: Vec<Option<&[u8]>> = sharded.data_shards().map(Some).collect();
        for i in 0..50 {
            data_received[i * 3] = None;
        }

        let parity_received: Vec<Option<&[u8]>> = sharded.parity_shards().map(Some).collect();

        let recovered = reconstruct(&data_received, &parity_received, sharded.metadata()).unwrap();
        assert_eq!(recovered, payload);
    }

    #[test]
    fn invalid_shard_counts() {
        assert!(matches!(
            shard_bytes_for_test(b"hello world", ShardCounts { data: 3, parity: 0 }),
            Err(ShardError::InvalidShardCount)
        ));
        assert!(matches!(
            shard_bytes_for_test(b"hello world", ShardCounts { data: 0, parity: 2 }),
            Err(ShardError::InvalidShardCount)
        ));
        assert!(matches!(
            shard_bytes_for_test(b"hello world", ShardCounts { data: 1, parity: 2 }),
            Err(ShardError::InvalidShardCount)
        ));
    }

    #[test]
    fn invalid_odd_or_zero_shard_size_rejected() {
        let tmp = TempDir::new().unwrap();
        let file_path = tmp.path().join("payload.bin");
        File::create(&file_path)
            .unwrap()
            .write_all(b"abcd")
            .unwrap();

        let counts = ShardCounts { data: 2, parity: 1 };
        assert!(matches!(
            from_file(&file_path, counts, 0),
            Err(ShardError::InvalidShardSize)
        ));
        assert!(matches!(
            from_file(&file_path, counts, 3),
            Err(ShardError::InvalidShardSize)
        ));
    }

    #[test]
    fn empty_file() {
        let shard_counts = ShardCounts { data: 4, parity: 2 };
        let empty_sf = shard_bytes_for_test(b"", shard_counts).unwrap();

        assert_eq!(empty_sf.metadata().original_size, 0);
        assert_eq!(empty_sf.metadata().shard_size, 2);
        assert!(verify_hash(
            b"",
            &empty_sf.metadata().key,
            &empty_sf.metadata().hash
        ));

        let mut data_received: Vec<Option<&[u8]>> = empty_sf.data_shards().map(Some).collect();
        data_received[0] = None;
        data_received[3] = None;

        let parity_received: Vec<Option<&[u8]>> = empty_sf.parity_shards().map(Some).collect();

        let recovered = reconstruct(&data_received, &parity_received, empty_sf.metadata()).unwrap();
        assert!(recovered.is_empty());
    }

    #[test]
    fn key_uniqueness_corruption_detection_and_error_handling() {
        let msg = b"integrity checked payload";
        let shard_counts = ShardCounts { data: 4, parity: 2 };

        let mut a = shard_bytes_for_test(msg, shard_counts).unwrap();
        let b = shard_bytes_for_test(msg, shard_counts).unwrap();

        assert_ne!(a.metadata().key, b.metadata().key);
        assert_ne!(a.metadata().hash, b.metadata().hash);

        // Too many missing shards -> InsufficientShards.
        let mut too_few_data: Vec<Option<&[u8]>> = a.data_shards().map(Some).collect();
        too_few_data[0] = None;
        too_few_data[1] = None;
        too_few_data[2] = None;
        let parity_ok: Vec<Option<&[u8]>> = a.parity_shards().map(Some).collect();

        assert!(matches!(
            reconstruct(&too_few_data, &parity_ok, a.metadata()),
            Err(ShardError::InsufficientShards)
        ));

        // Corrupted shard -> HashMismatch.
        a.shard_mut(1).unwrap()[0] ^= 0xff;
        let corrupted_data: Vec<Option<&[u8]>> = a.data_shards().map(Some).collect();
        let parity_ok: Vec<Option<&[u8]>> = a.parity_shards().map(Some).collect();
        assert!(matches!(
            reconstruct(&corrupted_data, &parity_ok, a.metadata()),
            Err(ShardError::HashMismatch)
        ));

        // Zero data shards -> InvalidShardCount.
        assert!(matches!(
            shard_bytes_for_test(msg, ShardCounts { data: 0, parity: 2 }),
            Err(ShardError::InvalidShardCount)
        ));
    }

    #[test]
    fn corrupted_parity_shard_during_recovery() {
        let payload = b"corrupted parity shard should trigger hash mismatch";
        let shard_counts = ShardCounts { data: 5, parity: 3 };

        let mut sharded = shard_bytes_for_test(payload, shard_counts).unwrap();
        sharded.parity_shards_mut().next().unwrap()[0] ^= 0xff;

        let mut data_received: Vec<Option<&[u8]>> = sharded.data_shards().map(Some).collect();
        data_received[0] = None;
        let parity_received: Vec<Option<&[u8]>> = sharded.parity_shards().map(Some).collect();

        assert!(matches!(
            reconstruct(&data_received, &parity_received, sharded.metadata()),
            Err(ShardError::HashMismatch)
        ));
    }

    #[test]
    fn reconstruct_with_mixed_data_and_parity_shard_loss() {
        let payload = b"Mixed data and parity loss recovery check across non-contiguous shards!";
        let shard_counts = ShardCounts { data: 5, parity: 3 };

        let sharded = shard_bytes_for_test(payload, shard_counts).unwrap();

        let mut data_received: Vec<Option<&[u8]>> = sharded.data_shards().map(Some).collect();
        data_received[1] = None;
        data_received[4] = None;

        let mut parity_received: Vec<Option<&[u8]>> = sharded.parity_shards().map(Some).collect();
        parity_received[1] = None;

        let recovered = reconstruct(&data_received, &parity_received, sharded.metadata()).unwrap();
        assert_eq!(recovered, payload);
    }

    #[test]
    fn reconstruct_rejects_wrong_key_or_expected_hash() {
        let payload = b"keyed hash verification check";
        let shard_counts = ShardCounts { data: 4, parity: 2 };

        let sharded = shard_bytes_for_test(payload, shard_counts).unwrap();
        let data_received: Vec<Option<&[u8]>> = sharded.data_shards().map(Some).collect();
        let parity_received: Vec<Option<&[u8]>> = sharded.parity_shards().map(Some).collect();

        let mut wrong_key_meta = sharded.metadata().clone();
        wrong_key_meta.key[0] ^= 0x01;
        assert!(matches!(
            reconstruct(&data_received, &parity_received, &wrong_key_meta),
            Err(ShardError::HashMismatch)
        ));

        let mut wrong_hash_meta = sharded.metadata().clone();
        wrong_hash_meta.hash[0] ^= 0x01;
        assert!(matches!(
            reconstruct(&data_received, &parity_received, &wrong_hash_meta),
            Err(ShardError::HashMismatch)
        ));
    }

    #[test]
    fn reconstruct_input_validation_errors() {
        let payload = b"validation check payload";
        let shard_counts = ShardCounts { data: 4, parity: 2 };

        let sharded = shard_bytes_for_test(payload, shard_counts).unwrap();
        let data_received: Vec<Option<&[u8]>> = sharded.data_shards().map(Some).collect();
        let parity_received: Vec<Option<&[u8]>> = sharded.parity_shards().map(Some).collect();

        // Zero data shards -> InvalidShardCount.
        let mut zero_data_meta = sharded.metadata().clone();
        zero_data_meta.shard_counts = ShardCounts { data: 0, parity: 2 };
        assert!(matches!(
            reconstruct(&[], &parity_received, &zero_data_meta),
            Err(ShardError::InvalidShardCount)
        ));

        // Mismatched data_shards slice length -> InvalidShardCount.
        assert!(matches!(
            reconstruct(&data_received[..3], &parity_received, sharded.metadata()),
            Err(ShardError::InvalidShardCount)
        ));

        // Mismatched parity_shards slice length -> InvalidShardCount.
        assert!(matches!(
            reconstruct(&data_received, &parity_received[..1], sharded.metadata()),
            Err(ShardError::InvalidShardCount)
        ));

        // Mismatched data shard byte length -> InvalidShardSize.
        let shard_size = usize::try_from(sharded.metadata().shard_size).unwrap();
        let mut bad_size_data = data_received.clone();
        bad_size_data[0] = Some(&sharded.shard(0).unwrap()[..shard_size - 1]);
        assert!(matches!(
            reconstruct(&bad_size_data, &parity_received, sharded.metadata()),
            Err(ShardError::InvalidShardSize)
        ));

        // Mismatched parity shard byte length (during parity recovery) -> InvalidShardSize.
        let mut missing_data = data_received.clone();
        missing_data[0] = None;
        let mut bad_size_parity = parity_received.clone();
        bad_size_parity[0] = Some(&sharded.parity_shards().next().unwrap()[..shard_size - 1]);
        assert!(matches!(
            reconstruct(&missing_data, &bad_size_parity, sharded.metadata()),
            Err(ShardError::InvalidShardSize)
        ));

        // Zero parity shards with a missing data shard -> InsufficientShards.
        let mut zero_parity_meta = sharded.metadata().clone();
        zero_parity_meta.shard_counts = ShardCounts { data: 4, parity: 0 };
        assert!(matches!(
            reconstruct(&missing_data, &[], &zero_parity_meta),
            Err(ShardError::InsufficientShards)
        ));
    }

    #[test]
    fn minimum_valid_shard_counts() {
        let payload = b"minimal 2+1 erasure coding payload";
        let shard_counts = ShardCounts { data: 2, parity: 1 };

        let sharded = shard_bytes_for_test(payload, shard_counts).unwrap();
        let parity_received = [Some(sharded.parity_shards().next().unwrap())];

        let drop_first = [None, Some(sharded.shard(1).unwrap())];
        let recovered_first =
            reconstruct(&drop_first, &parity_received, sharded.metadata()).unwrap();
        assert_eq!(recovered_first, payload);

        let drop_second = [Some(sharded.shard(0).unwrap()), None];
        let recovered_second =
            reconstruct(&drop_second, &parity_received, sharded.metadata()).unwrap();
        assert_eq!(recovered_second, payload);
    }

    #[test]
    fn exact_shard_size_alignment_with_zero_padding() {
        let payload = b"0123456789abcdef"; // 16 bytes across 4 data shards -> 4 bytes/shard, 0 padding.
        let shard_counts = ShardCounts { data: 4, parity: 2 };

        let sharded = shard_bytes_for_test(payload, shard_counts).unwrap();
        assert_eq!(sharded.metadata().shard_size, 4);
        assert!(sharded.metadata().file_uri.ends_with("payload.bin"));
        assert_eq!(sharded.metadata().original_size, payload.len() as u64);

        let mut data_received: Vec<Option<&[u8]>> = sharded.data_shards().map(Some).collect();
        data_received[0] = None;
        data_received[3] = None;
        let parity_received: Vec<Option<&[u8]>> = sharded.parity_shards().map(Some).collect();

        let recovered = reconstruct(&data_received, &parity_received, sharded.metadata()).unwrap();
        assert_eq!(recovered, payload);
    }

    #[test]
    fn tiny_payload_smaller_than_data_shard_count() {
        let shard_counts = ShardCounts { data: 5, parity: 2 };

        for payload in [b"x".as_slice(), b"hi".as_slice()] {
            let sharded = shard_bytes_for_test(payload, shard_counts).unwrap();
            assert_eq!(sharded.metadata().shard_size, 2);

            let mut data_received: Vec<Option<&[u8]>> = sharded.data_shards().map(Some).collect();
            for slot in data_received.iter_mut().take(payload.len()) {
                *slot = None;
            }
            let parity_received: Vec<Option<&[u8]>> = sharded.parity_shards().map(Some).collect();

            let recovered =
                reconstruct(&data_received, &parity_received, sharded.metadata()).unwrap();
            assert_eq!(recovered, payload);
        }
    }

    #[test]
    fn zero_padding_invariant_in_data_region() {
        let payload = b"1234567"; // 7 bytes across 5 data shards -> shard_size = 2, 3 trailing padding bytes.
        let shard_counts = ShardCounts { data: 5, parity: 2 };

        let sharded = shard_bytes_for_test(payload, shard_counts).unwrap();
        let data_region_len =
            shard_counts.data as usize * usize::try_from(sharded.metadata().shard_size).unwrap();
        assert!(data_region_len > payload.len());
        assert!(
            sharded.storage()[payload.len()..data_region_len]
                .iter()
                .all(|&b| b == 0)
        );
    }

    #[test]
    fn valid_options() {
        let split_options = DistributionOptions::default();
        assert!(split_options.min_shard_size > 1);
    }

    #[test]
    fn validation_errors() {
        let one = [NodeInfo {
            target: NodeTarget::Local,
            free_bytes: 1024,
            availability: Availability::High,
        }];
        assert!(matches!(
            distribute_shards(
                &[],
                FaultTolerance { high: 1, low: 0 },
                100,
                DistributionOptions::default()
            ),
            Err(ShardError::InsufficientNodes)
        ));
        assert!(matches!(
            distribute_shards(
                &one,
                FaultTolerance { high: 1, low: 0 },
                100,
                DistributionOptions::default()
            ),
            Err(ShardError::InsufficientNodes)
        ));

        let two = [
            NodeInfo {
                target: NodeTarget::Local,
                free_bytes: 1024,
                availability: Availability::High,
            },
            NodeInfo {
                target: remote("n1"),
                free_bytes: 1024,
                availability: Availability::Low,
            },
        ];
        assert!(matches!(
            distribute_shards(
                &two,
                FaultTolerance { high: 0, low: 0 },
                100,
                DistributionOptions::default()
            ),
            Err(ShardError::InvalidFaultTolerance)
        ));
        assert!(matches!(
            distribute_shards(
                &two,
                FaultTolerance { high: 1, low: 1 },
                100,
                DistributionOptions::default()
            ),
            Err(ShardError::InvalidFaultTolerance)
        ));
        assert!(matches!(
            distribute_shards(
                &two,
                FaultTolerance { high: 2, low: 0 },
                100,
                DistributionOptions::default()
            ),
            Err(ShardError::InvalidFaultTolerance)
        ));
        assert!(matches!(
            distribute_shards(
                &two,
                FaultTolerance { high: 0, low: 2 },
                100,
                DistributionOptions::default()
            ),
            Err(ShardError::InvalidFaultTolerance)
        ));

        let tiny = [
            NodeInfo {
                target: NodeTarget::Local,
                free_bytes: 10,
                availability: Availability::High,
            },
            NodeInfo {
                target: remote("n1"),
                free_bytes: 10,
                availability: Availability::High,
            },
        ];
        assert!(matches!(
            distribute_shards(
                &tiny,
                FaultTolerance { high: 1, low: 0 },
                100,
                DistributionOptions::default()
            ),
            Err(ShardError::InsufficientClusterCapacity)
        ));
    }

    #[test]
    fn minimal_2_node_clusters_empty_file_and_base_w_2() {
        let nodes = [
            NodeInfo {
                target: NodeTarget::Local,
                free_bytes: 10_000,
                availability: Availability::High,
            },
            NodeInfo {
                target: remote("la0"),
                free_bytes: 10_000,
                availability: Availability::Low,
            },
        ];

        let plan = distribute_shards(
            &nodes,
            FaultTolerance { high: 0, low: 1 },
            1000,
            DistributionOptions::default(),
        )
        .unwrap();
        verify_plan(&nodes, FaultTolerance { high: 0, low: 1 }, 1000, &plan);
        assert_eq!(plan.shard_counts.data, 2);
        assert_eq!(plan.shard_counts.parity, 2);
        assert_eq!(plan.shard_size, 500);

        let empty_plan = distribute_shards(
            &nodes,
            FaultTolerance { high: 1, low: 0 },
            0,
            DistributionOptions::default(),
        )
        .unwrap();
        verify_plan(&nodes, FaultTolerance { high: 1, low: 0 }, 0, &empty_plan);
        assert_eq!(empty_plan.shard_size, 2);
    }

    #[test]
    fn per_node_proportional_weight_scaling_and_breadth_first_parity_minimization() {
        let opts = DistributionOptions {
            min_shard_size: 0,
            ..DistributionOptions::default()
        };

        {
            let nodes = [
                NodeInfo {
                    target: NodeTarget::Local,
                    free_bytes: 100_000,
                    availability: Availability::High,
                },
                NodeInfo {
                    target: remote("n1"),
                    free_bytes: 80_000,
                    availability: Availability::High,
                },
                NodeInfo {
                    target: remote("n2"),
                    free_bytes: 60_000,
                    availability: Availability::High,
                },
                NodeInfo {
                    target: remote("n3"),
                    free_bytes: 10_000,
                    availability: Availability::High,
                },
            ];
            let f = FaultTolerance { high: 1, low: 0 };
            let plan = distribute_shards(&nodes, f, 36_000, opts).unwrap();
            verify_plan(&nodes, f, 36_000, &plan);
            assert_eq!(plan.shard_counts.data, 4);
            assert_eq!(plan.shard_counts.parity, 2);
            assert_eq!(plan.shard_size, 9_000);
            assert_eq!(plan.allocations[0].shard_counts.total(), 2);
            assert_eq!(plan.allocations[1].shard_counts.total(), 2);
            assert_eq!(plan.allocations[2].shard_counts.total(), 1);
            assert_eq!(plan.allocations[3].shard_counts.total(), 1);
        }

        {
            let nodes = [
                NodeInfo {
                    target: remote("n0"),
                    free_bytes: 100_000,
                    availability: Availability::High,
                },
                NodeInfo {
                    target: remote("n1"),
                    free_bytes: 80_000,
                    availability: Availability::High,
                },
                NodeInfo {
                    target: remote("n2"),
                    free_bytes: 60_000,
                    availability: Availability::High,
                },
                NodeInfo {
                    target: remote("n3"),
                    free_bytes: 50_000,
                    availability: Availability::High,
                },
                NodeInfo {
                    target: remote("n4"),
                    free_bytes: 10_000,
                    availability: Availability::High,
                },
            ];
            let f = FaultTolerance { high: 2, low: 0 };
            let plan = distribute_shards(&nodes, f, 40_000, opts).unwrap();
            verify_plan(&nodes, f, 40_000, &plan);
            assert_eq!(plan.shard_counts.data, 5);
            assert_eq!(plan.shard_counts.parity, 4);
            for alloc in &plan.allocations[..4] {
                assert_eq!(alloc.shard_counts.total(), 2);
            }
            assert_eq!(plan.allocations[4].shard_counts.total(), 1);
        }
    }

    #[test]
    fn no_availability_bias_larger_la_nodes_scale_and_get_data_shards() {
        let opts = DistributionOptions {
            min_shard_size: 0,
            ..DistributionOptions::default()
        };

        {
            let nodes = [
                NodeInfo {
                    target: remote("ha0"),
                    free_bytes: 10_000,
                    availability: Availability::High,
                },
                NodeInfo {
                    target: remote("ha1"),
                    free_bytes: 10_000,
                    availability: Availability::High,
                },
                NodeInfo {
                    target: remote("la0"),
                    free_bytes: 100_000,
                    availability: Availability::Low,
                },
                NodeInfo {
                    target: remote("la1"),
                    free_bytes: 100_000,
                    availability: Availability::Low,
                },
            ];
            let f = FaultTolerance { high: 1, low: 1 };
            let plan = distribute_shards(&nodes, f, 32_000, opts).unwrap();
            verify_plan(&nodes, f, 32_000, &plan);
            assert_eq!(plan.shard_counts.data, 4);
            assert_eq!(plan.allocations[0].shard_counts.total(), 1);
            assert_eq!(plan.allocations[1].shard_counts.total(), 1);
            assert_eq!(plan.allocations[2].shard_counts.total(), 3);
            assert_eq!(plan.allocations[3].shard_counts.total(), 3);
        }

        {
            let nodes_tight = [
                NodeInfo {
                    target: remote("ha_small"),
                    free_bytes: 10_000,
                    availability: Availability::High,
                },
                NodeInfo {
                    target: remote("la0"),
                    free_bytes: 15_000,
                    availability: Availability::Low,
                },
                NodeInfo {
                    target: remote("la1"),
                    free_bytes: 14_000,
                    availability: Availability::Low,
                },
                NodeInfo {
                    target: remote("la2"),
                    free_bytes: 13_000,
                    availability: Availability::Low,
                },
            ];
            let f = FaultTolerance { high: 0, low: 1 };
            let plan = distribute_shards(&nodes_tight, f, 20_000, opts).unwrap();
            verify_plan(&nodes_tight, f, 20_000, &plan);
            assert_eq!(plan.shard_counts.data, 3);
            assert_eq!(plan.allocations[0].shard_counts.data, 0);
            assert_eq!(plan.allocations[1].shard_counts.data, 1);
            assert_eq!(plan.allocations[2].shard_counts.data, 1);
            assert_eq!(plan.allocations[3].shard_counts.data, 1);
        }
    }

    #[test]
    fn surv_ha_zero_does_not_generate_excess_parity() {
        let nodes = [
            NodeInfo {
                target: remote("ha0"),
                free_bytes: 10_000_000,
                availability: Availability::High,
            },
            NodeInfo {
                target: remote("ha1"),
                free_bytes: 10_000_000,
                availability: Availability::High,
            },
            NodeInfo {
                target: remote("la0"),
                free_bytes: 10_000,
                availability: Availability::Low,
            },
            NodeInfo {
                target: remote("la1"),
                free_bytes: 10_000,
                availability: Availability::Low,
            },
            NodeInfo {
                target: remote("la2"),
                free_bytes: 10_000,
                availability: Availability::Low,
            },
            NodeInfo {
                target: remote("la3"),
                free_bytes: 10_000,
                availability: Availability::Low,
            },
        ];
        let f = FaultTolerance { high: 2, low: 1 };
        let opts = DistributionOptions {
            min_shard_size: 0,
            ..DistributionOptions::default()
        };

        let plan = distribute_shards(&nodes, f, 15_000, opts).unwrap();
        verify_plan(&nodes, f, 15_000, &plan);
        assert_eq!(plan.shard_counts.data, 3);
        assert_eq!(plan.allocations[0].shard_counts.total(), 1);
        assert_eq!(plan.allocations[1].shard_counts.total(), 1);
        assert_eq!(plan.shard_counts.parity, 3);
    }

    #[test]
    fn tight_bottleneck_node_dropped_symmetrically_when_other_tier_pinned_at_f() {
        let opts = DistributionOptions {
            min_shard_size: 0,
            ..DistributionOptions::default()
        };

        {
            let nodes = [
                NodeInfo {
                    target: remote("ha0"),
                    free_bytes: 5000,
                    availability: Availability::High,
                },
                NodeInfo {
                    target: remote("ha1"),
                    free_bytes: 5000,
                    availability: Availability::High,
                },
                NodeInfo {
                    target: remote("ha2"),
                    free_bytes: 5000,
                    availability: Availability::High,
                },
                NodeInfo {
                    target: remote("ha_tight"),
                    free_bytes: 350,
                    availability: Availability::High,
                },
                NodeInfo {
                    target: remote("la0"),
                    free_bytes: 170,
                    availability: Availability::Low,
                },
                NodeInfo {
                    target: remote("la1"),
                    free_bytes: 170,
                    availability: Availability::Low,
                },
                NodeInfo {
                    target: remote("la2"),
                    free_bytes: 170,
                    availability: Availability::Low,
                },
                NodeInfo {
                    target: remote("la3"),
                    free_bytes: 170,
                    availability: Availability::Low,
                },
                NodeInfo {
                    target: remote("la4"),
                    free_bytes: 170,
                    availability: Availability::Low,
                },
                NodeInfo {
                    target: remote("la5"),
                    free_bytes: 170,
                    availability: Availability::Low,
                },
            ];
            let f = FaultTolerance { high: 1, low: 6 };
            let plan = distribute_shards(&nodes, f, 1040, opts).unwrap();
            verify_plan(&nodes, f, 1040, &plan);
        }

        {
            let nodes = [
                NodeInfo {
                    target: remote("la0"),
                    free_bytes: 5000,
                    availability: Availability::Low,
                },
                NodeInfo {
                    target: remote("la1"),
                    free_bytes: 5000,
                    availability: Availability::Low,
                },
                NodeInfo {
                    target: remote("la2"),
                    free_bytes: 5000,
                    availability: Availability::Low,
                },
                NodeInfo {
                    target: remote("la_tight"),
                    free_bytes: 350,
                    availability: Availability::Low,
                },
                NodeInfo {
                    target: remote("ha0"),
                    free_bytes: 170,
                    availability: Availability::High,
                },
                NodeInfo {
                    target: remote("ha1"),
                    free_bytes: 170,
                    availability: Availability::High,
                },
                NodeInfo {
                    target: remote("ha2"),
                    free_bytes: 170,
                    availability: Availability::High,
                },
                NodeInfo {
                    target: remote("ha3"),
                    free_bytes: 170,
                    availability: Availability::High,
                },
                NodeInfo {
                    target: remote("ha4"),
                    free_bytes: 170,
                    availability: Availability::High,
                },
                NodeInfo {
                    target: remote("ha5"),
                    free_bytes: 170,
                    availability: Availability::High,
                },
            ];
            let f = FaultTolerance { high: 6, low: 1 };
            let plan = distribute_shards(&nodes, f, 1040, opts).unwrap();
            verify_plan(&nodes, f, 1040, &plan);
        }
    }

    #[test]
    fn dead_nodes_filtered_and_node_cap_trims_by_largest_free_bytes() {
        let mut nodes = Vec::with_capacity(14);
        for _ in 0..5 {
            nodes.push(NodeInfo {
                target: remote("ha_ok"),
                free_bytes: 50_000,
                availability: Availability::High,
            });
        }
        for _ in 5..9 {
            nodes.push(NodeInfo {
                target: remote("ha_dead"),
                free_bytes: 0,
                availability: Availability::High,
            });
        }
        for _ in 9..14 {
            nodes.push(NodeInfo {
                target: remote("la_big"),
                free_bytes: 200_000,
                availability: Availability::Low,
            });
        }

        let f = FaultTolerance { high: 1, low: 1 };
        let opts = DistributionOptions {
            min_shard_size: 16 * 1024,
            ..DistributionOptions::default()
        };
        let plan = distribute_shards(&nodes, f, 64 * 1024, opts).unwrap();
        verify_plan(&nodes, f, 64 * 1024, &plan);
        assert_eq!(plan.shard_counts.data, 4);
        for alloc in &plan.allocations[5..9] {
            assert_eq!(alloc.shard_counts.total(), 0);
        }
        for alloc in &plan.allocations[9..14] {
            assert!(alloc.shard_counts.total() >= 1);
        }
    }

    #[test]
    fn shard_alignment_matches_sharded_file_from_file_byte_for_byte() {
        let mut nodes = Vec::with_capacity(240);
        for _ in 0..120 {
            nodes.push(NodeInfo {
                target: remote("ha"),
                free_bytes: 100_000,
                availability: Availability::High,
            });
        }
        for _ in 120..240 {
            nodes.push(NodeInfo {
                target: remote("la"),
                free_bytes: 100_000,
                availability: Availability::Low,
            });
        }
        let f = FaultTolerance { high: 40, low: 60 };
        let opts = DistributionOptions {
            min_shard_size: 0,
            max_total_shards: u32::MAX,
        };
        let file_size: u64 = 350; // raw ceil(350 / 140) = 3 (odd) -> aligns to 4

        let plan = distribute_shards(&nodes, f, file_size, opts).unwrap();
        verify_plan(&nodes, f, file_size, &plan);
        assert_eq!(plan.shard_counts.data, 140);
        assert_eq!(plan.shard_counts.parity, 100);
        assert_eq!(plan.shard_size, 4);

        let tmp = TempDir::new().unwrap();
        let path = tmp.path().join("gf16_boundary.bin");
        let mut payload = [0u8; 350];
        for (i, b) in payload.iter_mut().enumerate() {
            *b = (i.wrapping_mul(7).wrapping_add(1)) as u8;
        }
        File::create(&path).unwrap().write_all(&payload).unwrap();

        let sf = from_file(&path, plan.shard_counts, plan.shard_size).unwrap();
        assert_eq!(sf.metadata().shard_size, plan.shard_size);
    }

    #[test]
    fn hard_limits_reject_infeasible_min_shard_size_and_max_total_shards() {
        {
            let nodes: Vec<NodeInfo> = (0..20)
                .map(|_| NodeInfo {
                    target: remote("n"),
                    free_bytes: 5 * 1024,
                    availability: Availability::High,
                })
                .collect();
            let f = FaultTolerance { high: 2, low: 0 };
            assert!(matches!(
                distribute_shards(
                    &nodes,
                    f,
                    64 * 1024,
                    DistributionOptions {
                        min_shard_size: 16 * 1024,
                        ..DistributionOptions::default()
                    },
                ),
                Err(ShardError::InsufficientClusterCapacity)
            ));
            let plan = distribute_shards(
                &nodes,
                f,
                64 * 1024,
                DistributionOptions {
                    min_shard_size: 0,
                    ..DistributionOptions::default()
                },
            )
            .unwrap();
            verify_plan(&nodes, f, 64 * 1024, &plan);
            assert!(plan.shard_counts.data > 4);
        }

        {
            let nodes: Vec<NodeInfo> = (0..600)
                .map(|i| NodeInfo {
                    target: if i == 0 {
                        NodeTarget::Local
                    } else {
                        remote("node")
                    },
                    free_bytes: 10_000,
                    availability: if i % 3 == 0 {
                        Availability::High
                    } else {
                        Availability::Low
                    },
                })
                .collect();
            let f = FaultTolerance { high: 5, low: 10 };
            assert!(matches!(
                distribute_shards(
                    &nodes,
                    f,
                    4_000_000,
                    DistributionOptions {
                        min_shard_size: 0,
                        max_total_shards: DEFAULT_MAX_TOTAL_SHARDS,
                    },
                ),
                Err(ShardError::InsufficientClusterCapacity)
            ));
            let plan = distribute_shards(
                &nodes,
                f,
                4_000_000,
                DistributionOptions {
                    min_shard_size: 0,
                    max_total_shards: u32::MAX,
                },
            )
            .unwrap();
            verify_plan(&nodes, f, 4_000_000, &plan);
            assert!(plan.shard_counts.data >= 400);
        }
    }

    struct SplitMix64(u64);

    impl SplitMix64 {
        fn next_u64(&mut self) -> u64 {
            self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
            let mut z = self.0;
            z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
            z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
            z ^ (z >> 31)
        }

        fn range_inclusive(&mut self, lo: u64, hi: u64) -> u64 {
            lo + (self.next_u64() % (hi - lo + 1))
        }

        fn boolean(&mut self) -> bool {
            (self.next_u64() & 1) == 1
        }
    }

    #[test]
    fn randomized_property_test_across_diverse_cluster_configurations() {
        let mut rng = SplitMix64(0x5eed_cafe_1234_5678);

        for _ in 0..250 {
            let p = rng.range_inclusive(2, 120) as usize;
            let mut nodes = Vec::with_capacity(p);
            let mut ha_count: u32 = 0;
            let mut la_count: u32 = 0;

            for idx in 0..p {
                let kind = rng.range_inclusive(0, 5);
                let free = match kind {
                    0 => 0,
                    1 => rng.range_inclusive(1, 500),
                    2 => rng.range_inclusive(500, 50_000),
                    _ => rng.range_inclusive(50_000, 5_000_000),
                };
                let avail = if rng.boolean() {
                    Availability::High
                } else {
                    Availability::Low
                };
                nodes.push(NodeInfo {
                    target: if idx == 0 {
                        NodeTarget::Local
                    } else {
                        remote("peer")
                    },
                    free_bytes: free,
                    availability: avail,
                });
                match avail {
                    Availability::High => ha_count += 1,
                    Availability::Low => la_count += 1,
                }
            }

            let max_fh = ha_count.min((p - 1) as u32);
            let fh = if max_fh == 0 {
                0
            } else {
                rng.range_inclusive(0, u64::from(max_fh)) as u32
            };
            let rem_f = (p - 1) as u32 - fh;
            let max_fl = la_count.min(rem_f);
            let mut fl = if max_fl == 0 {
                0
            } else {
                rng.range_inclusive(0, u64::from(max_fl)) as u32
            };
            if fh == 0 && fl == 0 {
                if ha_count > 0 {
                    continue;
                }
                fl = 1;
            }

            let f = FaultTolerance { high: fh, low: fl };
            let file_size = match rng.range_inclusive(0, 4) {
                0 => 0,
                1 => rng.range_inclusive(1, 200),
                2 => rng.range_inclusive(200, 100_000),
                _ => rng.range_inclusive(100_000, 10_000_000),
            };
            let opts = DistributionOptions {
                min_shard_size: match rng.range_inclusive(0, 2) {
                    0 => 0,
                    1 => 4 * 1024,
                    _ => 16 * 1024,
                },
                max_total_shards: match rng.range_inclusive(0, 2) {
                    0 => DEFAULT_MAX_TOTAL_SHARDS,
                    1 => 64,
                    _ => u32::MAX,
                },
            };

            match distribute_shards(&nodes, f, file_size, opts) {
                Ok(plan) => verify_plan(&nodes, f, file_size, &plan),
                Err(err) => assert!(matches!(err, ShardError::InsufficientClusterCapacity)),
            }
        }
    }
}
