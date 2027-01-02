//! BEP 52（BitTorrent v2）Merkle 树辅助函数（M23，见 `docs/plan.md` §6 M23）。
//!
//! 规范要点（BEP 52 `pieces root` / `piece layers`）：
//! - Merkle 树的叶子固定是文件按 **16 KiB** 切块后的 SHA-256；最后一块可不足 16 KiB，
//!   按实际字节哈希（不补零）；
//! - 叶子数不是 2 的幂时，右侧用 **32 字节全零哈希**补齐到 2 的幂；内部节点为
//!   `SHA-256(left || right)`；
//! - `pieces root` 是整棵树的根；文件长度不超过 `piece length` 时没有 piece layer，
//!   其唯一 piece 的期望哈希就是 `pieces root`；
//! - 文件长度大于 `piece length` 时，`piece layers` 字典里存的是「每个哈希覆盖
//!   `piece length` 字节」那一层的哈希（高度 `log2(piece_length / 16 KiB)`），
//!   并且只存储覆盖实际数据的哈希（右侧纯填充子树省略）；重建根时用该高度的
//!   「全零子树哈希」补齐到 2 的幂。
//!
//! 本模块只做纯计算，不读 I/O；对非法参数返回 `None`/空 `Vec`，不 panic。

use sha2::{Digest, Sha256};

/// v2 Merkle 树的叶子块大小（16 KiB，BEP 52 固定值）。
pub const V2_BLOCK_SIZE: usize = 16 * 1024;

/// v2 `piece length` 的下限（16 KiB）。
pub const V2_MIN_PIECE_LENGTH: u32 = 16 * 1024;

/// 校验 v2 `piece length`：必须是 2 的幂且不小于 16 KiB。
pub fn is_valid_piece_length(piece_length: u32) -> bool {
    piece_length >= V2_MIN_PIECE_LENGTH && piece_length.is_power_of_two()
}

/// piece 层相对叶子层的高度：`log2(piece_length / 16 KiB)`。
///
/// `piece_length` 非法时返回 `None`。例如 16 KiB → 0（叶子层本身），
/// 32 KiB → 1，128 KiB → 3。
pub fn piece_layer_height(piece_length: u32) -> Option<u32> {
    if !is_valid_piece_length(piece_length) {
        return None;
    }
    let block_shift = (V2_BLOCK_SIZE as u32).trailing_zeros();
    Some(piece_length.trailing_zeros() - block_shift)
}

/// 计算两个 32 字节子节点拼接后的 SHA-256 父节点。
fn hash_pair(left: &[u8; 32], right: &[u8; 32]) -> [u8; 32] {
    let mut hasher = Sha256::new();
    hasher.update(left);
    hasher.update(right);
    hasher.finalize().into()
}

/// 单个 16 KiB 块（最后一块可更短）的叶子哈希：SHA-256(块字节，不补零)。
pub fn block_hash(block: &[u8]) -> [u8; 32] {
    Sha256::digest(block).into()
}

/// 高度 `height` 处「全零子树」的哈希：高度 0 是 32 字节全零，
/// 高度 `h + 1` 是 `SHA-256(z_h || z_h)`。
///
/// 用来补齐被 `piece layers` 省略的纯填充节点（这些节点覆盖的叶子全为零哈希）。
pub fn zero_hash_at_height(height: u32) -> [u8; 32] {
    let mut hash = [0u8; 32];
    for _ in 0..height {
        hash = hash_pair(&hash, &hash);
    }
    hash
}

/// 把节点列表两两哈希归约到单个根；要求 `nodes` 非空且长度为 2 的幂（否则 `None`）。
fn reduce_full_layer(nodes: &[[u8; 32]]) -> Option<[u8; 32]> {
    if nodes.is_empty() || !nodes.len().is_power_of_two() {
        return None;
    }
    let mut current = nodes.to_vec();
    while current.len() > 1 {
        let mut next = Vec::with_capacity(current.len() / 2);
        for pair in current.chunks_exact(2) {
            next.push(hash_pair(&pair[0], &pair[1]));
        }
        current = next;
    }
    current.first().copied()
}

/// 把文件的 16 KiB 块哈希作为叶子，右侧补 32 字节零哈希到 2 的幂后逐层归约得到根。
///
/// 空文件没有 `pieces root`，返回 `None`。
pub fn file_root(data: &[u8]) -> Option<[u8; 32]> {
    let mut leaves: Vec<[u8; 32]> = data.chunks(V2_BLOCK_SIZE).map(block_hash).collect();
    if leaves.is_empty() {
        return None;
    }
    let padded = leaves.len().next_power_of_two();
    leaves.resize(padded, [0u8; 32]);
    reduce_full_layer(&leaves)
}

/// 计算 `file_length > piece_length` 的文件的 piece 层哈希（仅覆盖实际数据的部分）。
///
/// 返回长度为 `ceil(data.len() / piece_length)` 的哈希列表，顺序与 piece 索引一致；
/// 当 `piece_length` 非法或 `data.len() <= piece_length`（没有 piece layer）时返回空 `Vec`。
pub fn piece_layer(data: &[u8], piece_length: u32) -> Vec<[u8; 32]> {
    let Some(height) = piece_layer_height(piece_length) else {
        return Vec::new();
    };
    if data.len() as u64 <= u64::from(piece_length) {
        return Vec::new();
    }
    let mut nodes: Vec<[u8; 32]> = data.chunks(V2_BLOCK_SIZE).map(block_hash).collect();
    let padded = nodes.len().next_power_of_two();
    nodes.resize(padded, [0u8; 32]);
    for _ in 0..height {
        let mut next = Vec::with_capacity(nodes.len() / 2);
        for pair in nodes.chunks_exact(2) {
            next.push(hash_pair(&pair[0], &pair[1]));
        }
        nodes = next;
    }
    let stored = data.len().div_ceil(piece_length as usize);
    nodes.truncate(stored.min(nodes.len()));
    nodes
}

/// 由 `piece layers` 中存储的 piece 层哈希重建 merkle root。
///
/// `layer` 只含覆盖实际数据的哈希（尾部纯填充节点已省略）；用高度 `h` 的全零子树哈希
/// 补齐到 2 的幂后逐层归约。`piece_length` 非法、`layer` 为空或补齐前长度已越界时返回 `None`。
pub fn root_from_piece_layer(layer: &[[u8; 32]], piece_length: u32) -> Option<[u8; 32]> {
    let height = piece_layer_height(piece_length)?;
    if layer.is_empty() {
        return None;
    }
    let pad = zero_hash_at_height(height);
    let mut nodes = layer.to_vec();
    let padded = nodes.len().next_power_of_two();
    nodes.resize(padded, pad);
    reduce_full_layer(&nodes)
}

/// 计算某个 piece（实际字节数 ≤ `piece_length`）在 piece 层的哈希。
///
/// 用于校验多 piece 文件的单个 piece：把 piece 字节按 16 KiB 切块哈希为叶子，
/// 右侧补 32 字节零哈希到恰好 `2^h` 个叶子（`h = log2(piece_length / 16 KiB)`），
/// 再归约 `h` 层得到该 piece 对应高度 `h` 的节点哈希。
///
/// 空数据、`piece_length` 非法或数据超过 `piece_length` 时返回 `None`。
pub fn piece_hash_at_layer(data: &[u8], piece_length: u32) -> Option<[u8; 32]> {
    let height = piece_layer_height(piece_length)?;
    if data.is_empty() || data.len() as u64 > u64::from(piece_length) {
        return None;
    }
    // 每个 piece 的 16 KiB 块数 = 2^h（不是 piece_length 字节数）。
    let leaf_capacity = 1usize.checked_shl(height)?;
    let mut nodes: Vec<[u8; 32]> = data.chunks(V2_BLOCK_SIZE).map(block_hash).collect();
    if nodes.len() > leaf_capacity {
        return None;
    }
    nodes.resize(leaf_capacity, [0u8; 32]);
    for _ in 0..height {
        let mut next = Vec::with_capacity(nodes.len() / 2);
        for pair in nodes.chunks_exact(2) {
            next.push(hash_pair(&pair[0], &pair[1]));
        }
        nodes = next;
    }
    nodes.first().copied()
}

/// 校验并归约一个「完整层」（长度必须是 2 的幂，不补零）到根。
///
/// 用于 magnet 通过 hash request 取回的完整 piece 层（包含填充节点）的根校验。
pub fn root_from_full_layer(layer: &[[u8; 32]]) -> Option<[u8; 32]> {
    reduce_full_layer(layer)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample(len: usize) -> Vec<u8> {
        (0..len)
            .map(|index| ((index as u64 * 31 + 7) % 256) as u8)
            .collect()
    }

    #[test]
    fn piece_length_validation_and_height() {
        assert!(!is_valid_piece_length(0));
        assert!(!is_valid_piece_length(16383));
        assert!(!is_valid_piece_length(24576));
        assert!(!is_valid_piece_length(24 * 1024));
        assert!(is_valid_piece_length(16384));
        assert!(is_valid_piece_length(32768));
        assert!(is_valid_piece_length(128 * 1024));
        assert_eq!(piece_layer_height(16384), Some(0));
        assert_eq!(piece_layer_height(32768), Some(1));
        assert_eq!(piece_layer_height(128 * 1024), Some(3));
        assert_eq!(piece_layer_height(12345), None);
    }

    #[test]
    fn single_block_root_is_leaf_hash() {
        let data = sample(100);
        assert_eq!(file_root(&data), Some(block_hash(&data)));
        assert_eq!(file_root(&[]), None);
    }

    #[test]
    fn root_pads_zero_leaf_hashes() {
        // 3 个块：叶子 L0,L1,L2 右侧补一个零哈希。
        let data = sample(2 * V2_BLOCK_SIZE + 100);
        let l0 = block_hash(&data[..V2_BLOCK_SIZE]);
        let l1 = block_hash(&data[V2_BLOCK_SIZE..2 * V2_BLOCK_SIZE]);
        let l2 = block_hash(&data[2 * V2_BLOCK_SIZE..]);
        let expected = hash_pair(&hash_pair(&l0, &l1), &hash_pair(&l2, &[0u8; 32]));
        assert_eq!(file_root(&data), Some(expected));

        // 恰好 2 个块：不需要补零。
        let data = sample(2 * V2_BLOCK_SIZE);
        let l0 = block_hash(&data[..V2_BLOCK_SIZE]);
        let l1 = block_hash(&data[V2_BLOCK_SIZE..]);
        assert_eq!(file_root(&data), Some(hash_pair(&l0, &l1)));
    }

    #[test]
    fn zero_hash_at_height_chains_hash_pairs() {
        assert_eq!(zero_hash_at_height(0), [0u8; 32]);
        let z1 = hash_pair(&[0u8; 32], &[0u8; 32]);
        assert_eq!(zero_hash_at_height(1), z1);
        assert_eq!(zero_hash_at_height(2), hash_pair(&z1, &z1));
    }

    #[test]
    fn piece_layer_height_zero_matches_block_hashes() {
        let piece_length = 16384u32;
        let data = sample(40000); // 3 个 piece：16384、16384、7232
        let layer = piece_layer(&data, piece_length);
        assert_eq!(layer.len(), 3);
        assert_eq!(layer[0], block_hash(&data[..16384]));
        assert_eq!(layer[1], block_hash(&data[16384..32768]));
        assert_eq!(layer[2], block_hash(&data[32768..]));
        assert_eq!(
            root_from_piece_layer(&layer, piece_length),
            file_root(&data)
        );
    }

    #[test]
    fn piece_layer_height_one_pads_zero_subtree_hash() {
        // 5 个 16 KiB 块，piece_length = 32 KiB（h = 1）→ 3 个 piece 哈希：
        // N0=H(L0,L1)、N1=H(L2,L3)、N2=H(L4,0)；完整层补 N3=H(0,0)=zero_hash_at_height(1)。
        let piece_length = 32768u32;
        let data = sample(5 * V2_BLOCK_SIZE);
        let leaves: Vec<[u8; 32]> = data.chunks(V2_BLOCK_SIZE).map(block_hash).collect();
        let n0 = hash_pair(&leaves[0], &leaves[1]);
        let n1 = hash_pair(&leaves[2], &leaves[3]);
        let n2 = hash_pair(&leaves[4], &[0u8; 32]);
        let layer = piece_layer(&data, piece_length);
        assert_eq!(layer, vec![n0, n1, n2]);
        assert_eq!(layer.len(), 3, "ceil(81920 / 32768) = 3");
        assert_eq!(
            root_from_piece_layer(&layer, piece_length),
            file_root(&data)
        );

        // 每个 piece 的实际字节哈希都能得到层中对应节点。
        assert_eq!(piece_hash_at_layer(&data[..32768], piece_length), Some(n0));
        assert_eq!(
            piece_hash_at_layer(&data[32768..65536], piece_length),
            Some(n1)
        );
        assert_eq!(piece_hash_at_layer(&data[65536..], piece_length), Some(n2));

        // 篡改一个哈希 → 重建根不匹配。
        let mut broken = layer.clone();
        broken[1][0] ^= 0xFF;
        assert_ne!(
            root_from_piece_layer(&broken, piece_length),
            file_root(&data)
        );
    }

    #[test]
    fn short_last_piece_pads_zero_leaf_hashes() {
        let piece_length = 32768u32;
        let data = sample(40000); // 2 个 piece：32768 与 7232
        let layer = piece_layer(&data, piece_length);
        assert_eq!(layer.len(), 2);
        let l0 = block_hash(&data[..16384]);
        let l1 = block_hash(&data[16384..32768]);
        let l2 = block_hash(&data[32768..]);
        assert_eq!(layer[0], hash_pair(&l0, &l1));
        assert_eq!(layer[1], hash_pair(&l2, &[0u8; 32]));
        assert_eq!(
            piece_hash_at_layer(&data[32768..], piece_length),
            Some(layer[1])
        );
        assert_eq!(
            root_from_piece_layer(&layer, piece_length),
            file_root(&data)
        );
    }

    #[test]
    fn small_files_have_no_piece_layer() {
        let data = sample(100);
        assert!(piece_layer(&data, 16384).is_empty());
        assert!(piece_layer(&sample(16384), 16384).is_empty());
        assert!(piece_layer(&sample(10), 12345).is_empty());
        assert!(piece_hash_at_layer(&[], 16384).is_none());
        assert!(piece_hash_at_layer(&sample(16385), 16384).is_none());
    }

    #[test]
    fn large_piece_length_uses_only_2_pow_height_leaves() {
        // piece_length = 1 MiB（h = 6，每 piece 64 个 16 KiB 块）：只应补齐到 64 个叶子，
        // 而不是 piece_length 字节数量级的数组。
        let piece_length = 1024 * 1024;
        let data = sample(1000);
        let leaf = block_hash(&data);
        let layer = vec![[0u8; 32]; 64];
        let expected = root_from_piece_layer(
            &{
                let mut v = layer.clone();
                v[0] = leaf;
                v
            },
            piece_length,
        )
        .expect("root");
        // 手工确认期望值：叶子 [leaf, 0...0] 归约 6 层。
        let mut nodes = vec![[0u8; 32]; 64];
        nodes[0] = leaf;
        for _ in 0..6 {
            nodes = nodes
                .chunks_exact(2)
                .map(|pair| hash_pair(&pair[0], &pair[1]))
                .collect();
        }
        assert_eq!(expected, nodes[0]);
        assert_eq!(piece_hash_at_layer(&data, piece_length), Some(expected));
    }

    #[test]
    fn full_layer_root_requires_power_of_two_length() {
        let leaves: Vec<[u8; 32]> = (0..4u8).map(|i| [i; 32]).collect();
        let root = root_from_full_layer(&leaves).expect("4 个节点应为 2 的幂");
        assert_eq!(
            root,
            hash_pair(
                &hash_pair(&leaves[0], &leaves[1]),
                &hash_pair(&leaves[2], &leaves[3])
            )
        );
        assert!(root_from_full_layer(&leaves[..3]).is_none());
        assert!(root_from_full_layer(&[]).is_none());
    }

    #[test]
    fn piece_layer_height_two_pads_zero_subtree_hash() {
        // 9 个 16 KiB 块、piece_length = 64 KiB（h = 2，每个 piece 覆盖 4 块）：
        // 完整树 16 个叶子 → 高度 2 有 4 个节点，存储 3 个（覆盖前 9 块），
        // 第 4 个是覆盖 4 个零叶子的全零子树哈希 z_2。
        let piece_length = 64 * 1024;
        let data = sample(9 * V2_BLOCK_SIZE);
        let layer = piece_layer(&data, piece_length);
        assert_eq!(layer.len(), 3);
        assert_eq!(
            root_from_piece_layer(&layer, piece_length),
            file_root(&data)
        );
        let leaves: Vec<[u8; 32]> = data.chunks(V2_BLOCK_SIZE).map(block_hash).collect();
        let h1 = |a: &[u8; 32], b: &[u8; 32]| hash_pair(a, b);
        let n0 = h1(&h1(&leaves[0], &leaves[1]), &h1(&leaves[2], &leaves[3]));
        assert_eq!(layer[0], n0);
        assert_eq!(
            piece_hash_at_layer(&data[..piece_length as usize], piece_length),
            Some(n0)
        );
    }
}
