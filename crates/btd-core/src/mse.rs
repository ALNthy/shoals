//! MSE/PE 加密（Message Stream Encryption / Protocol Encryption，M24，见 `docs/plan.md` §6 M24）。
//!
//! 实现与 libtorrent 2.0 MSE 兼容的最小完整握手与 RC4 流加密：
//! - 768 位 Diffie-Hellman（固定素数 + 生成元 2，私钥 160 位随机数），导出 96 字节大端公钥/共享密钥；
//! - 握手：发起方发 `Ya || PadA`，响应方回 `Yb || PadB`；发起方发
//!   `HASH('req1', S) || (HASH('req2', SKEY) XOR HASH('req3', S)) || E(VC || crypto_provide ||
//!   len(PadC) || PadC || len(IA)) || E(IA)`；响应方发 `E(VC || crypto_select || len(PadD) ||
//!   PadD)` 并交换（加密或明文）BitTorrent 握手；
//! - `SKEY` 为 20 字节 `info_hash`；`VC` 为 8 字节全零；`crypto_provide`/`crypto_select`
//!   位图：`0x01` 明文、`0x02` RC4；
//! - RC4 密钥：`SHA1("keyA" || S || SKEY)` 与 `SHA1("keyB" || S || SKEY)`；发起方发方向用
//!   `keyA`、收方向用 `keyB`，响应方相反；每个方向初始化后丢弃前 1024 字节密钥流；
//! - `PadA/PadB` 长度随机 0..=511，响应方/发起方分别在 512 字节窗口内搜索同步哈希/
//!   加密后的验证常量（`PadC/PadD` 同理，长度 0..=512）。
//!
//! 本模块只做协议与密码学计算（无 I/O 依赖，泛型 `AsyncRead + AsyncWrite`），
//! 不依赖额外密码学 crate：RC4 与 768 位模幂均为本文件内的纯 Rust 实现。

use std::io;
use std::pin::Pin;
use std::task::{Context, Poll};

use rand::{Rng, RngCore};
use sha1::{Digest, Sha1};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

use crate::peer::handshake::{self, Handshake, HandshakeError, PROTOCOL};

/// 768 位 DH 素数（libtorrent MSE 使用的固定素数，96 字节大端）。
const DH_PRIME: Limbs = [
    0x0000000000090563,
    0xf44c42e9a63a3621,
    0xe485b576625e7ec6,
    0x4fe1356d6d51c245,
    0x302b0a6df25f1437,
    0xef9519b3cd3a431b,
    0x514a08798e3404dd,
    0x020bbea63b139b22,
    0x29024e088a67cc74,
    0xc4c6628b80dc1cd1,
    0xc90fdaa22168c234,
    0xffffffffffffffff,
];

/// 768 位无符号整数（12 个 64 位小端 limb）。
type Limbs = [u64; 12];

/// 96 字节公钥/共享密钥长度。
pub const DH_KEY_LEN: usize = 96;

/// BitTorrent 标准握手长度。
const HANDSHAKE_LEN: usize = handshake::HANDSHAKE_LEN;

/// 发起方随机 padding 最大长度（不含）。
const MAX_PAD_LEN: usize = 512;

/// 出站加密策略（M24；入站始终同时接受明文与加密）。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum EncryptionPolicy {
    /// 禁用：出站只用明文标准握手（默认，保持既有行为不变）。
    #[default]
    Disabled,
    /// 尽力：先尝试 MSE（提供 RC4 与明文两种模式）；握手失败时重连并回退明文握手。
    Enabled,
    /// 强制：只尝试 MSE 且只提供 RC4；握手失败不回退明文。
    Forced,
}

impl EncryptionPolicy {
    /// 解析 CLI 字符串（`disabled` / `enabled` / `forced`，大小写不敏感）。
    pub fn parse(value: &str) -> Option<Self> {
        match value.to_ascii_lowercase().as_str() {
            "disabled" => Some(Self::Disabled),
            "enabled" => Some(Self::Enabled),
            "forced" => Some(Self::Forced),
            _ => None,
        }
    }

    /// CLI 字符串表示。
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Disabled => "disabled",
            Self::Enabled => "enabled",
            Self::Forced => "forced",
        }
    }
}

/// MSE 握手/协议错误。
#[derive(Debug, thiserror::Error)]
pub enum MseError {
    /// 底层 IO 错误或对端提前关闭。
    #[error("MSE IO 失败：{0}")]
    Io(#[from] io::Error),
    /// 协议错误（长度/同步/字段非法）。
    #[error("MSE 协议错误：{0}")]
    Protocol(&'static str),
    /// 对端 DH 公钥无效（不在 `[2, P-2]` 范围内）。
    #[error("MSE 对端公钥无效")]
    InvalidPublicKey,
    /// 对端在 MSE 发起后发送了明文 BitTorrent 握手（不支持 MSE）。
    #[error("对端发送明文握手（不支持 MSE）")]
    PeerPlaintext,
    /// 加密或明文 BitTorrent 握手校验失败。
    #[error("对端握手失败：{0}")]
    Handshake(#[from] HandshakeError),
    /// 混淆 info_hash 与本端 torrent 不匹配。
    #[error("MSE info_hash 不匹配")]
    InfoHashMismatch,
}

/// 协商后的流加密模式。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CryptoMode {
    /// 握手本身使用 MSE，但后续 BitTorrent 消息流为明文（`crypto_select = 0x01`）。
    Plaintext,
    /// 后续流使用 RC4 加密（`crypto_select = 0x02`）。
    Rc4,
}

/// MSE 握手完成后的结果。
pub struct Negotiated {
    /// 对端 BitTorrent 握手（已校验 info_hash / 非自连）。
    pub remote_handshake: Handshake,
    /// 协商的流加密模式。
    pub mode: CryptoMode,
    /// 发送方向 RC4（`mode == Rc4` 时为 `Some`）；否则 `None`。
    pub send: Option<Rc4>,
    /// 接收方向 RC4（`mode == Rc4` 时为 `Some`）；否则 `None`。
    pub recv: Option<Rc4>,
    /// 握手期间预读但尚未消费的原始字节（`mode == Rc4` 时为密文；交给读端包装器解密）。
    pub leftover: Vec<u8>,
}

impl Negotiated {
    /// 未使用 MSE 的普通明文握手结果（无加密、无预读字节）。
    pub fn plaintext(remote_handshake: Handshake) -> Self {
        Self {
            remote_handshake,
            mode: CryptoMode::Plaintext,
            send: None,
            recv: None,
            leftover: Vec::new(),
        }
    }
}

/// RC4 流加密状态（key-scheduling + PRGA；每个方向独立）。
#[derive(Clone)]
pub struct Rc4 {
    state: [u8; 256],
    i: u8,
    j: u8,
}

impl Rc4 {
    /// 用 `key` 初始化 RC4（空密钥按单字节 0 处理；MSE 密钥固定 20 字节）。
    fn new(key: &[u8]) -> Self {
        let fallback = [0u8; 1];
        let key = if key.is_empty() { &fallback[..] } else { key };
        let mut state = [0u8; 256];
        for (index, slot) in state.iter_mut().enumerate() {
            *slot = index as u8;
        }
        let mut j: u8 = 0;
        for i in 0..256usize {
            j = j.wrapping_add(state[i]).wrapping_add(key[i % key.len()]);
            state.swap(i, j as usize);
        }
        Self { state, i: 0, j: 0 }
    }

    /// 原地异或 `data`（加密与解密同一操作）。
    pub fn apply(&mut self, data: &mut [u8]) {
        for byte in data.iter_mut() {
            self.i = self.i.wrapping_add(1);
            self.j = self.j.wrapping_add(self.state[self.i as usize]);
            self.state.swap(self.i as usize, self.j as usize);
            let index = self.state[self.i as usize].wrapping_add(self.state[self.j as usize]);
            *byte ^= self.state[index as usize];
        }
    }

    /// 丢弃 `count` 字节密钥流（MSE：初始化后各方向丢弃 1024 字节）。
    fn discard(&mut self, count: usize) {
        let mut zeros = [0u8; 1024];
        let mut remaining = count;
        while remaining > 0 {
            let chunk = remaining.min(zeros.len());
            self.apply(&mut zeros[..chunk]);
            remaining -= chunk;
        }
    }
}

impl std::fmt::Debug for Rc4 {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Rc4(..)")
    }
}

// ---------------------------------------------------------------------------
// 768 位 DH 模幂（纯 Rust 定长实现）
// ---------------------------------------------------------------------------

/// 比较两个 768 位无符号数。
fn cmp_limbs(a: &Limbs, b: &Limbs) -> std::cmp::Ordering {
    for index in (0..12).rev() {
        match a[index].cmp(&b[index]) {
            std::cmp::Ordering::Equal => continue,
            other => return other,
        }
    }
    std::cmp::Ordering::Equal
}

/// `a -= b`（按 2^768 取模的 wrapping 减法；调用方保证结果语义正确）。
fn sub_limbs(a: &mut Limbs, b: &Limbs) {
    let mut borrow: u128 = 0;
    for index in 0..12 {
        let lhs = a[index] as u128;
        let rhs = b[index] as u128 + borrow;
        if lhs >= rhs {
            a[index] = (lhs - rhs) as u64;
            borrow = 0;
        } else {
            a[index] = ((1u128 << 64) + lhs - rhs) as u64;
            borrow = 1;
        }
    }
}

/// 把 1536 位乘积对 [`DH_PRIME`] 取模（逐位长除）。
fn reduce_mod(product: [u64; 24]) -> Limbs {
    let mut remainder = [0u64; 12];
    for bit_index in (0..1536).rev() {
        let bit = (product[bit_index / 64] >> (bit_index % 64)) & 1;
        let mut carry = bit;
        for limb in remainder.iter_mut() {
            let high = *limb >> 63;
            *limb = (*limb << 1) | carry;
            carry = high;
        }
        if carry != 0 || cmp_limbs(&remainder, &DH_PRIME) != std::cmp::Ordering::Less {
            sub_limbs(&mut remainder, &DH_PRIME);
        }
    }
    remainder
}

/// 768 位乘法并对 [`DH_PRIME`] 取模。
fn mul_mod(a: &Limbs, b: &Limbs) -> Limbs {
    let mut product = [0u64; 24];
    for (i, &ai) in a.iter().enumerate() {
        let mut carry: u128 = 0;
        for (j, &bj) in b.iter().enumerate() {
            let index = i + j;
            let cur = product[index] as u128 + (ai as u128) * (bj as u128) + carry;
            product[index] = cur as u64;
            carry = cur >> 64;
        }
        let mut index = i + 12;
        while carry != 0 && index < 24 {
            let cur = product[index] as u128 + carry;
            product[index] = cur as u64;
            carry = cur >> 64;
            index += 1;
        }
    }
    reduce_mod(product)
}

/// 从 96 字节大端表示导入 768 位整数。
fn limbs_from_be(bytes: &[u8; DH_KEY_LEN]) -> Limbs {
    let mut limbs = [0u64; 12];
    for (index, limb) in limbs.iter_mut().enumerate() {
        let start = DH_KEY_LEN - (index + 1) * 8;
        let mut buf = [0u8; 8];
        buf.copy_from_slice(&bytes[start..start + 8]);
        *limb = u64::from_be_bytes(buf);
    }
    limbs
}

/// 导出为 96 字节大端表示（左侧补零）。
fn limbs_to_be(limbs: &Limbs) -> [u8; DH_KEY_LEN] {
    let mut out = [0u8; DH_KEY_LEN];
    for (index, limb) in limbs.iter().enumerate() {
        let start = DH_KEY_LEN - (index + 1) * 8;
        out[start..start + 8].copy_from_slice(&limb.to_be_bytes());
    }
    out
}

/// `base^exponent mod P`（指数 20 字节大端，160 位；平方-乘算法）。
fn pow_mod(base: &Limbs, exponent: &[u8; 20]) -> Limbs {
    let one: Limbs = [1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0];
    let mut result = one;
    for &byte in exponent {
        for bit in (0..8).rev() {
            result = mul_mod(&result, &result);
            if (byte >> bit) & 1 == 1 {
                result = mul_mod(&result, base);
            }
        }
    }
    result
}

/// `P - 1`（用于校验对端公钥 `< P - 1`）。
fn prime_minus_one() -> Limbs {
    let mut p = DH_PRIME;
    let one: Limbs = [1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0];
    sub_limbs(&mut p, &one);
    p
}

/// 生成本端 160 位 DH 私钥（20 字节随机数，全零时重试）。
fn random_secret() -> [u8; 20] {
    loop {
        let mut secret = [0u8; 20];
        rand::thread_rng().fill_bytes(&mut secret);
        if secret.iter().any(|&byte| byte != 0) {
            return secret;
        }
    }
}

/// 由私钥计算 96 字节公钥 `2^secret mod P`。
fn public_key(secret: &[u8; 20]) -> [u8; DH_KEY_LEN] {
    let base: Limbs = [2, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0];
    limbs_to_be(&pow_mod(&base, secret))
}

/// 校验对端公钥（必须在 `[2, P-2]` 内）并计算 96 字节共享密钥 `Y^secret mod P`。
fn shared_secret(
    secret: &[u8; 20],
    remote: &[u8; DH_KEY_LEN],
) -> Result<[u8; DH_KEY_LEN], MseError> {
    let remote_limbs = limbs_from_be(remote);
    let two: Limbs = [2, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0];
    if cmp_limbs(&remote_limbs, &two) == std::cmp::Ordering::Less
        || cmp_limbs(&remote_limbs, &prime_minus_one()) != std::cmp::Ordering::Less
    {
        return Err(MseError::InvalidPublicKey);
    }
    Ok(limbs_to_be(&pow_mod(&remote_limbs, secret)))
}

// ---------------------------------------------------------------------------
// 密钥派生与同步哈希
// ---------------------------------------------------------------------------

/// 拼接多段数据做 SHA-1。
fn sha1_parts(parts: &[&[u8]]) -> [u8; 20] {
    let mut hasher = Sha1::new();
    for part in parts {
        hasher.update(part);
    }
    hasher.finalize().into()
}

/// `HASH('req2', info_hash)`：`info_hash` 在 MSE 中的混淆前哈希。
pub fn req2_hash(info_hash: &[u8; 20]) -> [u8; 20] {
    sha1_parts(&[b"req2", info_hash.as_slice()])
}

/// 由共享密钥与 `info_hash` 派生双向 RC4（各自丢弃前 1024 字节）。
///
/// `outgoing == true` 表示本端是发起方：发方向 `keyA`、收方向 `keyB`；响应方相反。
fn derive_rc4(shared: &[u8; DH_KEY_LEN], info_hash: &[u8; 20], outgoing: bool) -> (Rc4, Rc4) {
    let out_label: &[u8] = if outgoing { b"keyA" } else { b"keyB" };
    let in_label: &[u8] = if outgoing { b"keyB" } else { b"keyA" };
    let out_key = sha1_parts(&[out_label, shared.as_slice(), info_hash.as_slice()]);
    let in_key = sha1_parts(&[in_label, shared.as_slice(), info_hash.as_slice()]);
    let mut out = Rc4::new(&out_key);
    let mut input = Rc4::new(&in_key);
    out.discard(1024);
    input.discard(1024);
    (out, input)
}

/// 同步哈希 `HASH('req1', S)`。
fn sync_hash(shared: &[u8; DH_KEY_LEN]) -> [u8; 20] {
    sha1_parts(&[b"req1", shared.as_slice()])
}

/// 混淆哈希 `HASH('req2', SKEY) XOR HASH('req3', S)`。
fn obfuscated_hash(shared: &[u8; DH_KEY_LEN], info_hash: &[u8; 20]) -> [u8; 20] {
    let req2 = req2_hash(info_hash);
    let mask = sha1_parts(&[b"req3", shared.as_slice()]);
    let mut out = [0u8; 20];
    for index in 0..20 {
        out[index] = req2[index] ^ mask[index];
    }
    out
}

/// 由混淆哈希与共享密钥恢复 `HASH('req2', SKEY)`。
fn unmask_req2(shared: &[u8; DH_KEY_LEN], obfuscated: &[u8; 20]) -> [u8; 20] {
    let mask = sha1_parts(&[b"req3", shared.as_slice()]);
    let mut out = [0u8; 20];
    for index in 0..20 {
        out[index] = obfuscated[index] ^ mask[index];
    }
    out
}

/// 判断 20 字节前缀是否为标准明文 BitTorrent 握手头（`\x13BitTorrent protocol`）。
pub fn is_plaintext_handshake_prefix(first20: &[u8]) -> bool {
    first20.len() >= 20 && first20[0] == 19 && &first20[1..20] == PROTOCOL.as_slice()
}

fn random_pad_size() -> usize {
    rand::thread_rng().gen_range(0..MAX_PAD_LEN)
}

fn random_bytes(len: usize) -> Vec<u8> {
    let mut out = vec![0u8; len];
    if len > 0 {
        rand::thread_rng().fill_bytes(&mut out);
    }
    out
}

// ---------------------------------------------------------------------------
// 带预读缓冲的手握读取器
// ---------------------------------------------------------------------------

/// 带预读缓冲的读取辅助：按需填充、支持模式搜索，未消费字节可留给后续消息流。
#[derive(Debug)]
struct PeekBuf {
    buf: Vec<u8>,
    pos: usize,
}

impl PeekBuf {
    fn new() -> Self {
        Self {
            buf: Vec::new(),
            pos: 0,
        }
    }

    fn with_prefix(prefix: &[u8]) -> Self {
        Self {
            buf: prefix.to_vec(),
            pos: 0,
        }
    }

    fn available(&self) -> &[u8] {
        &self.buf[self.pos..]
    }

    fn consume(&mut self, count: usize) {
        self.pos += count;
        if self.pos > 4096 {
            self.buf.drain(..self.pos);
            self.pos = 0;
        }
    }

    /// 保证 `available().len() >= need`；从 `stream` 读取（每次最多预读 1024 字节）。
    async fn fill_to<S: AsyncRead + Unpin>(
        &mut self,
        stream: &mut S,
        need: usize,
    ) -> io::Result<()> {
        while self.available().len() < need {
            let mut tmp = [0u8; 1024];
            let read = stream.read(&mut tmp).await?;
            if read == 0 {
                return Err(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "MSE 握手期间对端关闭连接",
                ));
            }
            self.buf.extend_from_slice(&tmp[..read]);
        }
        Ok(())
    }

    /// 读取恰好 `len` 字节并消费。
    async fn read_exact_vec<S: AsyncRead + Unpin>(
        &mut self,
        stream: &mut S,
        len: usize,
    ) -> io::Result<Vec<u8>> {
        self.fill_to(stream, len).await?;
        let out = self.buf[self.pos..self.pos + len].to_vec();
        self.consume(len);
        Ok(out)
    }

    /// 在随后最多 `max_before` 字节内搜索 `pattern`，找到后消费它之前的字节与 `pattern`。
    ///
    /// 用于响应方搜索 `HASH('req1', S)`（跳过随机 `PadA`）与发起方搜索加密后的 VC
    /// （跳过随机 `PadB`）；`max_before` 为 512（padding 最大 511 字节）。
    async fn scan_for<S: AsyncRead + Unpin>(
        &mut self,
        stream: &mut S,
        pattern: &[u8],
        max_before: usize,
    ) -> Result<(), MseError> {
        if pattern.is_empty() {
            return Err(MseError::Protocol("同步模式长度为 0"));
        }
        let mut skipped = 0usize;
        loop {
            let available = self.available();
            if available.len() >= pattern.len() {
                if let Some(offset) = available
                    .windows(pattern.len())
                    .position(|window| window == pattern)
                {
                    if skipped + offset > max_before {
                        return Err(MseError::Protocol("同步模式出现位置超出 padding 上限"));
                    }
                    self.consume(offset + pattern.len());
                    return Ok(());
                }
                // 没有匹配：丢弃安全部分，保留 pattern.len()-1 字节以处理跨读取边界。
                let keep = pattern.len() - 1;
                let advance = available.len() - keep;
                if skipped + advance > max_before {
                    return Err(MseError::Protocol("未在 padding 窗口内找到同步模式"));
                }
                skipped += advance;
                self.consume(advance);
            }
            let need = self.available().len() + 1;
            self.fill_to(stream, need).await?;
        }
    }

    /// 取出尚未消费的原始字节（供后续流读取）。
    fn into_leftover(self) -> Vec<u8> {
        self.buf[self.pos..].to_vec()
    }
}

// ---------------------------------------------------------------------------
// 发起方（出站）
// ---------------------------------------------------------------------------

/// 出站 MSE/PE 发起握手（含交换 BitTorrent 握手）。
///
/// `local_handshake` 为本端（明文形态的）68 字节标准握手：发起方的握手以 RC4 加密发送
/// （`len(IA) = 68`）；响应方的握手按最终 `crypto_select` 解密/明文读取。
/// `policy` 必须为 [`EncryptionPolicy::Enabled`]（提供明文+RC4）或 [`EncryptionPolicy::Forced`]
/// （只提供 RC4）；`Disabled` 返回协议错误（调用方应直接走明文握手）。
///
/// 返回的 [`Negotiated::leftover`] 是握手期间预读的原始字节（RC4 模式下为密文）。
pub async fn initiate<S: AsyncRead + AsyncWrite + Unpin>(
    stream: &mut S,
    info_hash: &[u8; 20],
    local_handshake: &[u8; HANDSHAKE_LEN],
    own_peer_id: &[u8; 20],
    policy: EncryptionPolicy,
) -> Result<Negotiated, MseError> {
    let (crypto_provide, require_rc4) = match policy {
        EncryptionPolicy::Disabled => {
            return Err(MseError::Protocol("加密策略为 disabled，不应调用 MSE"));
        }
        EncryptionPolicy::Enabled => (0x01 | 0x02, false),
        EncryptionPolicy::Forced => (0x02, true),
    };
    initiate_with_provide(
        stream,
        info_hash,
        local_handshake,
        own_peer_id,
        crypto_provide,
        require_rc4,
    )
    .await
}

/// [`initiate`] 的内部实现：显式给出 `crypto_provide` 位图与是否要求 RC4（测试明文协商用）。
async fn initiate_with_provide<S: AsyncRead + AsyncWrite + Unpin>(
    stream: &mut S,
    info_hash: &[u8; 20],
    local_handshake: &[u8; HANDSHAKE_LEN],
    own_peer_id: &[u8; 20],
    crypto_provide: u32,
    require_rc4: bool,
) -> Result<Negotiated, MseError> {
    // 1. 发送 Ya || PadA。
    let secret = random_secret();
    let local_public = public_key(&secret);
    let pad_a_len = random_pad_size();
    let mut first = Vec::with_capacity(DH_KEY_LEN + pad_a_len);
    first.extend_from_slice(&local_public);
    first.extend_from_slice(&random_bytes(pad_a_len));
    stream.write_all(&first).await?;
    stream.flush().await?;

    // 2. 读取对端 Yb（96 字节）；先看 20 字节以尽早识别明文对端（利于 enabled 快速回退）。
    let mut buf = PeekBuf::new();
    buf.fill_to(stream, 20).await?;
    if is_plaintext_handshake_prefix(buf.available()) {
        return Err(MseError::PeerPlaintext);
    }
    let remote_public_vec = buf.read_exact_vec(stream, DH_KEY_LEN).await?;
    let mut remote_public = [0u8; DH_KEY_LEN];
    remote_public.copy_from_slice(&remote_public_vec);
    let shared = shared_secret(&secret, &remote_public)?;
    let (mut send_cipher, mut recv_cipher) = derive_rc4(&shared, info_hash, true);

    // 3. 发送 sync_hash || 混淆的 info_hash || E(VC || crypto_provide || len(PadC) || PadC ||
    //    len(IA)) || E(IA)。
    let sync = sync_hash(&shared);
    let obfuscated = obfuscated_hash(&shared, info_hash);
    let pad_c_len = random_pad_size();
    let pad_c = random_bytes(pad_c_len);
    let mut field = Vec::with_capacity(8 + 4 + 2 + pad_c_len + 2);
    field.extend_from_slice(&[0u8; 8]);
    field.extend_from_slice(&crypto_provide.to_be_bytes());
    field.extend_from_slice(&(pad_c_len as u16).to_be_bytes());
    field.extend_from_slice(&pad_c);
    field.extend_from_slice(&(HANDSHAKE_LEN as u16).to_be_bytes());
    send_cipher.apply(&mut field);
    let mut encrypted_handshake = local_handshake.to_vec();
    send_cipher.apply(&mut encrypted_handshake);
    stream.write_all(&sync).await?;
    stream.write_all(&obfuscated).await?;
    stream.write_all(&field).await?;
    stream.write_all(&encrypted_handshake).await?;
    stream.flush().await?;

    // 4. 读取响应方 PE4：跳过 PadB，搜索 E(VC)（先用 recv RC4 对 8 个零加密得到密文模式，
    //    同时把密钥流推进 8 字节）。
    let mut vc_pattern = [0u8; 8];
    recv_cipher.apply(&mut vc_pattern);
    buf.scan_for(stream, &vc_pattern, MAX_PAD_LEN).await?;
    let mut select_fields = buf.read_exact_vec(stream, 6).await?;
    recv_cipher.apply(&mut select_fields);
    let crypto_select = u32::from_be_bytes([
        select_fields[0],
        select_fields[1],
        select_fields[2],
        select_fields[3],
    ]);
    let pad_d_len = u16::from_be_bytes([select_fields[4], select_fields[5]]) as usize;
    if pad_d_len > MAX_PAD_LEN {
        return Err(MseError::Protocol("PE4 padding 长度超过 512"));
    }
    if crypto_select != 0x01 && crypto_select != 0x02 {
        return Err(MseError::Protocol("PE4 crypto_select 非法"));
    }
    if crypto_provide & crypto_select == 0 {
        return Err(MseError::Protocol("PE4 选择了未提供的加密模式"));
    }
    if require_rc4 && crypto_select != 0x02 {
        return Err(MseError::Protocol("强制加密策略不接受明文选择"));
    }
    if pad_d_len > 0 {
        let mut pad_d = buf.read_exact_vec(stream, pad_d_len).await?;
        recv_cipher.apply(&mut pad_d);
    }

    // 5. 读取对端 BitTorrent 握手（RC4 模式下用 recv RC4 解密）。
    let mut remote_bytes = buf.read_exact_vec(stream, HANDSHAKE_LEN).await?;
    let mode = if crypto_select == 0x02 {
        recv_cipher.apply(&mut remote_bytes);
        CryptoMode::Rc4
    } else {
        CryptoMode::Plaintext
    };
    let remote_handshake = handshake::parse(&remote_bytes, info_hash, own_peer_id)?;
    let leftover = buf.into_leftover();
    Ok(Negotiated {
        remote_handshake,
        mode,
        send: (mode == CryptoMode::Rc4).then_some(send_cipher),
        recv: (mode == CryptoMode::Rc4).then_some(recv_cipher),
        leftover,
    })
}

// ---------------------------------------------------------------------------
// 响应方（入站）
// ---------------------------------------------------------------------------

/// 入站 MSE 响应方握手的路由阶段状态（M24）。
///
/// 用于共享监听（`btd serve`）：调度器先完成「读对端 DH 公钥 → 回本端 DH 公钥 →
/// 找 sync_hash → 解出 `HASH('req2', SKEY)`」以确定 info_hash 并路由到对应 torrent，
/// 之后由该 torrent 的入站任务调用 [`MseResponder::finish`] 完成剩余握手。
///
/// 单 torrent 场景可直接使用 [`accept`]。
pub struct MseResponder {
    shared: [u8; DH_KEY_LEN],
    buf: PeekBuf,
    req2: Option<[u8; 20]>,
}

impl MseResponder {
    /// 路由阶段：读取对端 96 字节公钥（`prefix` 为检测阶段已读的前缀字节）、
    /// 发送本端公钥与随机 PadB、跳过 PadA 并找到 `HASH('req1', S)`。
    pub async fn accept_public<S: AsyncRead + AsyncWrite + Unpin>(
        stream: &mut S,
        prefix: &[u8],
    ) -> Result<Self, MseError> {
        let mut buf = PeekBuf::with_prefix(prefix);
        let remote_public_vec = buf.read_exact_vec(stream, DH_KEY_LEN).await?;
        let mut remote_public = [0u8; DH_KEY_LEN];
        remote_public.copy_from_slice(&remote_public_vec);
        let secret = random_secret();
        let local_public = public_key(&secret);
        let shared = shared_secret(&secret, &remote_public)?;
        let pad_b_len = random_pad_size();
        let mut second = Vec::with_capacity(DH_KEY_LEN + pad_b_len);
        second.extend_from_slice(&local_public);
        second.extend_from_slice(&random_bytes(pad_b_len));
        stream.write_all(&second).await?;
        stream.flush().await?;
        let sync = sync_hash(&shared);
        buf.scan_for(stream, &sync, MAX_PAD_LEN).await?;
        Ok(Self {
            shared,
            buf,
            req2: None,
        })
    }

    /// 路由阶段：读取 20 字节混淆哈希并还原 `HASH('req2', SKEY)`。
    pub async fn read_obfuscated_req2<S: AsyncRead + Unpin>(
        &mut self,
        stream: &mut S,
    ) -> Result<[u8; 20], MseError> {
        if self.req2.is_some() {
            return Err(MseError::Protocol("重复读取 obfuscated hash"));
        }
        let obfuscated_vec = self.buf.read_exact_vec(stream, 20).await?;
        let mut obfuscated = [0u8; 20];
        obfuscated.copy_from_slice(&obfuscated_vec);
        let req2 = unmask_req2(&self.shared, &obfuscated);
        self.req2 = Some(req2);
        Ok(req2)
    }

    /// 完成响应方握手：校验 info_hash 匹配、读取 VC/crypto_provide/len(PadC)/PadC/len(IA)、
    /// 发送 PE4 与（按协商模式的）BitTorrent 握手，并解密/校验发起方握手。
    pub async fn finish<S: AsyncRead + AsyncWrite + Unpin>(
        self,
        stream: &mut S,
        info_hash: &[u8; 20],
        local_handshake: &[u8; HANDSHAKE_LEN],
        own_peer_id: &[u8; 20],
    ) -> Result<Negotiated, MseError> {
        let MseResponder {
            shared,
            mut buf,
            req2,
        } = self;
        let Some(req2) = req2 else {
            return Err(MseError::Protocol("尚未读取 obfuscated hash"));
        };
        if req2 != req2_hash(info_hash) {
            return Err(MseError::InfoHashMismatch);
        }
        let (mut send_cipher, mut recv_cipher) = derive_rc4(&shared, info_hash, false);

        // PE3：VC(8) || crypto_provide(4) || len(PadC)(2)。
        let mut vc = buf.read_exact_vec(stream, 8).await?;
        recv_cipher.apply(&mut vc);
        if vc.iter().any(|&byte| byte != 0) {
            return Err(MseError::Protocol("验证常量 VC 不匹配"));
        }
        let mut header = buf.read_exact_vec(stream, 6).await?;
        recv_cipher.apply(&mut header);
        let crypto_provide = u32::from_be_bytes([header[0], header[1], header[2], header[3]]);
        let pad_c_len = u16::from_be_bytes([header[4], header[5]]) as usize;
        if pad_c_len > MAX_PAD_LEN {
            return Err(MseError::Protocol("PE3 padding 长度超过 512"));
        }
        // 选择加密模式：优先 RC4（0x02），其次明文（0x01）。
        let crypto_select: u32 = if crypto_provide & 0x02 != 0 {
            0x02
        } else if crypto_provide & 0x01 != 0 {
            0x01
        } else {
            return Err(MseError::Protocol("对端未提供受支持的加密模式"));
        };

        // 发送 PE4：E(VC || crypto_select || len(PadD) || PadD)；随后在 PE3 剩余数据后再发握手。
        let pad_d_len = random_pad_size();
        let mut pe4 = Vec::with_capacity(8 + 4 + 2 + pad_d_len);
        pe4.extend_from_slice(&[0u8; 8]);
        pe4.extend_from_slice(&crypto_select.to_be_bytes());
        pe4.extend_from_slice(&(pad_d_len as u16).to_be_bytes());
        pe4.extend_from_slice(&random_bytes(pad_d_len));
        send_cipher.apply(&mut pe4);
        stream.write_all(&pe4).await?;
        stream.flush().await?;

        // 读取 PadC + len(IA)（均在 RC4 流中）以及 IA（前 len(IA) 字节的握手，始终 RC4 加密）。
        let mut pad_and_ia_len = buf.read_exact_vec(stream, pad_c_len + 2).await?;
        recv_cipher.apply(&mut pad_and_ia_len);
        let ia_len =
            u16::from_be_bytes([pad_and_ia_len[pad_c_len], pad_and_ia_len[pad_c_len + 1]]) as usize;
        if ia_len > HANDSHAKE_LEN {
            return Err(MseError::Protocol("len(IA) 超过握手长度"));
        }
        let mut handshake_bytes = Vec::with_capacity(HANDSHAKE_LEN);
        if ia_len > 0 {
            let mut ia = buf.read_exact_vec(stream, ia_len).await?;
            recv_cipher.apply(&mut ia);
            handshake_bytes.extend_from_slice(&ia);
        }
        // 若 len(IA) < 68，剩余握手字节按最终协商模式（RC4 或明文）传输。
        if handshake_bytes.len() < HANDSHAKE_LEN {
            let remaining = HANDSHAKE_LEN - handshake_bytes.len();
            let mut rest = buf.read_exact_vec(stream, remaining).await?;
            if crypto_select == 0x02 {
                recv_cipher.apply(&mut rest);
            }
            handshake_bytes.extend_from_slice(&rest);
        }
        let remote_handshake = handshake::parse(&handshake_bytes, info_hash, own_peer_id)?;

        // 发送本端握手：RC4 选择时继续使用 send RC4（接在 PE4 之后），明文选择时原样发送。
        let mode = if crypto_select == 0x02 {
            let mut encrypted_handshake = local_handshake.to_vec();
            send_cipher.apply(&mut encrypted_handshake);
            stream.write_all(&encrypted_handshake).await?;
            CryptoMode::Rc4
        } else {
            stream.write_all(local_handshake).await?;
            CryptoMode::Plaintext
        };
        stream.flush().await?;
        let leftover = buf.into_leftover();
        Ok(Negotiated {
            remote_handshake,
            mode,
            send: (mode == CryptoMode::Rc4).then_some(send_cipher),
            recv: (mode == CryptoMode::Rc4).then_some(recv_cipher),
            leftover,
        })
    }
}

/// 单 torrent 入站 MSE 握手（读公钥 → 回公钥 → 验证 info_hash → 完成 PE 握手）。
///
/// `prefix` 为调用方检测阶段已从流中读出的前几个字节（属于对端 DH 公钥；可为空）。
pub async fn accept<S: AsyncRead + AsyncWrite + Unpin>(
    stream: &mut S,
    info_hash: &[u8; 20],
    local_handshake: &[u8; HANDSHAKE_LEN],
    own_peer_id: &[u8; 20],
    prefix: &[u8],
) -> Result<Negotiated, MseError> {
    let mut responder = MseResponder::accept_public(stream, prefix).await?;
    responder.read_obfuscated_req2(stream).await?;
    responder
        .finish(stream, info_hash, local_handshake, own_peer_id)
        .await
}

// ---------------------------------------------------------------------------
// 握手后流读取器（RC4 + 预读字节）
// ---------------------------------------------------------------------------

/// 握手后的异步读取器：先吐出握手期间预读的字节（构造时已按 `cipher` 解密），
/// 之后对底层读取器读到的每个新块应用同一 RC4 状态。
pub struct Rc4Reader<R> {
    inner: R,
    prefix: Vec<u8>,
    prefix_pos: usize,
    cipher: Option<Rc4>,
}

impl<R> Rc4Reader<R> {
    /// 包装底层读取器；`leftover` 为原始字节（有 `cipher` 时为密文，构造时原地解密）。
    pub fn new(inner: R, mut cipher: Option<Rc4>, mut leftover: Vec<u8>) -> Self {
        if let Some(cipher) = &mut cipher {
            cipher.apply(&mut leftover);
        }
        Self {
            inner,
            prefix: leftover,
            prefix_pos: 0,
            cipher,
        }
    }
}

impl<R: AsyncRead + Unpin> AsyncRead for Rc4Reader<R> {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut tokio::io::ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        if this.prefix_pos < this.prefix.len() {
            let available = &this.prefix[this.prefix_pos..];
            let take = available.len().min(buf.remaining());
            if take == 0 {
                return Poll::Ready(Ok(()));
            }
            buf.put_slice(&available[..take]);
            this.prefix_pos += take;
            return Poll::Ready(Ok(()));
        }
        let before = buf.filled().len();
        match Pin::new(&mut this.inner).poll_read(cx, buf) {
            Poll::Ready(Ok(())) => {
                let filled = buf.filled().len();
                if filled > before {
                    if let Some(cipher) = &mut this.cipher {
                        cipher.apply(&mut buf.filled_mut()[before..filled]);
                    }
                }
                Poll::Ready(Ok(()))
            }
            other => other,
        }
    }
}

/// 握手后的异步写入器：写入的每个字节块经同一 RC4 状态加密后交给底层写入器。
///
/// 内部用 `pending` 缓冲保存尚未完全写出的密文，支持部分写与背压；
/// `poll_flush` 会先写空缓冲再刷新底层。
pub struct Rc4Writer<W> {
    inner: W,
    cipher: Option<Rc4>,
    pending: Vec<u8>,
    pending_pos: usize,
}

impl<W> Rc4Writer<W> {
    /// 包装底层写入器；`cipher` 为 `Some` 时所有写入经 RC4 加密。
    pub fn new(inner: W, cipher: Option<Rc4>) -> Self {
        Self {
            inner,
            cipher,
            pending: Vec::new(),
            pending_pos: 0,
        }
    }
}

impl<W: AsyncWrite + Unpin> Rc4Writer<W> {
    /// 尽量把 `pending` 中的密文写入底层；返回 `Pending` 时保留进度供下次继续。
    fn flush_pending(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        while self.pending_pos < self.pending.len() {
            match Pin::new(&mut self.inner).poll_write(cx, &self.pending[self.pending_pos..]) {
                Poll::Ready(Ok(0)) => {
                    return Poll::Ready(Err(io::Error::new(
                        io::ErrorKind::WriteZero,
                        "底层写入器返回 0 字节",
                    )));
                }
                Poll::Ready(Ok(written)) => self.pending_pos += written,
                Poll::Ready(Err(err)) => return Poll::Ready(Err(err)),
                Poll::Pending => return Poll::Pending,
            }
        }
        self.pending.clear();
        self.pending_pos = 0;
        Poll::Ready(Ok(()))
    }
}

impl<W: AsyncWrite + Unpin> AsyncWrite for Rc4Writer<W> {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        data: &[u8],
    ) -> Poll<io::Result<usize>> {
        let this = self.get_mut();
        if data.is_empty() {
            return Poll::Ready(Ok(0));
        }
        match this.flush_pending(cx) {
            Poll::Ready(Ok(())) => {}
            Poll::Ready(Err(err)) => return Poll::Ready(Err(err)),
            Poll::Pending => return Poll::Pending,
        }
        let mut encrypted = data.to_vec();
        if let Some(cipher) = &mut this.cipher {
            cipher.apply(&mut encrypted);
        }
        this.pending = encrypted;
        this.pending_pos = 0;
        match this.flush_pending(cx) {
            Poll::Ready(Ok(())) => Poll::Ready(Ok(data.len())),
            Poll::Ready(Err(err)) => Poll::Ready(Err(err)),
            // 已把密文收进缓冲区，视为本次写入已接受；剩余部分由 flush/下次写入继续。
            Poll::Pending => Poll::Ready(Ok(data.len())),
        }
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        match this.flush_pending(cx) {
            Poll::Ready(Ok(())) => Pin::new(&mut this.inner).poll_flush(cx),
            other => other,
        }
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        match this.flush_pending(cx) {
            Poll::Ready(Ok(())) => Pin::new(&mut this.inner).poll_shutdown(cx),
            other => other,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::duplex;

    fn hs(info_hash: [u8; 20], peer_id: [u8; 20]) -> [u8; HANDSHAKE_LEN] {
        Handshake::new(info_hash, peer_id).encode()
    }

    fn peer_handshake(info_hash: [u8; 20], peer_id: [u8; 20]) -> Handshake {
        Handshake::new(info_hash, peer_id)
    }

    #[test]
    fn rc4_matches_known_vector() {
        let mut cipher = Rc4::new(b"Key");
        let mut data = b"Plaintext".to_vec();
        cipher.apply(&mut data);
        assert_eq!(
            data,
            vec![0xBB, 0xF3, 0x16, 0xE8, 0xD9, 0x40, 0xAF, 0x0A, 0xD3]
        );
        // 再应用一次还原明文（流继续，因此重置状态验证解密）。
        let mut cipher = Rc4::new(b"Key");
        cipher.apply(&mut data);
        assert_eq!(data, b"Plaintext");
    }

    #[test]
    fn rc4_discard_matches_manual_keystream() {
        let mut fast = Rc4::new(b"secret-key");
        fast.discard(1024);
        let mut manual = Rc4::new(b"secret-key");
        let mut zeros = vec![0u8; 1024];
        manual.apply(&mut zeros);
        let mut a = b"hello".to_vec();
        let mut b = b"hello".to_vec();
        fast.apply(&mut a);
        manual.apply(&mut b);
        assert_eq!(a, b);
    }

    #[test]
    fn dh_public_keys_match_reference_vectors() {
        let sec1: [u8; 20] = [0x01; 20];
        let expected1 = hex::decode(
            "d0e3956c8bb7401546dd5f47415fec488545a032debe8a9705aff32021c9ace338096db3b46ab61bd5dced30a7f7963ab0757540bd866106adbd811151f6fdbf4209b3bde658e0079aac8cd96313a29c2d63ff789e0ac4e0d60f9d1b0b387720",
        )
        .unwrap();
        assert_eq!(public_key(&sec1).as_slice(), expected1.as_slice());

        let sec2: [u8; 20] = [
            0x00, 0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0x0a, 0x0b, 0x0c, 0x0d,
            0x0e, 0x0f, 0x10, 0x11, 0x12, 0x13,
        ];
        let expected2 = hex::decode(
            "7fba71c678158bd55ef1cc04a919d1b05f79f9da403c67e82bb1a99a7b4bc4ec221cca6c3a78171a40f2cc12e3d9d4454338f7e4b9b33de5e82ab04e86f5cd43aaf9dad923988501c371d3159935de5499e5d726e740b1eabbf4a3dd03c68071",
        )
        .unwrap();
        assert_eq!(public_key(&sec2).as_slice(), expected2.as_slice());

        let sec3: [u8; 20] = [0xFF; 20];
        let pub3 = public_key(&sec3);
        let shared = shared_secret(&sec2, &pub3).expect("共享密钥应成功");
        let expected_shared = hex::decode(
            "b5b08c856cb78f209dd39b6957795478e1ab0fb5e2f601ea5203acf34fee3a5886614fd366c1b0496bd2d347176afb57f266c79aaaa13e9d56379d56ba02c7deffcdb54c4ef75ff933022e31d922c835f92046b9bb305384cda6dc2d27a80e6a",
        )
        .unwrap();
        assert_eq!(shared.as_slice(), expected_shared.as_slice());
    }

    #[test]
    fn dh_rejects_invalid_public_keys() {
        let secret = [0x42; 20];
        assert!(matches!(
            shared_secret(&secret, &[0u8; 96]),
            Err(MseError::InvalidPublicKey)
        ));
        let mut one = [0u8; 96];
        one[95] = 1;
        assert!(matches!(
            shared_secret(&secret, &one),
            Err(MseError::InvalidPublicKey)
        ));
        // P - 1 被拒绝，P - 2 允许。
        let p_minus_one = limbs_to_be(&prime_minus_one());
        assert!(matches!(
            shared_secret(&secret, &p_minus_one),
            Err(MseError::InvalidPublicKey)
        ));
        let mut p_minus_two = prime_minus_one();
        sub_limbs(&mut p_minus_two, &[2, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0]);
        assert!(shared_secret(&secret, &limbs_to_be(&p_minus_two)).is_ok());
    }

    #[test]
    fn peek_buf_preserves_overread_bytes() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .build()
            .expect("runtime");
        runtime.block_on(async {
            let data: &[u8] = b"abcdefgh";
            let mut reader = data;
            let mut buf = PeekBuf::new();
            buf.fill_to(&mut reader, 2).await.expect("读取");
            assert_eq!(buf.read_exact_vec(&mut reader, 2).await.unwrap(), b"ab");
            assert_eq!(buf.into_leftover(), b"cdefgh");
        });
    }

    #[tokio::test]
    async fn initiate_and_responder_negotiate_rc4_and_stream_both_directions() {
        let info_hash = [0x11u8; 20];
        let init_id = [0x22u8; 20];
        let resp_id = [0x33u8; 20];
        let (mut client, mut server) = duplex(16 * 1024);
        let ih_for_server = info_hash;
        let server_task = tokio::spawn(async move {
            let local = hs(ih_for_server, resp_id);
            let negotiated = accept(&mut server, &ih_for_server, &local, &resp_id, &[]).await?;
            Ok::<_, MseError>(negotiated)
        });
        let init = initiate(
            &mut client,
            &info_hash,
            &hs(info_hash, init_id),
            &init_id,
            EncryptionPolicy::Enabled,
        )
        .await
        .expect("发起方握手应成功");
        let resp = server_task
            .await
            .expect("任务不应 panic")
            .expect("响应方握手应成功");
        assert_eq!(init.mode, CryptoMode::Rc4);
        assert_eq!(resp.mode, CryptoMode::Rc4);
        assert_eq!(init.remote_handshake, peer_handshake(info_hash, resp_id));
        assert_eq!(resp.remote_handshake, peer_handshake(info_hash, init_id));

        // 后续消息流：发起方发送方向 == 响应方接收方向；响应方发送 == 发起方接收。
        let mut init_send = init.send.expect("发送 RC4");
        let mut init_recv = init.recv.expect("接收 RC4");
        let mut resp_send = resp.send.expect("发送 RC4");
        let mut resp_recv = resp.recv.expect("接收 RC4");
        let mut from_init = b"hello from initiator".to_vec();
        init_send.apply(&mut from_init);
        let mut decrypted = from_init.clone();
        resp_recv.apply(&mut decrypted);
        assert_eq!(decrypted, b"hello from initiator");

        let mut from_resp = b"hello from responder".to_vec();
        resp_send.apply(&mut from_resp);
        let mut decrypted = from_resp.clone();
        init_recv.apply(&mut decrypted);
        assert_eq!(decrypted, b"hello from responder");
    }

    #[tokio::test]
    async fn responder_split_phase_exposes_req2_hash() {
        let info_hash = [0x44u8; 20];
        let init_id = [0x55u8; 20];
        let resp_id = [0x66u8; 20];
        let (mut client, mut server) = duplex(16 * 1024);
        let server_task = tokio::spawn(async move {
            let mut responder = MseResponder::accept_public(&mut server, &[]).await?;
            let req2 = responder.read_obfuscated_req2(&mut server).await?;
            let local = hs(info_hash, resp_id);
            let negotiated = responder
                .finish(&mut server, &info_hash, &local, &resp_id)
                .await?;
            Ok::<_, MseError>((req2, negotiated))
        });
        let init = initiate(
            &mut client,
            &info_hash,
            &hs(info_hash, init_id),
            &init_id,
            EncryptionPolicy::Enabled,
        )
        .await
        .expect("握手应成功");
        let (req2, resp) = server_task
            .await
            .expect("任务不应 panic")
            .expect("响应方应成功");
        assert_eq!(req2, req2_hash(&info_hash));
        assert_eq!(resp.remote_handshake, peer_handshake(info_hash, init_id));
        assert_eq!(init.remote_handshake, peer_handshake(info_hash, resp_id));
    }

    #[tokio::test]
    async fn forced_and_enabled_detect_plaintext_peer() {
        for policy in [EncryptionPolicy::Enabled, EncryptionPolicy::Forced] {
            let info_hash = [0x77u8; 20];
            let init_id = [0x88u8; 20];
            let peer_id = [0x99u8; 20];
            let (mut client, mut server) = duplex(4096);
            let server_task = tokio::spawn(async move {
                // 模拟明文对端：读走前 68 字节（把 MSE 的 DH 公钥当握手），回标准握手。
                let mut discard = [0u8; 68];
                let _ = server.read_exact(&mut discard).await;
                let own = hs(info_hash, peer_id);
                let _ = server.write_all(&own).await;
                let _ = server.flush().await;
                // 保持连接打开一小会。
                tokio::time::sleep(std::time::Duration::from_millis(200)).await;
            });
            let result = initiate(
                &mut client,
                &info_hash,
                &hs(info_hash, init_id),
                &init_id,
                policy,
            )
            .await;
            assert!(
                matches!(result, Err(MseError::PeerPlaintext)),
                "policy={policy:?} 应识别明文对端，实际：{:?}",
                result.err().map(|e| e.to_string())
            );
            let _ = tokio::time::timeout(std::time::Duration::from_secs(1), server_task).await;
        }
    }

    #[tokio::test]
    async fn responder_rejects_mismatched_info_hash() {
        let init_hash = [0xAAu8; 20];
        let resp_hash = [0xBBu8; 20];
        let (mut client, mut server) = duplex(16 * 1024);
        let server_task = tokio::spawn(async move {
            let local = hs(resp_hash, [0xCCu8; 20]);
            accept(&mut server, &resp_hash, &local, &[0xCCu8; 20], &[]).await
        });
        let init_task = tokio::spawn(async move {
            initiate(
                &mut client,
                &init_hash,
                &hs(init_hash, [0xDDu8; 20]),
                &[0xDDu8; 20],
                EncryptionPolicy::Enabled,
            )
            .await
        });
        let resp_result = tokio::time::timeout(std::time::Duration::from_secs(2), server_task)
            .await
            .expect("响应方超时")
            .expect("任务不应 panic");
        assert!(matches!(resp_result, Err(MseError::InfoHashMismatch)));
        // 响应方提前退出关闭 duplex，发起方应报 IO 错误而不是挂起。
        let _ = tokio::time::timeout(std::time::Duration::from_secs(2), init_task).await;
    }

    /// 每次只接受 1 字节的测试写入器，用来验证 Rc4Writer 对底层部分写的处理。
    struct TinyWriter {
        data: std::sync::Arc<std::sync::Mutex<Vec<u8>>>,
    }

    impl AsyncWrite for TinyWriter {
        fn poll_write(
            self: Pin<&mut Self>,
            _cx: &mut Context<'_>,
            buf: &[u8],
        ) -> Poll<io::Result<usize>> {
            let n = buf.len().min(1);
            self.data.lock().expect("锁").extend_from_slice(&buf[..n]);
            Poll::Ready(Ok(n))
        }

        fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
            Poll::Ready(Ok(()))
        }

        fn poll_shutdown(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
            Poll::Ready(Ok(()))
        }
    }

    #[tokio::test]
    async fn rc4_writer_handles_partial_underlying_writes() {
        let captured = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let mut send_cipher = Rc4::new(b"tiny-key");
        send_cipher.discard(1024);
        let mut writer = Rc4Writer::new(
            TinyWriter {
                data: std::sync::Arc::clone(&captured),
            },
            Some(send_cipher),
        );
        writer
            .write_all(b"partial write through rc4")
            .await
            .expect("写入应成功");
        writer.flush().await.expect("flush 应成功");
        let wire = captured.lock().expect("锁").clone();
        assert_eq!(wire.len(), b"partial write through rc4".len());
        let mut recv_cipher = Rc4::new(b"tiny-key");
        recv_cipher.discard(1024);
        let mut plain = wire;
        recv_cipher.apply(&mut plain);
        assert_eq!(&plain, b"partial write through rc4");
    }

    #[tokio::test]
    async fn handshake_can_negotiate_plaintext_stream_mode() {
        let info_hash = [0x21u8; 20];
        let init_id = [0x43u8; 20];
        let resp_id = [0x65u8; 20];
        let (mut client, mut server) = duplex(16 * 1024);
        let server_task = tokio::spawn(async move {
            let local = hs(info_hash, resp_id);
            let negotiated = accept(&mut server, &info_hash, &local, &resp_id, &[]).await?;
            let mut buf = [0u8; 15];
            server.read_exact(&mut buf).await?;
            Ok::<_, MseError>((negotiated, buf))
        });
        let init = initiate_with_provide(
            &mut client,
            &info_hash,
            &hs(info_hash, init_id),
            &init_id,
            0x01,
            false,
        )
        .await
        .expect("提供明文时应协商成功");
        // 后续流为明文（不加密），直接写入对端读取。
        client.write_all(b"plain-after-mse").await.expect("写明文");
        let (resp, buf) = server_task.await.unwrap().expect("响应方应成功");
        assert_eq!(init.mode, CryptoMode::Plaintext);
        assert_eq!(resp.mode, CryptoMode::Plaintext);
        assert!(init.send.is_none() && init.recv.is_none());
        assert!(resp.send.is_none() && resp.recv.is_none());
        assert_eq!(&buf, b"plain-after-mse");
    }

    #[tokio::test]
    async fn rc4_writer_encrypts_writes_that_reader_decrypts() {
        let (writer, reader) = duplex(1024);
        let mut send_cipher = Rc4::new(b"writer-key");
        send_cipher.discard(1024);
        let mut recv_cipher = Rc4::new(b"writer-key");
        recv_cipher.discard(1024);
        let mut writer = Rc4Writer::new(writer, Some(send_cipher));
        writer.write_all(b"hello ").await.expect("写第一段");
        writer
            .write_all(b"encrypted world")
            .await
            .expect("写第二段");
        writer.flush().await.expect("flush");
        let mut reader = Rc4Reader::new(reader, Some(recv_cipher), Vec::new());
        let mut out = vec![0u8; 21];
        reader.read_exact(&mut out).await.expect("读回明文");
        assert_eq!(&out, b"hello encrypted world");
    }

    #[tokio::test]
    async fn rc4_reader_decrypts_prefix_and_subsequent_reads() {
        let mut send_cipher = Rc4::new(b"key");
        send_cipher.discard(1024);
        let mut wire = b"prefix-stream".to_vec();
        send_cipher.apply(&mut wire);
        let (mut writer, reader) = duplex(1024);
        writer.write_all(&wire[6..]).await.expect("写入底层密文");
        // 前 6 字节作为握手预读 leftover（密文），其余由底层读取器提供。
        let mut recv_cipher = Rc4::new(b"key");
        recv_cipher.discard(1024);
        let mut wrapped = Rc4Reader::new(reader, Some(recv_cipher), wire[..6].to_vec());
        let mut out = vec![0u8; 13];
        wrapped.read_exact(&mut out).await.expect("读取完整明文");
        assert_eq!(out, b"prefix-stream");
    }
}
