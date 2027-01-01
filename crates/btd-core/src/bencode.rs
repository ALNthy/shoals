//! bencode 编解码（M1，见 `docs/plan.md` §6 M1）。
//!
//! - 自写解析器，不使用 bencode 库；
//! - 每个 [`Node`] 携带它在原始输入中的字节区间 [`Span`]，用于对 `info` 原始字节做 SHA-1；
//! - 解析器接受顶层任意合法值，拒绝尾随字节、截断与超过 [`MAX_BENCODE_DEPTH`] 的嵌套；
//! - 编码器输出规范形式（字典按 key 字节序排序、整数最短编码），只保证规范输入往返一致。

use crate::MAX_BENCODE_DEPTH;

/// 原始输入中的半开字节区间 `[start, end)`。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct Span {
    /// 起始字节下标（含）。
    pub start: usize,
    /// 结束字节下标（不含）。
    pub end: usize,
}

impl Span {
    /// 区间长度（字节）。对无效区间（`end < start`）返回 0，不 panic。
    pub fn len(&self) -> usize {
        self.end.saturating_sub(self.start)
    }

    /// 区间是否为空。
    pub fn is_empty(&self) -> bool {
        self.end <= self.start
    }
}

/// bencode 值的种类。
///
/// 字典保持输入顺序；重复 key 在解析与构造阶段由后者覆盖前者，因此字典内不存在重复 key。
/// 编码时字典按键的字节序排序输出。
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Value {
    /// 整数（`i<n>e`），取值范围为 `i64`。
    Integer(i64),
    /// 字节串（`<len>:<bytes>`）。
    Bytes(Vec<u8>),
    /// 列表（`l...e`）。
    List(Vec<Node>),
    /// 字典（`d...e`），key 为字节串，保持输入顺序。
    Dict(Vec<(Vec<u8>, Node)>),
}

/// bencode 节点：值 + 它在原始输入中的字节区间。
///
/// 经 [`parse`] 得到的节点 `span` 精确指向原始输入（`input[span.start..span.end]`）；
/// 经 [`Node::integer`] 等构造器创建的节点 `span` 为默认值 `0..0`，仅用于编码与测试。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Node {
    /// 节点值。
    pub value: Value,
    /// 节点在原始输入中的字节区间；构造器创建的节点为 `0..0`。
    pub span: Span,
}

impl Node {
    /// 构造整数节点（`span` 为 `0..0`）。
    pub fn integer(value: i64) -> Self {
        Self {
            value: Value::Integer(value),
            span: Span::default(),
        }
    }

    /// 构造字节串节点（`span` 为 `0..0`）。
    pub fn bytes(value: impl Into<Vec<u8>>) -> Self {
        Self {
            value: Value::Bytes(value.into()),
            span: Span::default(),
        }
    }

    /// 构造列表节点（`span` 为 `0..0`）。
    pub fn list(items: Vec<Node>) -> Self {
        Self {
            value: Value::List(items),
            span: Span::default(),
        }
    }

    /// 构造字典节点（`span` 为 `0..0`）。
    ///
    /// 保持 `entries` 的输入顺序；重复 key 后者覆盖前者，并保留首次出现的位置。
    pub fn dict<K: AsRef<[u8]>>(entries: Vec<(K, Node)>) -> Self {
        let mut dict = Vec::with_capacity(entries.len());
        for (key, node) in entries {
            insert_dict_entry(&mut dict, key.as_ref().to_vec(), node);
        }
        Self {
            value: Value::Dict(dict),
            span: Span::default(),
        }
    }

    /// 若为整数节点，返回整数值。
    pub fn as_integer(&self) -> Option<i64> {
        match &self.value {
            Value::Integer(value) => Some(*value),
            _ => None,
        }
    }

    /// 若为字节串节点，返回字节内容。
    pub fn as_bytes(&self) -> Option<&[u8]> {
        match &self.value {
            Value::Bytes(bytes) => Some(bytes),
            _ => None,
        }
    }

    /// 若为列表节点，返回元素列表。
    pub fn as_list(&self) -> Option<&[Node]> {
        match &self.value {
            Value::List(items) => Some(items),
            _ => None,
        }
    }

    /// 若为字典节点，返回 `(key, value)` 条目列表。
    pub fn as_dict(&self) -> Option<&[(Vec<u8>, Node)]> {
        match &self.value {
            Value::Dict(entries) => Some(entries),
            _ => None,
        }
    }

    /// 若本节点是字典，按 key 查找子节点；非字典或不存在时返回 `None`。
    pub fn get(&self, key: &[u8]) -> Option<&Node> {
        self.as_dict()?
            .iter()
            .find(|(k, _)| k.as_slice() == key)
            .map(|(_, node)| node)
    }

    /// 按 `span` 从原始输入取出该节点的原始字节。
    ///
    /// 构造器创建的节点（`span` 为 `0..0`）或越界区间返回 `None`。
    pub fn raw<'a>(&self, input: &'a [u8]) -> Option<&'a [u8]> {
        input.get(self.span.start..self.span.end)
    }

    /// 把本节点编码为规范 bencode 字节。
    ///
    /// 字典按 key 的字节序排序；整数最短编码。只保证规范输入往返一致。
    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::new();
        self.encode_to(&mut out);
        out
    }

    /// 把本节点的规范 bencode 字节追加写入 `out`。
    pub fn encode_to(&self, out: &mut Vec<u8>) {
        match &self.value {
            Value::Integer(value) => {
                out.push(b'i');
                out.extend_from_slice(value.to_string().as_bytes());
                out.push(b'e');
            }
            Value::Bytes(bytes) => {
                write_length_prefix(out, bytes.len());
                out.push(b':');
                out.extend_from_slice(bytes);
            }
            Value::List(items) => {
                out.push(b'l');
                for item in items {
                    item.encode_to(out);
                }
                out.push(b'e');
            }
            Value::Dict(entries) => {
                out.push(b'd');
                let mut sorted: Vec<&(Vec<u8>, Node)> = entries.iter().collect();
                sorted.sort_by(|a, b| a.0.cmp(&b.0));
                for (key, node) in sorted {
                    write_length_prefix(out, key.len());
                    out.push(b':');
                    out.extend_from_slice(key);
                    node.encode_to(out);
                }
                out.push(b'e');
            }
        }
    }
}

/// 写入字节串长度前缀（十进制 ASCII，无前导零）。
fn write_length_prefix(out: &mut Vec<u8>, len: usize) {
    out.extend_from_slice(len.to_string().as_bytes());
}

/// 向字典条目插入键值：key 已存在时用新节点覆盖其值（保持首次出现的位置）。
fn insert_dict_entry(entries: &mut Vec<(Vec<u8>, Node)>, key: Vec<u8>, node: Node) {
    if let Some(existing) = entries.iter_mut().find(|(k, _)| *k == key) {
        existing.1 = node;
    } else {
        entries.push((key, node));
    }
}

/// bencode 解析错误，全部携带字节偏移。
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum Error {
    /// 输入提前结束（截断）。
    #[error("偏移 {offset}：意外的输入结束")]
    UnexpectedEof {
        /// 出错位置的字节偏移。
        offset: usize,
    },
    /// 顶层值之后还有多余字节。
    #[error("偏移 {offset}：顶层值之后存在尾随字节")]
    TrailingBytes {
        /// 第一个多余字节的偏移。
        offset: usize,
    },
    /// 遇到不属于任何 bencode 值起始的字节。
    #[error("偏移 {offset}：非法字节 {byte:#04x}，期望 i、l、d 或数字")]
    UnexpectedByte {
        /// 出错字节的偏移。
        offset: usize,
        /// 实际的字节值。
        byte: u8,
    },
    /// 整数语法错误（空整数、前导零、`-0`、非法字符、溢出 `i64`）。
    #[error("偏移 {offset}：非法整数（{reason}）")]
    InvalidInteger {
        /// `i` 的偏移。
        offset: usize,
        /// 具体原因。
        reason: &'static str,
    },
    /// 字节串长度部分非法（非数字、缺冒号、数值溢出 `usize`）。
    #[error("偏移 {offset}：非法字节串长度")]
    InvalidStringLength {
        /// 长度起始位置的偏移。
        offset: usize,
    },
    /// 容器嵌套深度超过 [`MAX_BENCODE_DEPTH`]。
    #[error("偏移 {offset}：嵌套深度超过上限")]
    DepthExceeded {
        /// 超限容器的起始偏移。
        offset: usize,
    },
    /// 字典的 key 不是字节串。
    #[error("偏移 {offset}：字典 key 必须是字节串")]
    NonStringKey {
        /// key 起始位置的偏移。
        offset: usize,
    },
}

/// 解析一段 bencode 输入，返回顶层 [`Node`]。
///
/// 规则（`docs/plan.md` §6 M1）：
/// - 顶层接受任意合法值（整数、字节串、列表、字典）；
/// - 整数拒绝前导零、`-0`、空、溢出 `i64`；
/// - 字节串长度允许前导零（宽容），但必须落在输入范围内；
/// - 字典 key 必须是字节串，不要求 key 有序；重复 key 后者覆盖（保留首次出现的位置）；
/// - 拒绝尾随字节与截断；
/// - 容器嵌套最多 [`MAX_BENCODE_DEPTH`] 层（顶层容器算第 1 层）。
///
/// 错误全部携带字节偏移；对任意输入不 panic。
pub fn parse(input: &[u8]) -> Result<Node, Error> {
    let mut parser = Parser { input, pos: 0 };
    let node = parser.value(0)?;
    if parser.pos != input.len() {
        return Err(Error::TrailingBytes { offset: parser.pos });
    }
    Ok(node)
}

/// 解析输入开头的第一个 bencode 值，返回节点与消耗的字节数（不要求消耗全部输入）。
///
/// 用于 BEP 9 `ut_metadata` 的 data 消息：bencoded 字典之后紧跟着原始 metadata 字节。
/// 解析规则与 [`parse`] 相同（深度、宽度等校验一致）；尾随字节由调用方处理。
pub fn parse_prefix(input: &[u8]) -> Result<(Node, usize), Error> {
    let mut parser = Parser { input, pos: 0 };
    let node = parser.value(0)?;
    let consumed = parser.pos;
    Ok((node, consumed))
}

/// 递归下降解析器：`pos` 始终不大于 `input.len()`。
struct Parser<'a> {
    input: &'a [u8],
    pos: usize,
}

impl<'a> Parser<'a> {
    /// 查看当前字节，不前进。
    fn peek(&self) -> Option<u8> {
        self.input.get(self.pos).copied()
    }

    /// 解析一个任意类型的值；`depth` 为当前已进入的容器层数（外层为 0）。
    fn value(&mut self, depth: usize) -> Result<Node, Error> {
        let start = self.pos;
        match self.peek() {
            None => Err(Error::UnexpectedEof { offset: self.pos }),
            Some(b'i') => self.integer(),
            Some(b'l') => self.list(depth),
            Some(b'd') => self.dict(depth),
            Some(b'0'..=b'9') => self.bytes(),
            Some(byte) => Err(Error::UnexpectedByte {
                offset: start,
                byte,
            }),
        }
    }

    /// 解析整数：`i<content>e`。`content` 交给 [`parse_integer_content`] 校验。
    fn integer(&mut self) -> Result<Node, Error> {
        let start = self.pos;
        self.pos += 1; // 跳过 'i'
        let content_start = self.pos;
        // 定位结束符 'e'；找不到说明输入被截断。
        let Some(relative_end) = self.input[self.pos..].iter().position(|&byte| byte == b'e')
        else {
            return Err(Error::UnexpectedEof {
                offset: self.input.len(),
            });
        };
        let content_end = self.pos + relative_end;
        let value = parse_integer_content(&self.input[content_start..content_end], start)?;
        self.pos = content_end + 1; // 跳过 'e'
        Ok(Node {
            value: Value::Integer(value),
            span: Span {
                start,
                end: self.pos,
            },
        })
    }

    /// 解析字节串：`<len>:<bytes>`。长度允许前导零，但不得超出剩余输入。
    fn bytes(&mut self) -> Result<Node, Error> {
        let start = self.pos;
        while matches!(self.peek(), Some(b'0'..=b'9')) {
            self.pos += 1;
        }
        let digits = &self.input[start..self.pos];
        if digits.is_empty() {
            return Err(Error::InvalidStringLength { offset: start });
        }
        match self.peek() {
            None => return Err(Error::UnexpectedEof { offset: self.pos }),
            Some(b':') => self.pos += 1,
            Some(_) => return Err(Error::InvalidStringLength { offset: start }),
        }
        let mut len: usize = 0;
        for &digit in digits {
            len = len
                .checked_mul(10)
                .and_then(|value| value.checked_add(usize::from(digit - b'0')))
                .ok_or(Error::InvalidStringLength { offset: start })?;
        }
        // 用减法判断剩余长度，避免 pos + len 溢出。
        if len > self.input.len() - self.pos {
            return Err(Error::UnexpectedEof { offset: self.pos });
        }
        let data = self.input[self.pos..self.pos + len].to_vec();
        self.pos += len;
        Ok(Node {
            value: Value::Bytes(data),
            span: Span {
                start,
                end: self.pos,
            },
        })
    }

    /// 解析列表：`l<value>*e`。进入容器时层数 +1，超过上限即报错。
    fn list(&mut self, depth: usize) -> Result<Node, Error> {
        let start = self.pos;
        let depth = depth + 1;
        if depth > MAX_BENCODE_DEPTH {
            return Err(Error::DepthExceeded { offset: start });
        }
        self.pos += 1; // 跳过 'l'
        let mut items = Vec::new();
        loop {
            match self.peek() {
                None => return Err(Error::UnexpectedEof { offset: self.pos }),
                Some(b'e') => {
                    self.pos += 1;
                    break;
                }
                Some(_) => items.push(self.value(depth)?),
            }
        }
        Ok(Node {
            value: Value::List(items),
            span: Span {
                start,
                end: self.pos,
            },
        })
    }

    /// 解析字典：`d(<bytes><value>)*e`。key 必须是字节串；重复 key 后者覆盖。
    fn dict(&mut self, depth: usize) -> Result<Node, Error> {
        let start = self.pos;
        let depth = depth + 1;
        if depth > MAX_BENCODE_DEPTH {
            return Err(Error::DepthExceeded { offset: start });
        }
        self.pos += 1; // 跳过 'd'
        let mut entries: Vec<(Vec<u8>, Node)> = Vec::new();
        loop {
            match self.peek() {
                None => return Err(Error::UnexpectedEof { offset: self.pos }),
                Some(b'e') => {
                    self.pos += 1;
                    break;
                }
                Some(b'0'..=b'9') => {
                    let key_node = self.bytes()?;
                    let Value::Bytes(key) = key_node.value else {
                        return Err(Error::NonStringKey {
                            offset: key_node.span.start,
                        });
                    };
                    let value = self.value(depth)?;
                    insert_dict_entry(&mut entries, key, value);
                }
                Some(_) => return Err(Error::NonStringKey { offset: self.pos }),
            }
        }
        Ok(Node {
            value: Value::Dict(entries),
            span: Span {
                start,
                end: self.pos,
            },
        })
    }
}

/// 校验并转换整数内容（不含首尾的 `i`/`e`）。
///
/// 拒绝：空、只有负号、`-0`、前导零、非数字字符、超出 `i64` 范围。
/// `offset` 为 `i` 的偏移，用于错误定位。
fn parse_integer_content(content: &[u8], offset: usize) -> Result<i64, Error> {
    let invalid = |reason| Error::InvalidInteger { offset, reason };
    if content.is_empty() {
        return Err(invalid("空整数"));
    }
    let (negative, digits) = match content[0] {
        b'-' => (true, &content[1..]),
        _ => (false, content),
    };
    if digits.is_empty() {
        return Err(invalid("缺少数字"));
    }
    if negative && digits == b"0" {
        return Err(invalid("不允许 -0"));
    }
    if digits.len() > 1 && digits[0] == b'0' {
        return Err(invalid("不允许前导零"));
    }
    if !digits.iter().all(u8::is_ascii_digit) {
        return Err(invalid("含非数字字符"));
    }
    // content 仅由可选 '-' 与 ASCII 数字组成，转 UTF-8 必然成功。
    let text = std::str::from_utf8(content).map_err(|_| invalid("含非数字字符"))?;
    text.parse::<i64>().map_err(|_| invalid("超出 i64 范围"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    /// 解析成功并返回节点。
    fn parse_ok(input: &[u8]) -> Node {
        parse(input).expect("应解析成功")
    }

    /// 解析失败并返回错误。
    fn parse_err(input: &[u8]) -> Error {
        parse(input).expect_err("应解析失败")
    }

    // ---------- 合法输入 ----------

    #[test]
    fn integer_boundaries() {
        let cases: &[(&[u8], i64)] = &[
            (b"i0e", 0),
            (b"i1e", 1),
            (b"i-1e", -1),
            (b"i42e", 42),
            (b"i9223372036854775807e", i64::MAX),
            (b"i-9223372036854775808e", i64::MIN),
        ];
        for (input, expected) in cases {
            let node = parse_ok(input);
            assert_eq!(node.as_integer(), Some(*expected), "输入：{input:?}");
            assert_eq!(
                node.span,
                Span {
                    start: 0,
                    end: input.len()
                }
            );
        }
    }

    #[test]
    fn bytes_valid() {
        let empty = parse_ok(b"0:");
        assert_eq!(empty.as_bytes(), Some(&[][..]));
        assert_eq!(empty.span, Span { start: 0, end: 2 });

        let node = parse_ok(b"3:abc");
        assert_eq!(node.as_bytes(), Some(&b"abc"[..]));
        assert_eq!(node.span, Span { start: 0, end: 5 });

        let node = parse_ok(b"12:hello world!");
        assert_eq!(node.as_bytes(), Some(&b"hello world!"[..]));
        assert_eq!(node.span, Span { start: 0, end: 15 });
    }

    #[test]
    fn bytes_length_leading_zero_allowed() {
        let node = parse_ok(b"0003:abc");
        assert_eq!(node.as_bytes(), Some(&b"abc"[..]));
        assert_eq!(node.span, Span { start: 0, end: 8 });
    }

    #[test]
    fn list_valid() {
        assert_eq!(parse_ok(b"le").as_list(), Some(&[][..]));

        let node = parse_ok(b"li1ei2ee");
        let items = node.as_list().expect("应为列表");
        assert_eq!(items.len(), 2);
        assert_eq!(items[0].as_integer(), Some(1));
        assert_eq!(items[1].as_integer(), Some(2));
        assert_eq!(node.span, Span { start: 0, end: 8 });

        let node = parse_ok(b"l3:abc0:e");
        let items = node.as_list().expect("应为列表");
        assert_eq!(items[0].as_bytes(), Some(&b"abc"[..]));
        assert_eq!(items[1].as_bytes(), Some(&[][..]));
    }

    #[test]
    fn dict_valid_unordered_keys_keep_input_order() {
        // key 不要求有序；字典条目保持输入顺序。
        let node = parse_ok(b"d1:bi2e1:ai1ee");
        assert_eq!(node.get(b"a").and_then(Node::as_integer), Some(1));
        assert_eq!(node.get(b"b").and_then(Node::as_integer), Some(2));
        let keys: Vec<&[u8]> = node
            .as_dict()
            .expect("应为字典")
            .iter()
            .map(|(k, _)| k.as_slice())
            .collect();
        assert_eq!(keys, vec![&b"b"[..], &b"a"[..]]);
    }

    #[test]
    fn dict_empty_and_nested() {
        assert_eq!(parse_ok(b"de").as_dict(), Some(&[][..]));
        let node = parse_ok(b"d1:ad1:bi1eee");
        let inner = node.get(b"a").expect("应有 key a");
        assert_eq!(inner.get(b"b").and_then(Node::as_integer), Some(1));
    }

    #[test]
    fn top_level_accepts_any_valid_value() {
        assert_eq!(parse_ok(b"i7e").as_integer(), Some(7));
        assert_eq!(parse_ok(b"2:hi").as_bytes(), Some(&b"hi"[..]));
        assert!(parse_ok(b"l1:a1:be").as_list().is_some());
        assert!(parse_ok(b"d1:ai1ee").as_dict().is_some());
    }

    #[test]
    fn info_span_matches_raw_substring() {
        let input = b"d8:announce3:url4:infod6:lengthi1e4:name1:a12:piece lengthi1e6:pieces0:ee";
        let root = parse_ok(input);
        let info = root.get(b"info").expect("应有 info");
        let expected = b"d6:lengthi1e4:name1:a12:piece lengthi1e6:pieces0:e";
        assert_eq!(info.raw(input), Some(&expected[..]));
        // 区间覆盖 info 字典完整字节：从 'd' 到闭合的 'e'。
        assert_eq!(&input[info.span.start..info.span.end], expected);
    }

    #[test]
    fn parse_prefix_stops_after_first_value() {
        let (node, consumed) = parse_prefix(b"i42etailing").expect("应解析成功");
        assert_eq!(node.as_integer(), Some(42));
        assert_eq!(consumed, 4);

        let input = b"d1:ai1e4:data5:rawxxetrailing";
        let (node, consumed) = parse_prefix(input).expect("应解析成功");
        assert_eq!(node.get(b"a").and_then(Node::as_integer), Some(1));
        assert_eq!(
            node.get(b"data").and_then(Node::as_bytes),
            Some(&b"rawxx"[..])
        );
        assert_eq!(consumed, 21);
        assert_eq!(&input[consumed..consumed + 3], b"tra");

        // 错误规则与 parse 一致。
        assert!(parse_prefix(b"").is_err());
        assert!(matches!(
            parse_prefix(b"i03e"),
            Err(Error::InvalidInteger { .. })
        ));
    }

    #[test]
    fn duplicate_key_last_value_wins() {
        let node = parse_ok(b"d1:ai1e1:ai2ee");
        assert_eq!(node.get(b"a").and_then(Node::as_integer), Some(2));
        // 重复 key 只保留一项，且保留首次出现的位置。
        assert_eq!(node.as_dict().map(<[_]>::len), Some(1));
        assert_eq!(node.encode(), b"d1:ai2ee");
    }

    // ---------- 编码 ----------

    #[test]
    fn encode_sorts_dict_keys() {
        let node = Node::dict(vec![("b", Node::integer(2)), ("a", Node::integer(1))]);
        assert_eq!(node.encode(), b"d1:ai1e1:bi2ee");
    }

    #[test]
    fn encode_integer_shortest() {
        assert_eq!(Node::integer(0).encode(), b"i0e");
        assert_eq!(Node::integer(42).encode(), b"i42e");
        assert_eq!(Node::integer(-7).encode(), b"i-7e");
        assert_eq!(Node::integer(i64::MIN).encode(), b"i-9223372036854775808e");
        assert_eq!(Node::integer(i64::MAX).encode(), b"i9223372036854775807e");
    }

    #[test]
    fn encode_roundtrip_canonical_inputs() {
        let canonical: &[&[u8]] = &[
            b"i42e",
            b"0:",
            b"5:hello",
            b"le",
            b"li1e3:abce",
            b"de",
            b"d1:ai1e1:bi2ee",
            b"d1:ai1e4:infod1:bi2eee",
        ];
        for input in canonical {
            let node = parse_ok(input);
            assert_eq!(node.encode(), *input, "规范输入应往返一致：{input:?}");
        }
    }

    #[test]
    fn constructors_encode_expected_bytes() {
        let node = Node::list(vec![
            Node::integer(1),
            Node::bytes("abc"),
            Node::list(vec![]),
            Node::dict(vec![("k", Node::bytes([0u8, 255u8]))]),
        ]);
        assert_eq!(node.encode(), b"li1e3:abcled1:k2:\x00\xffee");
    }

    // ---------- 非法整数 ----------

    #[test]
    fn integer_rejects_leading_zero() {
        for input in [&b"i03e"[..], b"i00e", b"i-01e"] {
            match parse_err(input) {
                Error::InvalidInteger { offset, reason } => {
                    assert_eq!(offset, 0, "输入：{input:?}");
                    assert_eq!(reason, "不允许前导零", "输入：{input:?}");
                }
                other => panic!("期望 InvalidInteger，实际：{other:?}"),
            }
        }
    }

    #[test]
    fn integer_rejects_negative_zero() {
        match parse_err(b"i-0e") {
            Error::InvalidInteger { offset, reason } => {
                assert_eq!(offset, 0);
                assert_eq!(reason, "不允许 -0");
            }
            other => panic!("期望 InvalidInteger，实际：{other:?}"),
        }
    }

    #[test]
    fn integer_rejects_empty_and_sign_only() {
        for input in [&b"ie"[..], b"i-e"] {
            assert!(
                matches!(parse_err(input), Error::InvalidInteger { .. }),
                "输入：{input:?}"
            );
        }
    }

    #[test]
    fn integer_rejects_overflow() {
        for input in [
            &b"i9223372036854775808e"[..],
            b"i-9223372036854775809e",
            b"i99999999999999999999999999e",
        ] {
            match parse_err(input) {
                Error::InvalidInteger { reason, .. } => {
                    assert_eq!(reason, "超出 i64 范围", "输入：{input:?}");
                }
                other => panic!("期望 InvalidInteger，实际：{other:?}"),
            }
        }
    }

    #[test]
    fn integer_rejects_non_digits() {
        for input in [&b"i1a2e"[..], b"i+1e", b"i1.5e", b"i 1e"] {
            assert!(
                matches!(parse_err(input), Error::InvalidInteger { .. }),
                "输入：{input:?}"
            );
        }
    }

    // ---------- 非法字节串与结构 ----------

    #[test]
    fn bytes_rejects_out_of_range() {
        match parse_err(b"5:abc") {
            Error::UnexpectedEof { offset } => assert_eq!(offset, 2),
            other => panic!("期望 UnexpectedEof，实际：{other:?}"),
        }
        assert!(matches!(parse_err(b"3:ab"), Error::UnexpectedEof { .. }));
    }

    #[test]
    fn bytes_rejects_bad_length_syntax() {
        for input in [&b"3abc"[..], b"1x:ab", b":abc"] {
            assert!(
                matches!(parse_err(input), Error::InvalidStringLength { .. })
                    || matches!(parse_err(input), Error::UnexpectedByte { .. }),
                "输入：{input:?}"
            );
        }
        // 明确的缺冒号与非数字长度都应为 InvalidStringLength。
        assert!(matches!(
            parse_err(b"3abc"),
            Error::InvalidStringLength { offset: 0 }
        ));
        assert!(matches!(
            parse_err(b"1x:ab"),
            Error::InvalidStringLength { offset: 0 }
        ));
    }

    #[test]
    fn bytes_rejects_length_overflow() {
        match parse_err(b"99999999999999999999999999:x") {
            Error::InvalidStringLength { offset } => assert_eq!(offset, 0),
            other => panic!("期望 InvalidStringLength，实际：{other:?}"),
        }
    }

    #[test]
    fn trailing_bytes_rejected() {
        match parse_err(b"i1ei1e") {
            Error::TrailingBytes { offset } => assert_eq!(offset, 3),
            other => panic!("期望 TrailingBytes，实际：{other:?}"),
        }
        assert!(matches!(parse_err(b"i1ex"), Error::TrailingBytes { .. }));
        assert!(matches!(
            parse_err(b"1:a "),
            Error::TrailingBytes { offset: 3 }
        ));
    }

    #[test]
    fn truncated_inputs_report_eof() {
        for input in [
            &b""[..],
            b"i1",
            b"i42",
            b"l",
            b"li1e",
            b"d",
            b"d1:a",
            b"d1:ai1e",
            b"5:hel",
        ] {
            assert!(
                matches!(parse_err(input), Error::UnexpectedEof { .. }),
                "输入：{input:?}，实际：{:?}",
                parse_err(input)
            );
        }
    }

    #[test]
    fn empty_input_eof_at_zero() {
        match parse_err(b"") {
            Error::UnexpectedEof { offset } => assert_eq!(offset, 0),
            other => panic!("期望 UnexpectedEof，实际：{other:?}"),
        }
    }

    #[test]
    fn dict_rejects_non_string_key() {
        match parse_err(b"di1ei2ee") {
            Error::NonStringKey { offset } => assert_eq!(offset, 1),
            other => panic!("期望 NonStringKey，实际：{other:?}"),
        }
        assert!(matches!(
            parse_err(b"dl1:aei1ee"),
            Error::NonStringKey { offset: 1 }
        ));
        assert!(matches!(parse_err(b"d3:abi1"), Error::UnexpectedEof { .. }));
    }

    #[test]
    fn unexpected_byte_at_start() {
        match parse_err(b"x") {
            Error::UnexpectedByte { offset, byte } => {
                assert_eq!(offset, 0);
                assert_eq!(byte, b'x');
            }
            other => panic!("期望 UnexpectedByte，实际：{other:?}"),
        }
        assert!(matches!(parse_err(b"@"), Error::UnexpectedByte { .. }));
    }

    // ---------- 深度限制 ----------

    /// 构造 `depth` 层嵌套的列表，最内层是整数 1。
    fn nested_lists(depth: usize) -> Vec<u8> {
        let mut out = Vec::new();
        out.extend(std::iter::repeat_n(b'l', depth));
        out.extend_from_slice(b"i1e");
        out.extend(std::iter::repeat_n(b'e', depth));
        out
    }

    #[test]
    fn depth_at_limit_is_ok() {
        let input = nested_lists(MAX_BENCODE_DEPTH);
        let node = parse_ok(&input);
        assert!(node.as_list().is_some());
    }

    #[test]
    fn depth_over_limit_is_rejected() {
        let input = nested_lists(MAX_BENCODE_DEPTH + 1);
        match parse_err(&input) {
            Error::DepthExceeded { offset } => assert_eq!(offset, MAX_BENCODE_DEPTH),
            other => panic!("期望 DepthExceeded，实际：{other:?}"),
        }
    }

    #[test]
    fn depth_limit_applies_to_dicts() {
        // d1:a 嵌套：深度 64 合法，65 超限。
        let input_ok = {
            let mut out = Vec::new();
            for _ in 0..MAX_BENCODE_DEPTH {
                out.extend_from_slice(b"d1:a");
            }
            out.extend_from_slice(b"i1e");
            out.extend(std::iter::repeat_n(b'e', MAX_BENCODE_DEPTH));
            out
        };
        assert!(parse(&input_ok).is_ok());

        let input_bad = {
            let mut out = Vec::new();
            for _ in 0..MAX_BENCODE_DEPTH + 1 {
                out.extend_from_slice(b"d1:a");
            }
            out.extend_from_slice(b"i1e");
            out.extend(std::iter::repeat_n(b'e', MAX_BENCODE_DEPTH + 1));
            out
        };
        assert!(matches!(
            parse(&input_bad),
            Err(Error::DepthExceeded { .. })
        ));
    }

    // ---------- proptest ----------

    /// 生成任意规范节点（深度 ≤ 4，字典 key 唯一）。
    fn arb_node() -> impl Strategy<Value = Node> {
        let leaf = prop_oneof![
            any::<i64>().prop_map(Node::integer),
            prop::collection::vec(any::<u8>(), 0..24).prop_map(Node::bytes),
        ];
        leaf.prop_recursive(4, 64, 4, |inner| {
            prop_oneof![
                prop::collection::vec(inner.clone(), 0..4).prop_map(Node::list),
                prop::collection::btree_map(prop::collection::vec(any::<u8>(), 0..8), inner, 0..4)
                    .prop_map(|map| Node::dict(map.into_iter().collect::<Vec<_>>())),
            ]
        })
    }

    /// 去掉所有节点的 span，便于把解析结果与构造器生成节点的结构做比较。
    fn normalize(node: &Node) -> Node {
        match &node.value {
            Value::Integer(value) => Node::integer(*value),
            Value::Bytes(bytes) => Node::bytes(bytes.clone()),
            Value::List(items) => Node::list(items.iter().map(normalize).collect()),
            Value::Dict(entries) => Node {
                value: Value::Dict(
                    entries
                        .iter()
                        .map(|(key, value)| (key.clone(), normalize(value)))
                        .collect(),
                ),
                span: Span::default(),
            },
        }
    }

    proptest! {
        /// 任意规范节点：编码后可解析，结构相等（忽略 span），再编码字节一致。
        #[test]
        fn proptest_encode_parse_roundtrip(node in arb_node()) {
            let encoded = node.encode();
            let parsed = parse(&encoded).expect("编码结果应可解析");
            prop_assert_eq!(normalize(&parsed), normalize(&node));
            prop_assert_eq!(parsed.encode(), encoded);
        }

        /// 任意字节输入都不会 panic。
        #[test]
        fn proptest_random_bytes_do_not_panic(input in prop::collection::vec(any::<u8>(), 0..160)) {
            let _ = parse(&input);
        }
    }
}
