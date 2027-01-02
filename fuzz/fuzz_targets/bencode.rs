#![no_main]
//! bencode 解析 fuzz 目标（M30）：`parse` 与 `parse_prefix` 对任意字节不 panic。
use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    let _ = btd_core::bencode::parse(data);
    let _ = btd_core::bencode::parse_prefix(data);
});
