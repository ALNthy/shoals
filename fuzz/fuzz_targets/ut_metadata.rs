#![no_main]
//! ut_metadata 扩展消息解析 fuzz 目标（M30）：扩展握手与 ut_metadata 消息解析不 panic。
use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    let _ = btd_core::magnet::parse_extension_handshake(data);
    let _ = btd_core::magnet::parse_ut_metadata(data);
    let _ = btd_core::bencode::parse_prefix(data);
});
