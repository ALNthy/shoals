#![no_main]
//! magnet 链接解析 fuzz 目标（M30）：`parse_magnet` 对任意 UTF-8 文本不 panic。
use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    if let Ok(text) = std::str::from_utf8(data) {
        let _ = btd_core::magnet::parse_magnet(text);
    }
});
