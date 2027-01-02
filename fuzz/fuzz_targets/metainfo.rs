#![no_main]
//! `.torrent` 解析 fuzz 目标（M30）：`metainfo::from_bytes` 对任意字节不 panic。
use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    let _ = btd_core::metainfo::from_bytes(data);
});
