#![no_main]
//! DHT KRPC 解析 fuzz 目标（M30）：`parse_message`/`decode_nodes`/`decode_peer` 不 panic。
use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    let _ = btd_core::dht::parse_message(data);
    let _ = btd_core::dht::decode_nodes(data);
    let _ = btd_core::dht::decode_peer(data);
});
