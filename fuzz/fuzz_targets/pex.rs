#![no_main]
//! PEX 报文解析 fuzz 目标（M30）：`parse_pex` 对任意负载不 panic。
use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    let _ = btd_core::pex::parse_pex(data);
});
