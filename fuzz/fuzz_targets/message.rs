#![no_main]
//! 对端消息帧解析 fuzz 目标（M30）：`read_message` 对内存切片用 no-op waker 单次 poll。
use libfuzzer_sys::fuzz_target;
use std::task::{Context, Poll, Waker};

fuzz_target!(|data: &[u8]| {
    let mut slice = data;
    let mut fut = std::pin::pin!(btd_core::peer::message::read_message(&mut slice));
    let waker = Waker::noop();
    let mut cx = Context::from_waker(waker);
    if let Poll::Ready(result) = fut.as_mut().poll(&mut cx) {
        let _ = result;
    }
});
