/// Stable status values returned by the NSocket C ABI.
#[repr(i32)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum NsocketStatus {
    Ok = 0,
    InvalidArgument = 1,
    InvalidHandle = 2,
    CoreError = 3,
    RuntimeError = 4,
    BufferTooSmall = 5,
    Panic = 255,
}

pub(crate) fn core<T>(result: nsocket_core::Result<T>) -> Result<T, NsocketStatus> {
    result.map_err(|_| NsocketStatus::CoreError)
}

pub(crate) fn ffi<T>(
    operation: impl FnOnce() -> Result<T, NsocketStatus>,
) -> Result<T, NsocketStatus> {
    std::panic::catch_unwind(std::panic::AssertUnwindSafe(operation))
        .unwrap_or(Err(NsocketStatus::Panic))
}
