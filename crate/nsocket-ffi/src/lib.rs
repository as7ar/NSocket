mod client;
mod error;
mod handle;
mod runtime;
mod server;

pub use error::*;

use std::ffi::c_void;

/// Releases a byte buffer returned by `nsocket_client_receive` or
/// `nsocket_connection_receive`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn nsocket_buffer_free(data: *mut u8, len: u64) {
    if !data.is_null() {
        // SAFETY: The pointer and length must be the unchanged pair returned by this library.
        if let Ok(len) = usize::try_from(len) {
            unsafe { drop(Vec::from_raw_parts(data, len, len)) };
        }
    }
}

/// Initializes the shared Tokio runtime. Safe to call repeatedly.
#[unsafe(no_mangle)]
pub extern "C" fn nsocket_init() -> NsocketStatus {
    runtime::get()
        .map(|_| NsocketStatus::Ok)
        .unwrap_or(NsocketStatus::RuntimeError)
}

/// Returns the ABI version for bindings to check during startup.
#[unsafe(no_mangle)]
pub extern "C" fn nsocket_abi_version() -> u32 {
    1
}

// Keep c_void referenced in generated binding metadata as an opaque pointer type.
const _: Option<*mut c_void> = None;
