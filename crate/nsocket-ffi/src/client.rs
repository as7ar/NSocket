use crate::{
    NsocketStatus,
    error::{core, ffi},
    handle::{self, Object},
    runtime,
};
use nsocket_core::Message;
use std::{ptr, slice};

#[unsafe(no_mangle)]
pub extern "C" fn nsocket_client_create(out: *mut u64) -> NsocketStatus {
    ffi(|| {
        if out.is_null() {
            return Err(NsocketStatus::InvalidArgument);
        }
        let id = handle::insert(Object::Client(nsocket_core::WebSocketClient::new()));
        if id == 0 {
            return Err(NsocketStatus::RuntimeError);
        }
        unsafe { *out = id };
        Ok(())
    })
    .map(|_| NsocketStatus::Ok)
    .unwrap_or_else(|e| e)
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn nsocket_client_connect(
    id: u64,
    url: *const u8,
    len: u64,
) -> NsocketStatus {
    ffi(|| {
        let text = input(url, len)?;
        let object = handle::get(id).map_err(|_| NsocketStatus::InvalidHandle)?;
        runtime::get()
            .map_err(|_| NsocketStatus::RuntimeError)?
            .block_on(async {
                let mut obj = object.lock().await;
                match &mut *obj {
                    Object::Client(c) => core(c.connect(text).await),
                    _ => Err(NsocketStatus::InvalidHandle),
                }
            })
    })
    .map(|_| NsocketStatus::Ok)
    .unwrap_or_else(|e| e)
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn nsocket_client_send_text(
    id: u64,
    data: *const u8,
    len: u64,
) -> NsocketStatus {
    ffi(|| {
        let text = input(data, len)?;
        let object = handle::get(id).map_err(|_| NsocketStatus::InvalidHandle)?;
        runtime::get()
            .map_err(|_| NsocketStatus::RuntimeError)?
            .block_on(async {
                let obj = object.lock().await;
                match &*obj {
                    Object::Client(c) => core(c.send(Message::Text(text.to_owned().into())).await),
                    _ => Err(NsocketStatus::InvalidHandle),
                }
            })
    })
    .map(|_| NsocketStatus::Ok)
    .unwrap_or_else(|e| e)
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn nsocket_client_send_binary(
    id: u64,
    data: *const u8,
    len: u64,
) -> NsocketStatus {
    ffi(|| {
        let bytes = input_bytes(data, len)?;
        let object = handle::get(id).map_err(|_| NsocketStatus::InvalidHandle)?;
        runtime::get()
            .map_err(|_| NsocketStatus::RuntimeError)?
            .block_on(async {
                let obj = object.lock().await;
                match &*obj {
                    Object::Client(c) => core(c.send(Message::Binary(bytes.to_vec().into())).await),
                    _ => Err(NsocketStatus::InvalidHandle),
                }
            })
    })
    .map(|_| NsocketStatus::Ok)
    .unwrap_or_else(|e| e)
}

/// Writes a message kind (1=text, 2=binary), allocated data pointer, and byte length.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn nsocket_client_receive(
    id: u64,
    kind: *mut u32,
    data: *mut *mut u8,
    len: *mut u64,
) -> NsocketStatus {
    ffi(|| {
        if kind.is_null() || data.is_null() || len.is_null() {
            return Err(NsocketStatus::InvalidArgument);
        }
        unsafe {
            *kind = 0;
            *data = ptr::null_mut();
            *len = 0
        };
        let object = handle::get(id).map_err(|_| NsocketStatus::InvalidHandle)?;
        let rt = runtime::get().map_err(|_| NsocketStatus::RuntimeError)?;
        let connection = rt.block_on(async {
            let obj = object.lock().await;
            match &*obj {
                Object::Client(c) => c.connection_handle().map_err(|_| NsocketStatus::CoreError),
                _ => Err(NsocketStatus::InvalidHandle),
            }
        })?;
        let message = rt
            .block_on(connection.recv())
            .map_err(|_| NsocketStatus::CoreError)?;
        match message {
            Some(Message::Text(t)) => write_buffer(1, t.as_bytes().to_vec(), kind, data, len),
            Some(Message::Binary(b)) => write_buffer(2, b.to_vec(), kind, data, len),
            Some(Message::Close(_)) | None => Ok(()),
            Some(_) => Err(NsocketStatus::CoreError),
        }
    })
    .map(|_| NsocketStatus::Ok)
    .unwrap_or_else(|e| e)
}

#[unsafe(no_mangle)]
pub extern "C" fn nsocket_client_disconnect(id: u64) -> NsocketStatus {
    ffi(|| {
        let o = handle::get(id).map_err(|_| NsocketStatus::InvalidHandle)?;
        runtime::get()
            .map_err(|_| NsocketStatus::RuntimeError)?
            .block_on(async {
                let mut o = o.lock().await;
                match &mut *o {
                    Object::Client(c) => core(c.disconnect().await),
                    _ => Err(NsocketStatus::InvalidHandle),
                }
            })
    })
    .map(|_| NsocketStatus::Ok)
    .unwrap_or_else(|e| e)
}
#[unsafe(no_mangle)]
pub extern "C" fn nsocket_client_destroy(id: u64) -> NsocketStatus {
    if handle::remove(id) {
        NsocketStatus::Ok
    } else {
        NsocketStatus::InvalidHandle
    }
}

fn input(data: *const u8, len: u64) -> Result<&'static str, NsocketStatus> {
    let bytes = input_bytes(data, len)?;
    std::str::from_utf8(bytes).map_err(|_| NsocketStatus::InvalidArgument)
}
fn input_bytes(data: *const u8, len: u64) -> Result<&'static [u8], NsocketStatus> {
    if data.is_null() {
        if len == 0 {
            return Ok(&[]);
        }
        return Err(NsocketStatus::InvalidArgument);
    }
    let len = usize::try_from(len).map_err(|_| NsocketStatus::InvalidArgument)?;
    if len > isize::MAX as usize {
        return Err(NsocketStatus::InvalidArgument);
    }
    Ok(unsafe { slice::from_raw_parts(data, len) })
}
fn write_buffer(
    kind_value: u32,
    mut bytes: Vec<u8>,
    kind: *mut u32,
    data: *mut *mut u8,
    len: *mut u64,
) -> Result<(), NsocketStatus> {
    let ptr = bytes.as_mut_ptr();
    let n = bytes.len() as u64;
    std::mem::forget(bytes);
    unsafe {
        *kind = kind_value;
        *data = ptr;
        *len = n
    };
    Ok(())
}
