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

/// Connects with NUL-delimited header name/value pairs and requested subprotocols.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn nsocket_client_connect_with_options(
    id: u64,
    url: *const u8,
    url_len: u64,
    headers: *const u8,
    headers_len: u64,
    subprotocols: *const u8,
    subprotocols_len: u64,
) -> NsocketStatus {
    ffi(|| {
        let url = input(url, url_len)?;
        let headers = parse_pairs(input_bytes(headers, headers_len)?)?;
        let subprotocols = parse_strings(input_bytes(subprotocols, subprotocols_len)?)?;
        let object = handle::get(id).map_err(|_| NsocketStatus::InvalidHandle)?;
        runtime::get()
            .map_err(|_| NsocketStatus::RuntimeError)?
            .block_on(async {
                let mut obj = object.lock().await;
                match &mut *obj {
                    Object::Client(client) => core(
                        client
                            .connect_with_options(url, &headers, &subprotocols)
                            .await,
                    ),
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

#[unsafe(no_mangle)]
pub unsafe extern "C" fn nsocket_client_send_ping(
    id: u64,
    data: *const u8,
    len: u64,
) -> NsocketStatus {
    ffi(|| {
        let payload = input_bytes(data, len)?;
        let object = handle::get(id).map_err(|_| NsocketStatus::InvalidHandle)?;
        runtime::get()
            .map_err(|_| NsocketStatus::RuntimeError)?
            .block_on(async {
                let obj = object.lock().await;
                match &*obj {
                    Object::Client(c) => core(c.send(Message::Ping(payload.to_vec().into())).await),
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
            Some(Message::Ping(b)) => write_buffer(3, b.to_vec(), kind, data, len),
            Some(Message::Pong(b)) => write_buffer(4, b.to_vec(), kind, data, len),
            Some(Message::Close(frame)) => {
                let payload = close_payload(frame);
                write_buffer(5, payload, kind, data, len)
            }
            None => Ok(()),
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
pub unsafe extern "C" fn nsocket_client_disconnect_with_reason(
    id: u64,
    code: u32,
    reason: *const u8,
    reason_len: u64,
) -> NsocketStatus {
    ffi(|| {
        let code = u16::try_from(code).map_err(|_| NsocketStatus::InvalidArgument)?;
        let reason = input(reason, reason_len)?;
        let object = handle::get(id).map_err(|_| NsocketStatus::InvalidHandle)?;
        runtime::get()
            .map_err(|_| NsocketStatus::RuntimeError)?
            .block_on(async {
                let mut object = object.lock().await;
                match &mut *object {
                    Object::Client(client) => {
                        core(client.disconnect_with_reason(code, reason).await)
                    }
                    _ => Err(NsocketStatus::InvalidHandle),
                }
            })
    })
    .map(|_| NsocketStatus::Ok)
    .unwrap_or_else(|e| e)
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn nsocket_client_get_subprotocol(
    id: u64,
    data: *mut *mut u8,
    len: *mut u64,
) -> NsocketStatus {
    ffi(|| {
        if data.is_null() || len.is_null() {
            return Err(NsocketStatus::InvalidArgument);
        }
        unsafe {
            *data = ptr::null_mut();
            *len = 0
        };
        let object = handle::get(id).map_err(|_| NsocketStatus::InvalidHandle)?;
        let protocol = runtime::get()
            .map_err(|_| NsocketStatus::RuntimeError)?
            .block_on(async {
                let object = object.lock().await;
                match &*object {
                    Object::Client(client) => Ok(client.subprotocol().map(str::to_owned)),
                    _ => Err(NsocketStatus::InvalidHandle),
                }
            })?;
        if let Some(protocol) = protocol {
            write_raw_buffer(protocol.into_bytes(), data, len);
        }
        Ok(())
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

fn parse_strings(data: &[u8]) -> Result<Vec<String>, NsocketStatus> {
    if data.is_empty() {
        return Ok(Vec::new());
    }
    if data.last() != Some(&0) {
        return Err(NsocketStatus::InvalidArgument);
    }
    data[..data.len() - 1]
        .split(|byte| *byte == 0)
        .map(|value| {
            let value = std::str::from_utf8(value).map_err(|_| NsocketStatus::InvalidArgument)?;
            if value.is_empty() {
                return Err(NsocketStatus::InvalidArgument);
            }
            Ok(value.to_owned())
        })
        .collect()
}

fn parse_pairs(data: &[u8]) -> Result<Vec<(String, String)>, NsocketStatus> {
    let values = parse_strings_allow_empty(data)?;
    if values.len() % 2 != 0 {
        return Err(NsocketStatus::InvalidArgument);
    }
    let mut pairs = Vec::with_capacity(values.len() / 2);
    for pair in values.chunks_exact(2) {
        if pair[0].is_empty() {
            return Err(NsocketStatus::InvalidArgument);
        }
        pairs.push((pair[0].clone(), pair[1].clone()));
    }
    Ok(pairs)
}

fn parse_strings_allow_empty(data: &[u8]) -> Result<Vec<String>, NsocketStatus> {
    if data.is_empty() {
        return Ok(Vec::new());
    }
    if data.last() != Some(&0) {
        return Err(NsocketStatus::InvalidArgument);
    }
    data[..data.len() - 1]
        .split(|byte| *byte == 0)
        .map(|value| {
            std::str::from_utf8(value)
                .map(str::to_owned)
                .map_err(|_| NsocketStatus::InvalidArgument)
        })
        .collect()
}

fn close_payload(frame: Option<nsocket_core::CloseFrame>) -> Vec<u8> {
    let Some(frame) = frame else {
        return Vec::new();
    };
    let mut payload = Vec::with_capacity(2 + frame.reason.len());
    payload.extend_from_slice(&u16::from(frame.code).to_be_bytes());
    payload.extend_from_slice(frame.reason.as_bytes());
    payload
}

fn write_raw_buffer(mut bytes: Vec<u8>, data: *mut *mut u8, len: *mut u64) {
    unsafe {
        *data = bytes.as_mut_ptr();
        *len = bytes.len() as u64;
    }
    std::mem::forget(bytes);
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
