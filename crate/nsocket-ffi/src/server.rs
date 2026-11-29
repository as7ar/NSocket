use crate::{
    NsocketStatus,
    error::{core, ffi},
    handle::{self, Object},
    runtime,
};
use std::{slice, str};

#[unsafe(no_mangle)]
pub unsafe extern "C" fn nsocket_server_create(
    address: *const u8,
    len: u64,
    out: *mut u64,
) -> NsocketStatus {
    ffi(|| {
        if out.is_null() {
            return Err(NsocketStatus::InvalidArgument);
        }
        let address = input(address, len)?;
        let rt = runtime::get().map_err(|_| NsocketStatus::RuntimeError)?;
        let server = rt
            .block_on(nsocket_core::WebSocketServer::new(address))
            .map_err(|_| NsocketStatus::CoreError)?;
        let id = handle::insert(Object::Server(std::sync::Arc::new(server)));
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
pub unsafe extern "C" fn nsocket_server_create_with_subprotocol(
    address: *const u8,
    address_len: u64,
    subprotocol: *const u8,
    subprotocol_len: u64,
    out: *mut u64,
) -> NsocketStatus {
    ffi(|| {
        if out.is_null() {
            return Err(NsocketStatus::InvalidArgument);
        }
        let address = input(address, address_len)?;
        let subprotocol = input(subprotocol, subprotocol_len)?;
        let subprotocol = (!subprotocol.is_empty()).then(|| subprotocol.to_owned());
        let rt = runtime::get().map_err(|_| NsocketStatus::RuntimeError)?;
        let server = rt
            .block_on(nsocket_core::WebSocketServer::new_with_subprotocol(
                address,
                subprotocol,
            ))
            .map_err(|_| NsocketStatus::CoreError)?;
        let id = handle::insert(Object::Server(std::sync::Arc::new(server)));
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
pub extern "C" fn nsocket_server_start(id: u64) -> NsocketStatus {
    ffi(|| {
        let o = handle::get(id).map_err(|_| NsocketStatus::InvalidHandle)?;
        runtime::get()
            .map_err(|_| NsocketStatus::RuntimeError)?
            .block_on(async {
                let o = o.lock().await;
                match &*o {
                    Object::Server(s) => core(s.start().await),
                    _ => Err(NsocketStatus::InvalidHandle),
                }
            })
    })
    .map(|_| NsocketStatus::Ok)
    .unwrap_or_else(|e| e)
}
#[unsafe(no_mangle)]
pub extern "C" fn nsocket_server_accept(id: u64, out: *mut u64) -> NsocketStatus {
    ffi(|| {
        if out.is_null() {
            return Err(NsocketStatus::InvalidArgument);
        }
        let o = handle::get(id).map_err(|_| NsocketStatus::InvalidHandle)?;
        let rt = runtime::get().map_err(|_| NsocketStatus::RuntimeError)?;
        let server = rt.block_on(async {
            let o = o.lock().await;
            match &*o {
                Object::Server(server) => Ok(server.clone()),
                _ => Err(NsocketStatus::InvalidHandle),
            }
        })?;
        let c = rt
            .block_on(server.accept())
            .map_err(|_| NsocketStatus::CoreError)?;
        let cid = handle::insert(Object::Connection(std::sync::Arc::new(c)));
        if cid == 0 {
            return Err(NsocketStatus::RuntimeError);
        }
        unsafe { *out = cid };
        Ok(())
    })
    .map(|_| NsocketStatus::Ok)
    .unwrap_or_else(|e| e)
}
#[unsafe(no_mangle)]
pub extern "C" fn nsocket_server_stop(id: u64) -> NsocketStatus {
    ffi(|| {
        let o = handle::get(id).map_err(|_| NsocketStatus::InvalidHandle)?;
        runtime::get()
            .map_err(|_| NsocketStatus::RuntimeError)?
            .block_on(async {
                let o = o.lock().await;
                match &*o {
                    Object::Server(s) => core(s.stop().await),
                    _ => Err(NsocketStatus::InvalidHandle),
                }
            })
    })
    .map(|_| NsocketStatus::Ok)
    .unwrap_or_else(|e| e)
}
#[unsafe(no_mangle)]
pub extern "C" fn nsocket_server_destroy(id: u64) -> NsocketStatus {
    if handle::remove(id) {
        NsocketStatus::Ok
    } else {
        NsocketStatus::InvalidHandle
    }
}
#[unsafe(no_mangle)]
pub extern "C" fn nsocket_connection_send_text(
    id: u64,
    data: *const u8,
    len: u64,
) -> NsocketStatus {
    ffi(|| {
        let text = input(data, len)?;
        let rt = runtime::get().map_err(|_| NsocketStatus::RuntimeError)?;
        let connection = get_connection(rt, id)?;
        rt.block_on(connection.send_text(text.to_owned()))
            .map_err(|_| NsocketStatus::CoreError)
    })
    .map(|_| NsocketStatus::Ok)
    .unwrap_or_else(|e| e)
}
#[unsafe(no_mangle)]
pub unsafe extern "C" fn nsocket_connection_send_binary(
    id: u64,
    data: *const u8,
    len: u64,
) -> NsocketStatus {
    ffi(|| {
        let bytes = bytes(data, len)?;
        let rt = runtime::get().map_err(|_| NsocketStatus::RuntimeError)?;
        let connection = get_connection(rt, id)?;
        rt.block_on(connection.send_binary(bytes.to_vec()))
            .map_err(|_| NsocketStatus::CoreError)
    })
    .map(|_| NsocketStatus::Ok)
    .unwrap_or_else(|e| e)
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn nsocket_connection_send_ping(
    id: u64,
    data: *const u8,
    len: u64,
) -> NsocketStatus {
    ffi(|| {
        let payload = bytes(data, len)?;
        let rt = runtime::get().map_err(|_| NsocketStatus::RuntimeError)?;
        let connection = get_connection(rt, id)?;
        rt.block_on(connection.send(nsocket_core::Message::Ping(payload.to_vec().into())))
            .map_err(|_| NsocketStatus::CoreError)
    })
    .map(|_| NsocketStatus::Ok)
    .unwrap_or_else(|e| e)
}
#[unsafe(no_mangle)]
pub unsafe extern "C" fn nsocket_connection_receive(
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
            *data = std::ptr::null_mut();
            *len = 0
        };
        let rt = runtime::get().map_err(|_| NsocketStatus::RuntimeError)?;
        let connection = get_connection(rt, id)?;
        let m = rt
            .block_on(connection.recv())
            .map_err(|_| NsocketStatus::CoreError)?;
        match m {
            Some(nsocket_core::Message::Text(t)) => put(1, t.as_bytes().to_vec(), kind, data, len),
            Some(nsocket_core::Message::Binary(b)) => put(2, b.to_vec(), kind, data, len),
            Some(nsocket_core::Message::Ping(b)) => put(3, b.to_vec(), kind, data, len),
            Some(nsocket_core::Message::Pong(b)) => put(4, b.to_vec(), kind, data, len),
            Some(nsocket_core::Message::Close(frame)) => {
                let payload = close_payload(frame);
                put(5, payload, kind, data, len)
            }
            None => Ok(()),
            Some(_) => Err(NsocketStatus::CoreError),
        }
    })
    .map(|_| NsocketStatus::Ok)
    .unwrap_or_else(|e| e)
}
#[unsafe(no_mangle)]
pub extern "C" fn nsocket_connection_destroy(id: u64) -> NsocketStatus {
    if handle::remove(id) {
        NsocketStatus::Ok
    } else {
        NsocketStatus::InvalidHandle
    }
}

#[unsafe(no_mangle)]
pub extern "C" fn nsocket_connection_close(id: u64) -> NsocketStatus {
    ffi(|| {
        let rt = runtime::get().map_err(|_| NsocketStatus::RuntimeError)?;
        let connection = get_connection(rt, id)?;
        rt.block_on(connection.close())
            .map_err(|_| NsocketStatus::CoreError)
    })
    .map(|_| NsocketStatus::Ok)
    .unwrap_or_else(|e| e)
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn nsocket_connection_close_with_reason(
    id: u64,
    code: u32,
    reason: *const u8,
    reason_len: u64,
) -> NsocketStatus {
    ffi(|| {
        let code = u16::try_from(code).map_err(|_| NsocketStatus::InvalidArgument)?;
        let reason = input(reason, reason_len)?;
        let rt = runtime::get().map_err(|_| NsocketStatus::RuntimeError)?;
        let connection = get_connection(rt, id)?;
        rt.block_on(connection.close_with_reason(code, reason))
            .map_err(|_| NsocketStatus::CoreError)
    })
    .map(|_| NsocketStatus::Ok)
    .unwrap_or_else(|e| e)
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn nsocket_connection_get_subprotocol(
    id: u64,
    data: *mut *mut u8,
    len: *mut u64,
) -> NsocketStatus {
    ffi(|| {
        if data.is_null() || len.is_null() {
            return Err(NsocketStatus::InvalidArgument);
        }
        unsafe {
            *data = std::ptr::null_mut();
            *len = 0
        };
        let rt = runtime::get().map_err(|_| NsocketStatus::RuntimeError)?;
        let connection = get_connection(rt, id)?;
        if let Some(protocol) = connection.subprotocol() {
            let mut bytes = protocol.as_bytes().to_vec();
            unsafe {
                *data = bytes.as_mut_ptr();
                *len = bytes.len() as u64;
            }
            std::mem::forget(bytes);
        }
        Ok(())
    })
    .map(|_| NsocketStatus::Ok)
    .unwrap_or_else(|e| e)
}
fn get_connection(
    rt: &tokio::runtime::Runtime,
    id: u64,
) -> Result<std::sync::Arc<nsocket_core::WebSocketConnection>, NsocketStatus> {
    let object = handle::get(id).map_err(|_| NsocketStatus::InvalidHandle)?;
    rt.block_on(async {
        let object = object.lock().await;
        match &*object {
            Object::Connection(connection) => Ok(connection.clone()),
            _ => Err(NsocketStatus::InvalidHandle),
        }
    })
}
fn input(p: *const u8, n: u64) -> Result<&'static str, NsocketStatus> {
    str::from_utf8(bytes(p, n)?).map_err(|_| NsocketStatus::InvalidArgument)
}
fn bytes(p: *const u8, n: u64) -> Result<&'static [u8], NsocketStatus> {
    if p.is_null() {
        return if n == 0 {
            Ok(&[])
        } else {
            Err(NsocketStatus::InvalidArgument)
        };
    }
    let n = usize::try_from(n).map_err(|_| NsocketStatus::InvalidArgument)?;
    if n > isize::MAX as usize {
        return Err(NsocketStatus::InvalidArgument);
    }
    Ok(unsafe { slice::from_raw_parts(p, n) })
}
fn put(
    k: u32,
    mut b: Vec<u8>,
    kind: *mut u32,
    data: *mut *mut u8,
    len: *mut u64,
) -> Result<(), NsocketStatus> {
    let p = b.as_mut_ptr();
    let n = b.len() as u64;
    std::mem::forget(b);
    unsafe {
        *kind = k;
        *data = p;
        *len = n
    };
    Ok(())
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
