use nsocket_core::{WebSocketClient, WebSocketConnection, WebSocketServer};
use std::{
    collections::HashMap,
    sync::{
        Arc, Mutex, OnceLock,
        atomic::{AtomicU64, Ordering},
    },
};

pub(crate) enum Object {
    Client(WebSocketClient),
    Server(Arc<WebSocketServer>),
    Connection(Arc<WebSocketConnection>),
}
static NEXT: AtomicU64 = AtomicU64::new(1);
static OBJECTS: OnceLock<Mutex<HashMap<u64, Arc<tokio::sync::Mutex<Object>>>>> = OnceLock::new();

fn objects() -> &'static Mutex<HashMap<u64, Arc<tokio::sync::Mutex<Object>>>> {
    OBJECTS.get_or_init(|| Mutex::new(HashMap::new()))
}
pub(crate) fn insert(object: Object) -> u64 {
    let id = NEXT.fetch_add(1, Ordering::Relaxed);
    if id == 0 {
        return 0;
    }
    objects()
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .insert(id, Arc::new(tokio::sync::Mutex::new(object)));
    id
}
pub(crate) fn get(id: u64) -> Result<Arc<tokio::sync::Mutex<Object>>, ()> {
    if id == 0 {
        return Err(());
    }
    objects()
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .get(&id)
        .cloned()
        .ok_or(())
}
pub(crate) fn remove(id: u64) -> bool {
    id != 0
        && objects()
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&id)
            .is_some()
}
