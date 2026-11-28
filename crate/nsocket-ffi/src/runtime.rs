use std::sync::OnceLock;

static RUNTIME: OnceLock<Result<tokio::runtime::Runtime, ()>> = OnceLock::new();

pub(crate) fn get() -> Result<&'static tokio::runtime::Runtime, ()> {
    match RUNTIME.get_or_init(|| {
        tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()
            .map_err(|_| ())
    }) {
        Ok(runtime) => Ok(runtime),
        Err(()) => Err(()),
    }
}
