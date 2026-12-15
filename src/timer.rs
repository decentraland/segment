use std::time::Duration;

/// Waits `duration`: on the tokio timer natively, on the JavaScript timer on `wasm32`.
pub(crate) async fn sleep(duration: Duration) {
    #[cfg(not(target_arch = "wasm32"))]
    tokio::time::sleep(duration).await;
    #[cfg(target_arch = "wasm32")]
    gloo_timers::future::sleep(duration).await;
}
