//! Prometheus metrics exporter. Installs a recorder up front (once per process)
//! and exposes the rendered scrape via `/metrics`.

use std::sync::{Arc, OnceLock};

use axum::extract::State;
use axum::response::IntoResponse;
use metrics_exporter_prometheus::PrometheusHandle;

use crate::AppState;

static HANDLE: OnceLock<Arc<PrometheusHandle>> = OnceLock::new();

/// Install the Prometheus recorder once per process and return a shared handle.
/// Safe to call repeatedly (subsequent calls return the same handle).
pub fn install() -> anyhow::Result<Arc<PrometheusHandle>> {
    use metrics_exporter_prometheus::PrometheusBuilder;

    // One caller builds the recorder and sets it, so the handle always reads the global recorder.
    let handle = HANDLE.get_or_init(|| {
        let rec = PrometheusBuilder::new().build_recorder();
        let handle = Arc::new(rec.handle());
        let _ = metrics::set_global_recorder(Box::new(rec));
        handle
    });
    Ok(handle.clone())
}

/// `GET /metrics`
pub async fn metrics_route(State(st): State<Arc<AppState>>) -> impl IntoResponse {
    let body = st.metrics_handle.render();
    (
        [(
            axum::http::header::CONTENT_TYPE,
            "text/plain; version=0.0.4",
        )],
        body,
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A second recorder would leave some handles without the counters of the process.
    #[test]
    fn each_caller_gets_the_handle_of_the_global_recorder() {
        const CALLERS: usize = 16;
        let start = std::sync::Barrier::new(CALLERS);
        let handles: Vec<_> = std::thread::scope(|scope| {
            let callers: Vec<_> = (0..CALLERS)
                .map(|_| {
                    scope.spawn(|| {
                        start.wait();
                        install().unwrap()
                    })
                })
                .collect();
            callers.into_iter().map(|c| c.join().unwrap()).collect()
        });
        metrics::counter!("walgit_test_install_total").increment(1);
        for handle in handles {
            assert!(handle.render().contains("walgit_test_install_total 1"));
        }
    }
}
