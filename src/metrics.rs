use std::time::Instant;

use axum::{http::StatusCode, response::{IntoResponse, Response}};
use prometheus::{Encoder, HistogramVec, IntCounterVec, Registry, TextEncoder, opts, histogram_opts};

pub struct AppMetrics {
    registry: Registry,
    requests: IntCounterVec,
    durations: HistogramVec,
}

impl AppMetrics {
    pub fn new() -> anyhow::Result<Self> {
        let registry = Registry::new();
        let requests = IntCounterVec::new(
            opts!("http_requests_total", "Total HTTP requests"),
            &["route", "method", "status"],
        )?;
        let durations = HistogramVec::new(
            histogram_opts!("http_request_duration_seconds", "HTTP request duration"),
            &["route", "method"],
        )?;

        registry.register(Box::new(requests.clone()))?;
        registry.register(Box::new(durations.clone()))?;

        Ok(Self {
            registry,
            requests,
            durations,
        })
    }

    pub fn observe(&self, route: &str, method: &str, status: &str, started: Instant) {
        self.requests
            .with_label_values(&[route, method, status])
            .inc();
        self.durations
            .with_label_values(&[route, method])
            .observe(started.elapsed().as_secs_f64());
    }

    pub fn response(&self) -> Response {
        let families = self.registry.gather();
        let mut body = Vec::new();
        let encoder = TextEncoder::new();

        match encoder.encode(&families, &mut body) {
            Ok(()) => (
                StatusCode::OK,
                [("content-type", encoder.format_type())],
                body,
            )
                .into_response(),
            Err(error) => (
                StatusCode::INTERNAL_SERVER_ERROR,
                format!("failed to encode metrics: {error}"),
            )
                .into_response(),
        }
    }
}
