use private_channel_metrics::{counter_vec, histogram_vec};

counter_vec!(
    GATEWAY_REQUESTS_TOTAL,
    "private_channel_gateway_requests_total",
    "Total gateway requests by method, target, and status",
    &["method", "target", "status"]
);

histogram_vec!(
    GATEWAY_REQUEST_DURATION,
    "private_channel_gateway_request_duration_seconds",
    "End-to-end gateway request latency",
    &["method", "target"]
);

counter_vec!(
    GATEWAY_ERRORS_TOTAL,
    "private_channel_gateway_errors_total",
    "Pre-routing and backend errors by type",
    &["error_type"]
);

counter_vec!(
    GATEWAY_REJECTED_TOTAL,
    "private_channel_gateway_rejected_total",
    "Connections or requests rejected by a resource guard, by reason",
    &["reason"]
);

counter_vec!(
    GATEWAY_HISTORY_SCOPED_TOTAL,
    "private_channel_gateway_history_scoped_total",
    "History requests by how their caller's ownership of the address resolved",
    &["outcome"]
);

counter_vec!(
    GATEWAY_TLS_HANDSHAKES_TOTAL,
    "private_channel_gateway_tls_handshakes_total",
    "Completed TLS handshakes on the public port, by key exchange group. Includes our own probes, which are all X25519MLKEM768",
    &["group"]
);

pub fn init() {
    private_channel_metrics::init_metrics!(
        GATEWAY_REQUESTS_TOTAL,
        GATEWAY_REQUEST_DURATION,
        GATEWAY_ERRORS_TOTAL,
        GATEWAY_REJECTED_TOTAL,
        GATEWAY_HISTORY_SCOPED_TOTAL,
        GATEWAY_TLS_HANDSHAKES_TOTAL,
    );
}
