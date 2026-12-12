"""Differences from the reference that are intended. Every entry needs a reason."""

ACCEPTED = {
    "info.version": "each implementation reports its own version",
    "val.empty-object": "same status; readable message instead of the text of a Java NullPointerException",
    "seek.empty-body": "same status; readable message instead of the text of a Java NullPointerException",
    "offsets.commit-negative": "same status; JSON error like every other error instead of plain text",
    "seek.missing-partition-prop": "same status; JSON error like every other error instead of plain text",
    "edge.odd.side-effect": "librdkafka replaces an explicit record timestamp of 0 with the current time",
    "httpstls.groups-p384.tls13.p256": "both refuse a TLS 1.3 client without a common group; the JDK sends unexpected_message, rustls handshake_failure",
    "httpstls.groups-p384.tls13.x25519": "both refuse a TLS 1.3 client without a common group; the JDK sends unexpected_message, rustls handshake_failure",
    "httpstls.groups-space.tls13.x25519": "both refuse a TLS 1.3 client without a common group; the JDK sends unexpected_message, rustls handshake_failure",
    "httpstls.unknown-suite.ready": "an unknown cipher suite stops the start; Java starts and fails every handshake",
    "oauth.native-secret.ready": "the Kafka client's own OAuth login handler needs jose4j, which the Java bridge image lacks; it works here",
    "oauth.native-secret-settings.ready": "the Kafka client's own OAuth login handler needs jose4j, which the Java bridge image lacks; it works here",
    "oauth.native-signed-assertion.ready": "the Kafka client's own OAuth login handler needs jose4j, which the Java bridge image lacks; it works here",
    "shutdown.exit": "0 after a clean stop; the JVM always exits with 143 on SIGTERM",
}
