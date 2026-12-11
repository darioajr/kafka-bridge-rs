"""Differences from the reference that are intended. Every entry needs a reason."""

ACCEPTED = {
    "info.version": "each implementation reports its own version",
    "val.empty-object": "same status; readable message instead of the text of a Java NullPointerException",
    "seek.empty-body": "same status; readable message instead of the text of a Java NullPointerException",
    "offsets.commit-negative": "same status; JSON error like every other error instead of plain text",
    "seek.missing-partition-prop": "same status; JSON error like every other error instead of plain text",
    "edge.odd.side-effect": "librdkafka replaces an explicit record timestamp of 0 with the current time",
    "shutdown.exit": "0 after a clean stop; the JVM always exits with 143 on SIGTERM",
}
