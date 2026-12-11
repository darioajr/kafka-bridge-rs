#!/bin/sh
# The Strimzi Cluster Operator starts the bridge container with this path and mounts the configuration it generates
# in custom-config. The JVM variables that it sets have no meaning here.
exec /usr/local/bin/kafka-bridge-rs --config-file=/opt/strimzi/custom-config/application.properties "$@"
