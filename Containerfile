# Toolchain stage: also used on its own (--target toolchain) as the development image.
FROM registry.access.redhat.com/ubi9/ubi:latest AS toolchain
# Only UBI repositories: on a host with a RHEL subscription, podman adds the RHEL ones, which may refuse access.
RUN dnf install -y --disablerepo='*' --enablerepo='ubi-9-*' --nodocs --setopt=install_weak_deps=0 \
        cargo rustfmt clippy cmake gcc gcc-c++ make perl-core openssl-devel zlib-devel cyrus-sasl-devel krb5-devel \
    && dnf clean all

FROM toolchain AS build
# Records the dependencies in the binary, where vulnerability scanners and SBOM generators find them.
RUN cargo install --locked --root /usr/local cargo-auditable@0.7.8
WORKDIR /src
COPY Cargo.toml Cargo.lock ./
# Dependencies (librdkafka included) are compiled in their own layer, so source edits do not rebuild them.
RUN mkdir src && echo 'fn main() {}' > src/main.rs && cargo auditable build --release --locked && rm -rf src
COPY src ./src
COPY resources ./resources
RUN touch src/main.rs && cargo auditable build --release --locked
COPY image/licenses.sh /
RUN /licenses.sh /licenses

# ubi-micro has no package manager: runtime libraries are installed into its root file system from here.
FROM registry.access.redhat.com/ubi9/ubi-micro:latest AS micro
FROM registry.access.redhat.com/ubi9/ubi:latest AS rootfs
COPY --from=micro / /rootfs/
RUN dnf install -y --disablerepo='*' --enablerepo='ubi-9-*' --installroot /rootfs --releasever 9 --nodocs \
        --setopt=install_weak_deps=0 \
        --setopt=reposdir=/etc/yum.repos.d openssl-libs zlib libstdc++ ca-certificates \
        cyrus-sasl-lib cyrus-sasl-gssapi krb5-libs krb5-workstation \
    && dnf --installroot /rootfs clean all \
    && rm -rf /rootfs/var/cache/* /rootfs/var/log/dnf* /rootfs/var/log/yum*

FROM scratch
LABEL name="kafka-bridge-rs" \
      summary="Experimental Rust implementation of the Strimzi Kafka Bridge HTTP API" \
      license="Apache-2.0"
COPY --from=rootfs /rootfs/ /
COPY LICENSE NOTICE /licenses/
COPY --from=build /licenses /licenses/third-party
# Entry point and paths that the Strimzi Cluster Operator expects.
COPY --chmod=755 image/kafka_bridge_run.sh /opt/strimzi/bin/docker/kafka_bridge_run.sh
COPY --from=build /src/target/release/kafka-bridge-rs /usr/local/bin/kafka-bridge-rs
USER 1001
EXPOSE 8080 8081
# No entry point, like the Java image: the operator passes its script as arguments, which would be appended to it.
CMD ["/usr/local/bin/kafka-bridge-rs"]
