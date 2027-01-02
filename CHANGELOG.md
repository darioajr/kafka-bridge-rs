# Changelog

Changes per release, generated from the commits by [git-cliff](https://git-cliff.org).


## [0.3.0] - 2027-01-02

### Features

- serve HTTPS with OpenSSL ([312260e](https://github.com/darioajr/kafka-bridge-rs/commit/312260e32d715d19a1a2a754a16c33de16dfb3e7))

### Bug fixes

- build the image with UBI repositories only ([d7f11a3](https://github.com/darioajr/kafka-bridge-rs/commit/d7f11a3bbaa1ee06331c3518ce27720f00034401))
- build the lab KDC on Alpine, without a RHEL subscription ([bd8020b](https://github.com/darioajr/kafka-bridge-rs/commit/bd8020b7071ae62878ead4c494621c6f592bbb46))
- answer at once when a consumer group is denied ([2ff323c](https://github.com/darioajr/kafka-bridge-rs/commit/2ff323c5f23ee51dfbcffeb1ff7697d436be31e7))

### Performance

- size the poll response from the previous one ([13e2f53](https://github.com/darioajr/kafka-bridge-rs/commit/13e2f5306496181c4d408ddd08cc09616cf4ad60))

### Tests

- resolve the broker's name without Podman's DNS ([0e73893](https://github.com/darioajr/kafka-bridge-rs/commit/0e73893bb3de758dbdd8b8e9308e8f2f8eb70261))
- compare compressed records with the Java bridge ([965980b](https://github.com/darioajr/kafka-bridge-rs/commit/965980bc2e8c226a0964022a4a814afb7e444ba7))
- retry TLS probes without DNS and compare a single traced poll ([3fc8e76](https://github.com/darioajr/kafka-bridge-rs/commit/3fc8e76a177403acd5df0d7b1305045fb462efba))

### Build and CI

- run the conformance suites on every change ([611cfe6](https://github.com/darioajr/kafka-bridge-rs/commit/611cfe6f4f0f76cda3e57867dea8ee5de2c6f1ce))

## [0.2.1] - 2026-12-26

### Performance

- copy plain JSON records without parsing them into a tree ([9d2bb25](https://github.com/darioajr/kafka-bridge-rs/commit/9d2bb252d7013e98c4e071e012b391dbd87a841f))

### Documentation

- jvmOptions.javaSystemProperties is read, not ignored ([182730d](https://github.com/darioajr/kafka-bridge-rs/commit/182730dc0d0c505ac0e75ff8ea558f0d11986288))

### Tests

- use a fixed closed port in the OAuth connection test ([2dfd3a1](https://github.com/darioajr/kafka-bridge-rs/commit/2dfd3a18e4f66e9f1f093486b3aafdcb1b4934fc))

### Build and CI

- cargo audit, changelog and GitHub release from tags ([7eef3ef](https://github.com/darioajr/kafka-bridge-rs/commit/7eef3ef3b7a97c105406dd6e09a2e35f97c47e0a))

## [0.2.0] - 2026-12-14

### Features

- Java names for Kafka TLS settings ([0bb28b8](https://github.com/darioajr/kafka-bridge-rs/commit/0bb28b80ce5c0698414f4b6587a8c4c6d64cb639))
- cipher suites and named groups for HTTPS ([55252f6](https://github.com/darioajr/kafka-bridge-rs/commit/55252f6641dc0af902f7ca9140cf3c5be996ba0c))
- OAUTHBEARER login for Kafka ([1c4c4f8](https://github.com/darioajr/kafka-bridge-rs/commit/1c4c4f824f33005a06e495e890db25ddc70af35c))
- OAUTHBEARER login for Kafka ([900eea1](https://github.com/darioajr/kafka-bridge-rs/commit/900eea1d55cecd920b4d2c88ea37ac12bef2dcf2))
- JKS and PKCS#12 key and trust stores ([6851af6](https://github.com/darioajr/kafka-bridge-rs/commit/6851af6d92953f0e6f7617e70351d144c91ef28d))
- auto.offset.reset=by_duration ([6fd907a](https://github.com/darioajr/kafka-bridge-rs/commit/6fd907a5e0c08072740bb47b012e705c6f4b3b8a))
- Log4j 2 levels per logger, reloaded while running ([5eb4358](https://github.com/darioajr/kafka-bridge-rs/commit/5eb435873a845df5a5b18485a72e69567bb77ae1))
- Kafka client metrics with the Java names and labels ([e39eaa8](https://github.com/darioajr/kafka-bridge-rs/commit/e39eaa861fd2e3f34f610a7828be87a01716ef33))
- JMX exporter configuration for Kafka client metrics ([6c9752c](https://github.com/darioajr/kafka-bridge-rs/commit/6c9752c83cf16aeff6b000cbad3284cf0ccdcb9c))
- messaging.client_id on producer spans, tracing compared with Java ([2f3905c](https://github.com/darioajr/kafka-bridge-rs/commit/2f3905c71fa089fd385a6a6f880144bccbd46d54))
- JVM exit codes after signals ([66aeba9](https://github.com/darioajr/kafka-bridge-rs/commit/66aeba940710d1324622b22e360d27be99cf0bed))
- Kerberos (SASL/GSSAPI) login for Kafka ([c9b91d6](https://github.com/darioajr/kafka-bridge-rs/commit/c9b91d64a19db93a6b989ad364773872ef066d32))

### Bug fixes

- Kerberos login checked at start, W3C random trace flag; operator checks ([e1b183a](https://github.com/darioajr/kafka-bridge-rs/commit/e1b183ac8af1a678a812f68036ba7637373e3931))

### Documentation

- run.py totals after by_duration ([2f91e48](https://github.com/darioajr/kafka-bridge-rs/commit/2f91e48e308f05e773e7d9e917bcb8f4be9838fb))

## [0.1.0] - 2026-12-11

### Features

- image on quay and fixes ([1acabe0](https://github.com/darioajr/kafka-bridge-rs/commit/1acabe093be8d36c98f9235275e2d54cc820ca4b))

