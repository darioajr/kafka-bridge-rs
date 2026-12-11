# Measured results

Rust bridge against `quay.io/strimzi/kafka-bridge:1.3.0`, measured on 11 December 2026. The targets were set before
any measurement and are hypotheses.

| Target | Measured, Rust against Java | Verdict |
|---|---|---|
| CPU per request −50 % | Produce −69 % to −89 %. Consume −46 % to −48 % | Met for produce, narrowly missed for consume |
| Memory −60 % | Under load −58 % to −77 %. Idle −97 % | Met, except one of two series of `consume-max` (−58 %, the other −65 %) |
| p99 latency −30 % | Produce at a fixed rate −4 % to −11 %. Paced consume −64 %. At maximum load −12 % to −54 % | **Not met in general** |
| Image size −50 % | −88 % | Met |

At maximum load the Rust bridge answered 3.4 times as many produce requests and 2.5 times as many polls.

What this does not show: behaviour on a server, on x86-64, on OpenShift, with a replicated or remote broker, with
TLS, or over days. Everything ran on one laptop.

## Where the gains come from

- **Produce latency is mostly waiting.** Both Kafka clients wait 5 ms by default to fill a batch, and a faster bridge
  cannot shorten that. With `linger.ms=0` p99 fell by 27 % at 500 requests/s and by 47 % at 2000 requests/s.
- **Part of the produce gain is design, not language.** Java creates one Kafka producer per HTTP connection, Rust
  shares one. With `bridge.producer.mode=per-connection`, which copies the Java design, CPU per request still falls
  by 61 % to 68 %, and maximum throughput is 2.4 times that of Java instead of 3.4 times.
- **Consume spends its time on data.** Each poll returns about 100 records of 1 KB as JSON, and the work per record
  dominates. That is why this gain is smaller.

## Load

Median of 3 runs, with the lowest and highest in brackets. No request failed. Each request carries one record of
about 1 KB, except in `produce-batch-200`, where it carries 50.

| Case | Bridge | Requests/s | CPU per request (µs) | p50 (ms) | p95 (ms) | p99 (ms) | Memory (MB) |
|---|---|---:|---:|---:|---:|---:|---:|
| `produce-500` | Java | 500 | 508 (495–516) | 6.0 | 6.8 | 8.1 (7.8–8.8) | 350 |
| | Rust | 500 | 140 (134–144) | 4.0 | 6.6 | 7.3 (7.2–7.3) | 86 |
| | Rust, per connection | 500 | 170 (162–184) | 5.6 | 6.0 | 6.6 (6.6–6.8) | 128 |
| `produce-2000` | Java | 1995 | 260 (257–261) | 5.7 | 6.5 | 8.0 (7.3–8.1) | 350 |
| | Rust | 1996 | 72 (71–73) | 3.9 | 6.5 | 7.6 (7.5–7.7) | 86 |
| | Rust, per connection | 2000 | 100 (98–106) | 5.5 | 5.9 | 6.5 (6.5–6.5) | 129 |
| `produce-batch-200` | Java | 200 | 2287 (2240–2291) | 7.7 | 8.9 | 10.5 (10.2–10.8) | 355 |
| | Rust | 200 | 698 (697–713) | 7.0 | 8.5 | 10.2 (10.0–10.2) | 89 |
| | Rust, per connection | 200 | 795 (777–819) | 6.9 | 7.6 | 9.8 (9.3–11.1) | 131 |
| `produce-max` | Java | 7590 | 225 (203–237) | 25.9 | 36.3 | 48.8 (41.2–53.8) | 386 |
| | Rust | 25540 | 25 (24–25) | 6.8 | 14.6 | 22.3 (22.2–23.4) | 91 |
| | Rust, per connection | 17882 | 77 (67–88) | 9.2 | 21.7 | 32.0 (29.0–38.1) | 162 |
| `consume-paced` | Java | 96 | 1946 (1916–1981) | 5.1 | 15.3 | 20.3 (19.5–20.8) | 424 |
| | Rust | 97 | 1059 (1030–1062) | 2.5 | 5.4 | 7.3 (7.1–8.2) | 131 |
| | Rust, per connection | 97 | 1020 (1009–1073) | 2.6 | 5.2 | 7.2 (6.9–9.2) | 169 |
| `consume-max` | Java | 2543 | 565 (554–572) | 3.6 | 5.9 | 8.3 (7.9–8.3) | 441 |
| | Rust | 6360 | 302 (300–307) | 1.2 | 3.0 | 7.2 (7.1–7.3) | 187 |
| | Rust, per connection | 5930 | 325 (308–332) | 1.3 | 3.3 | 7.7 (7.0–7.9) | 218 |

Change of plain Rust against Java:

| Case | CPU per request | Memory | p95 | p99 | Requests/s |
|---|---:|---:|---:|---:|---:|
| `produce-500` | −72 % | −75 % | −3 % | −11 % | same |
| `produce-2000` | −72 % | −75 % | +1 % | −5 % | same |
| `produce-batch-200` | −69 % | −75 % | −5 % | −4 % | same |
| `produce-max` | −89 % | −76 % | −60 % | −54 % | +236 % |
| `consume-paced` | −46 % | −69 % | −65 % | −64 % | same |
| `consume-max` | −47 % | −58 % | −48 % | −12 % | +150 % |
| `produce-500`, `linger.ms=0` | −58 % | −74 % | −11 % | −27 % | same |
| `produce-2000`, `linger.ms=0` | −77 % | −74 % | −50 % | −47 % | same |

How to read the maximum cases:

- The load is closed: each connection sends its next request after the last answer. The bridges therefore run at
  different rates, so their latencies and CPU per request are not compared at equal load. The fixed rates are.
- The Rust figure for `produce-max` is probably not its limit. The bridge used 0.65 of its 2 CPUs, while k6 used 1.3
  of its own 2.
- In `consume-max` the Rust bridge used 1.92 of its 2 CPUs and Java 1.44.

## JVM settings

The Java image sets no heap or collector options. Within the container limits the JVM chose the serial collector and
a heap of 256 MB. Because that might be unfair to Java, all cases were also run with
`-XX:+UseG1GC -XX:MaxRAMPercentage=50`. It did not help: memory rose to between 462 and 555 MB, CPU per request was
about the same for produce and higher for `consume-max` (774 µs), where throughput fell to 2072 requests/s. Other
settings, such as a smaller heap to save memory, were not tried.

## Footprint

| | Java | Rust | Change |
|---|---:|---:|---:|
| Image, unpacked (arm64) | 465 MB | 56.9 MB | −88 % |
| Image, compressed | 196 MB | 19 MB | −90 % |
| Start until `/ready` answers, median of 7 | 0.91 s | 0.12 s | −87 % |
| Memory when idle after start | 121 MB | 3.7 MB | −97 % |

## Method

- Apple M2 laptop, Podman virtual machine with 6 CPUs. One stack runs at a time, each with its own network and
  single Apache Kafka 4.1.0 broker.
- Bridge: 2 CPUs and 1 GiB. Broker and k6: 2 other CPUs each. `acks=1`, 10 partitions, plain HTTP and plain Kafka,
  metrics and tracing off, default logging.
- Each bridge first gets 45 s of maximum load so that the JVM compiles the hot code. Each case then has 15 s of
  warm-up and 30 s of measurement. The order of the bridges is reversed in every second run.
- CPU and memory come from the bridge's cgroup over the same window as the latency. Memory is the peak of anonymous
  memory, without page cache. Latency is what k6 sees.
- Producing at a fixed rate uses 50 connections, `produce-max` 200. The consume cases use 10 consumers with 100 records
  per poll.
- As a check, the growth of the topic was compared with the requests answered with 200 during `produce-max`. The
  rates agree within 7 % for all three bridges, over slightly different time windows. Exact side effects are checked
  by the conformance suites.
- k6 was the only load generator. wrk2 was not used.
- All figures are from a build before three later changes: one more line in `/metrics`, support for the Strimzi
  operator, and license texts and a dependency list in the image. The image has since grown from 56.9 to 59 MB (−87 %).
  The load was not measured again; both conformance suites were run again and pass.

### Stability

The laptop gets slower after minutes of uninterrupted load, for both bridges and for k6. Right after such a phase
Java fell to 1521 polls per second and Rust to 3546; after a pause of 60 s they were back at 2484 and 6193. The
cause is probably how macOS schedules the virtual machine on its fast and slow cores, which was not proven.

The main series ran at night without pauses. Its two maximum cases were therefore repeated with 60 s of rest before
each case, and the results agree:

| Case | Bridge | Main series, requests/s | With rest | CPU per request, main (µs) | With rest |
|---|---|---:|---:|---:|---:|
| `produce-max` | Java | 7590 | 7516 | 225 | 229 |
| | Rust | 25540 | 26038 | 25 | 27 |
| `consume-max` | Java | 2543 | 2414 | 565 | 575 |
| | Rust | 6360 | 6395 | 302 | 301 |

One daytime series without rest disagrees. There Rust needed 6 % more CPU per request than Java in `consume-max` and
its p99 was 87 % higher. That case ran directly after `produce-max`, in which Rust had put far more load on the machine
than Java. The series is kept in `bench/results/load-norest.json`. The runner now rests before each case by default.

The fixed-rate cases were not repeated with rest. `produce-2000` was in the daytime series, where it gave the
same picture as the main one: CPU per request −76 %, p99 −4 %.

## Reproduce

```sh
bench/all.sh        # more than three hours; leave the machine alone meanwhile
bench/report.py     # prints the tables from bench/results/*.json
```
