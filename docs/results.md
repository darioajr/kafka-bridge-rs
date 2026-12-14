# Measured results

Rust bridge 0.2.0 against `quay.io/strimzi/kafka-bridge:1.3.0`, measured on 14 December 2026. The targets were set
before any measurement and are hypotheses.

| Target | Measured, Rust against Java | Verdict |
|---|---|---|
| CPU per request −50 % | Produce −70 % to −88 %. Consume −47 % | Met for produce, narrowly missed for consume |
| Memory −60 % | Under load −58 % to −80 %. Idle −97 % | Met, except `consume-max` (−58 %) |
| p99 latency −30 % | Produce at a fixed rate −10 % to −57 %, but see below. Paced consume −55 %. At maximum load −18 % to −40 % | **Not met in general** |
| Image size −50 % | −81 % | Met |

At maximum load the Rust bridge answered 3.0 times as many produce requests and 2.6 times as many polls.

The p99 gains at a fixed produce rate depend on a few slow Java runs. In the runs where the host was steady, Java and
Rust had about the same p99 (`produce-2000`: Java 7.6 ms, Rust 7.4 to 7.6 ms), as on 11 December.

What this does not show: behaviour on a server, on x86-64, on OpenShift, with a replicated or remote broker, with
TLS, or over days. Everything ran on one laptop.

## Where the gains come from

- **Produce latency is mostly waiting.** Both Kafka clients wait 5 ms by default to fill a batch, and a faster bridge
  cannot shorten that. With `linger.ms=0` p99 fell by 41 % at 500 requests/s and by 58 % at 2000 requests/s.
- **Part of the produce gain is design, not language.** Java creates one Kafka producer per HTTP connection, Rust
  shares one. With `bridge.producer.mode=per-connection`, which copies the Java design, CPU per request still falls
  by 62 % to 67 %, and maximum throughput is 2.2 times that of Java instead of 3.0 times.
- **Consume spends its time on data.** Each poll returns about 100 records of 1 KB as JSON, and the work per record
  dominates. That is why this gain is smaller.

## Load

Median of 3 runs, with the lowest and highest in brackets. No request failed. Each request carries one record of
about 1 KB, except in `produce-batch-200`, where it carries 50.

| Case | Bridge | Requests/s | CPU per request (µs) | p50 (ms) | p95 (ms) | p99 (ms) | Memory (MB) |
|---|---|---:|---:|---:|---:|---:|---:|
| `produce-500` | Java | 500 | 478 (460–520) | 5.9 | 6.7 | 8.0 (7.9–13.7) | 336 |
| | Rust | 500 | 132 (127–136) | 4.0 | 6.5 | 7.2 (7.2–8.1) | 81 |
| | Rust, per connection | 500 | 181 (164–182) | 5.6 | 6.1 | 6.8 (6.5–7.1) | 121 |
| `produce-2000` | Java | 1994 | 291 (258–466) | 5.8 | 8.0 | 17.6 (7.6–18.0) | 348 |
| | Rust | 2000 | 69 (69–72) | 3.9 | 6.5 | 7.6 (7.4–8.0) | 81 |
| | Rust, per connection | 1998 | 107 (102–121) | 5.5 | 6.0 | 7.4 (6.6–7.9) | 121 |
| `produce-batch-200` | Java | 200 | 2335 (2287–8576) | 7.8 | 9.4 | 30.5 (12.8–2766.3) | 435 |
| | Rust | 200 | 697 (678–732) | 6.9 | 8.4 | 21.2 (9.5–633.6) | 91 |
| | Rust, per connection | 200 | 807 (788–873) | 7.0 | 8.1 | 44.6 (8.9–64.2) | 124 |
| `produce-max` | Java | 8622 | 201 (191–580) | 23.1 | 30.5 | 39.0 (35.8–156.7) | 457 |
| | Rust | 25924 | 25 (24–82) | 6.7 | 14.9 | 23.6 (22.2–105.0) | 91 |
| | Rust, per connection | 19184 | 67 (66–195) | 8.4 | 19.4 | 30.0 (28.9–105.5) | 158 |
| `consume-paced` | Java | 97 | 2102 (1992–2164) | 4.7 | 14.9 | 19.9 (18.7–23.4) | 441 |
| | Rust | 98 | 1124 (1113–1178) | 2.7 | 5.6 | 8.9 (7.5–11.0) | 133 |
| | Rust, per connection | 98 | 1148 (1101–1208) | 2.7 | 5.2 | 10.8 (6.7–11.2) | 166 |
| `consume-max` | Java | 2426 | 566 (552–1421) | 3.7 | 6.3 | 8.6 (8.0–32.4) | 442 |
| | Rust | 6369 | 301 (297–876) | 1.2 | 3.0 | 7.0 (6.9–31.0) | 186 |
| | Rust, per connection | 6404 | 301 (298–585) | 1.2 | 3.0 | 7.7 (7.2–15.1) | 214 |

The highest values in brackets come mostly from the first of the three runs, which started while the host was still
slow (its speed check took about 800 ms instead of 555).

Change of plain Rust against Java:

| Case | CPU per request | Memory | p95 | p99 | Requests/s |
|---|---:|---:|---:|---:|---:|
| `produce-500` | −72 % | −76 % | −4 % | −10 % | same |
| `produce-2000` | −76 % | −77 % | −19 % | −57 % | same |
| `produce-batch-200` | −70 % | −79 % | −10 % | −31 % | same |
| `produce-max` | −88 % | −80 % | −51 % | −40 % | +201 % |
| `consume-paced` | −47 % | −70 % | −63 % | −55 % | same |
| `consume-max` | −47 % | −58 % | −51 % | −18 % | +163 % |
| `produce-500`, `linger.ms=0` | −63 % | −73 % | −24 % | −41 % | same |
| `produce-2000`, `linger.ms=0` | −76 % | −73 % | −58 % | −58 % | same |

How to read the maximum cases:

- The load is closed: each connection sends its next request after the last answer. The bridges therefore run at
  different rates, so their latencies and CPU per request are not compared at equal load. The fixed rates are.
- The Rust figure for `produce-max` is probably not its limit. The bridge used 0.67 of its 2 CPUs, while k6 used 1.4
  to 1.8 of its own 2.
- In `consume-max` the Rust bridge used 1.91 of its 2 CPUs and Java 1.39.

## JVM settings

The Java image sets no heap or collector options. Within the container limits the JVM chose the serial collector and
a heap of 256 MB. Because that might be unfair to Java, all cases were also run with
`-XX:+UseG1GC -XX:MaxRAMPercentage=50`. It did not help: memory rose to between 416 and 563 MB, CPU per request was
about the same for produce and higher for `consume-max` (826 µs), where throughput fell to 2013 requests/s. Other
settings, such as a smaller heap to save memory, were not tried.

## Footprint

| | Java | Rust | Change |
|---|---:|---:|---:|
| Image, unpacked (arm64) | 465 MB | 90.0 MB | −81 % |
| Image, compressed | 196 MB | 29.8 MB | −85 % |
| Start until `/ready` answers, median of 7 | 1.51 s | 0.20 s | −87 % |
| Memory when idle after start | 120 MB | 4.0 MB | −97 % |

The Rust image grew from 56.9 MB on 11 December, mostly through the Kerberos libraries (`cyrus-sasl`, `krb5`) and
`kinit`, which GSSAPI needs.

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
- In one run of the `linger.ms=0` series the Java bridge answered no request for 30 s. That repeat was run again for
  all three bridges.

### Stability

The laptop gets slower after minutes of uninterrupted load, for both bridges and for k6. Right after such a phase
Java fell to 1521 polls per second and Rust to 3546; after a pause of 60 s they were back at 2484 and 6193. The
cause is probably how macOS schedules the virtual machine on its fast and slow cores, which was not proven.

On 11 December two series ran without these pauses. One, at night, gave the same picture as with pauses. The other,
in the daytime, had Rust need 6 % more CPU per request than Java in `consume-max`, directly after `produce-max`, in which
Rust had put far more load on the machine than Java. Both are kept in `bench/results/load-repeat.json` and
`bench/results/load-norest.json`. The runner now rests 60 s before each case by default, and the series above used
that.

## Reproduce

```sh
bench/all.sh        # more than three hours; leave the machine alone meanwhile
bench/report.py     # prints the tables from bench/results/*.json
```
