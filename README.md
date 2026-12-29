English | [简体中文](README.zh-CN.md)

# kafka

Pure-Lin Apache Kafka binary wire protocol client for the [Lin](https://github.com/linlang-dev/lin) programming language.

## Requirements

- Lin `>= 0.22.0`
- Pure-Lin dependencies: `"lin-community/tls" = ">=0.5.0"`, `"lin-community/gzip" = ">=0.3.1"`, `smart_socket = { pkg = "lin-community/smart-socket", version = "^0.2.3" }`

## Features

- **`smart-socket ^0.2.3` High-Performance Transport Adapter** (`src/smart_transport.lin`, `@file:When(BuildTarget.HAS_NET)`):
  - `KafkaProtocol(maxFrameBytes)` implementing `smart_socket.Protocol[KafkaFrame]` with zero-copy `ReadBuffer` length-field probing and fail-fast negative/oversize frame rejection.
  - Zero-copy `SharedBytes` frame/batch publishing and multi-session fan-out (`EncodeKafkaSharedFrame`, `EncodeKafkaSharedBatch`, `WriteKafkaShared`, `BroadcastKafkaShared`).
  - Idle heartbeat (`KafkaHeartbeatPlugin`), bounded backpressure options (`SmartTransportOptions`), TLS 1.3 `CustomTransport` hooks (`WrapTlsCustomTransport`, `WithKafkaTlsServer`), and loopback-ready `SmartKafkaServer` / `SmartKafkaClient`.

- **100% Pure Lin (`[pure]`)**: Built strictly on Lin's standard library plus pure-Lin `lin-community/tls` (TLS 1.3) and `lin-community/gzip` (RecordBatch v2 gzip compression). No C / `librdkafka` FFI required.
- **SASL Authentication (`PLAIN`, `SCRAM-SHA-256`, `SCRAM-SHA-512`)**:
  - Wire codecs for `SaslHandshake` (API 17, v0–v1) and `SaslAuthenticate` (API 36, v0–v1).
  - RFC 4616 `PLAIN` payload encoder (`EncodeSaslPlainBytes`) + RFC 5802 / RFC 7677 `ScramClient` (`ScramHi` PBKDF2-HMAC-SHA256/SHA512 + constant-time server signature verification) + live `KafkaClient.AuthenticateSasl(SaslConfig)`.
- **Multi-Broker Leader Routing (`ClusterRouter`)**:
  - Populates `BrokerEndpoint` entries and `(topic, partition) -> leader` routing tables from `MetadataResponse`, with `BrokerById`, `ControllerId`, `PartitionsForTopic`, `LeaderFor`, `GroupByLeader` multi-broker request batching, and `InvalidatePartition`.
- **Consumer Group Rebalance State Machine (`ConsumerGroupStateMachine`)**:
  - Wire codecs for `JoinGroup` (API 11, v2), `Heartbeat` (API 12, v1), `LeaveGroup` (API 13, v1), `SyncGroup` (API 14, v1), and `ConsumerProtocolMetadata`/`ConsumerProtocolAssignment`.
  - Built-in `Range` (`AssignRange`) and `RoundRobin` (`AssignRoundRobin`) partition assignors (`AssignorStrategy`) + full `ConsumerGroupState` transitions (`Unjoined -> CoordinatorFound -> Joined -> Synced -> RebalanceNeeded -> Left`) + live `KafkaClient.{JoinGroup,SyncGroup,Heartbeat,LeaveGroup}` RPCs.
- **RecordBatch v2 Gzip Compression**:
  - `RecordBatch.WithCompression(COMPRESSION_GZIP)` compresses/decompresses RecordBatch v2 payloads with CRC32C verification over compressed bytes and strict decompression-bomb output limits (`maxFrameBytes`).
- **Target-Independent Binary Wire Protocol & RecordBatch v2 Codec**:
  - Length-prefixed request/response framing, `RequestHeader` v1/v2 (KIP-482), `ResponseHeader` v0/v1 (including KIP-511 `ApiVersions` v0 response header handling).
  - Big-endian binary primitives, unsigned base-128 varint, overflow-free ZigZag `VARINT` / `VARLONG`, nullable & compact strings/bytes/arrays, and KIP-482 `TAG_BUFFER` tagged fields.
  - Pure-Lin **CRC32C (Castagnoli, reflected polynomial `0x82F63B78`)** verified against all RFC 3720 / iSCSI Appendix B.4 test vectors (`"123456789" -> 0xE3069283`).
  - Full **RecordBatch v2 (`magic = 2`)** encoder & decoder with automatic `batchLength` / CRC32C generation, integrity verification, per-record keys/values/headers/offsets/timestamps, multi-batch decoding, and graceful handling of `max_bytes`-truncated trailing batches.
  - **Zero-Allocation Hot-Path Codecs**: `FrameKafkaPacketInto`, `UnframeKafkaSpan`, `WireWriter.Reset` / `WriteRawSlice`, `Crc32cSlice` / `Crc32cUpdateSlice`, and `DecodeRecordBatchSpansInto` (`RecordBatchHeader` + `RecordSpan`) for `0 B/op`, `0 allocs/op` framing and RecordBatch v2 scanning with full CRC32C and header-boundary validation.
  - Canonical `KafkaErrorCode` enum (`None`, `UnknownTopicOrPartition`, `NotLeaderOrFollower`, `TopicAlreadyExists`, `CoordinatorLoadInProgress`, `UnsupportedVersion`, etc.) with `IsOk()`, `IsRetriable()`, and `Name()`.
- **Apache Kafka Protocol APIs**:
  - `ApiVersions` (v0–v3, with automatic KIP-511 v3 -> v0 fallback)
  - `Metadata` (v1, v4, and flexible v9)
  - `CreateTopics` (v0, v3) & `DeleteTopics` (v0, v3)
  - `Produce` (v3–v7 with RecordBatch v2, acks, timeout, baseOffset response)
  - `Fetch` (v4–v11 with RecordBatch v2 decoding & control-batch filtering)
  - `ListOffsets` (v1–v5: `OFFSET_EARLIEST = -2`, `OFFSET_LATEST = -1`, or timestamp)
  - Consumer group APIs: `FindCoordinator` (v0–v2), `JoinGroup` (v2), `SyncGroup` (v1), `Heartbeat` (v1), `LeaveGroup` (v1), `OffsetCommit` (v2–v7), `OffsetFetch` (v1–v5)
  - SASL APIs: `SaslHandshake` (v0–v1), `SaslAuthenticate` (v0–v1)
- **Plaintext TCP and Pure-Lin TLS 1.3 Transport (`Plain | Tls`)**:
  - `KafkaConfig.tlsEnabled` enables RFC 8446 TLS 1.3 over the same buffered protocol pipeline.
  - Server certificate chain and hostname verification are enabled by default (`serverName` overrides the verified name; empty uses `host`).
  - `rootCaPem` supplies a custom PEM root CA bundle (private deployments / loopback tests); empty uses system roots.
  - Any TLS handshake or verification failure returns an error — the client never silently downgrades to plaintext.
- **High-Level `std.net` Client (`BuildTarget.HAS_NET`)**:
  - `KafkaClient` (`Connect`, `AuthenticateSasl`, `ApiVersions`, `Metadata`, `MetadataVersion`, `CreateTopic`, `DeleteTopic`, `ListOffsets`, `EarliestOffset`, `LatestOffset`, `Produce`, `ProduceBatch`, `Fetch`, `FindCoordinator`, `JoinGroup`, `SyncGroup`, `Heartbeat`, `LeaveGroup`, `CommitOffset`, `FetchOffset`, `Close`)
  - `Producer` (`Connect`, `Send`, `SendString`, `SendTo`, `SendBatch`, `Close`)
  - `Consumer` (`Connect`, `Seek`, `SeekToBeginning`, `SeekToEnd`, `SeekToCommitted`, `Poll`, `Commit`, `Position`, `Close`)

## Installation

```toml
[dependencies]
"lin-community/kafka" = "0.3.4"
```

```bash
lin fetch
```

## Quick Start

```lin
import kafka

fun Run() -> Unit ! kafka.KafkaError {
	var client = try kafka.KafkaClient.Connect("127.0.0.1:9092")
	defer { client.Close() }

	// Optional SASL authentication:
	// try client.AuthenticateSasl(kafka.SaslConfig.ScramSha256("user", "pass"))

	// Inspect broker APIs & create a topic
	let apis = try client.ApiVersions()
	Println("Broker advertises " + apis.apiKeys.Len().ToString() + " APIs")
	_ = try client.CreateTopic("orders", 1 as I32, 1 as I16)

	// Produce a record with key and headers (RecordBatch v2 + CRC32C)
	let headers: List[kafka.RecordHeader] = [
		kafka.RecordHeader.FromString("trace-id", "tr-001"),
		kafka.RecordHeader.FromString("source", "lin"),
	]
	let produced = try client.Produce(
		"orders",
		0 as I32,
		.Some(kafka.StringToBytes("order-42")),
		.Some(kafka.StringToBytes("{\"total\":99}")),
		headers,
	)
	Println("Produced at offset " + produced.baseOffset.ToString())

	// Fetch records and inspect keys, values, and headers
	let fetched = try client.Fetch("orders", 0 as I32, 0, 1048576 as I32)
	var i: I64 = 0
	for i < fetched.records.Len() {
		let rec = fetched.records[i]
		if let .Some(v) = rec.ValueString() {
			Println("offset=" + rec.offset.ToString() + " value=" + v)
		}
		i += 1
	}

	// Commit and fetch consumer group offsets
	try client.CommitOffset("orders-group", "orders", 0 as I32, produced.baseOffset + 1, .Some("v1"))
	let committed = try client.FetchOffset("orders-group", "orders", 0 as I32)
	Println("Committed offset: " + committed.committedOffset.ToString())
	.Ok(.())
}

pub fun Main() -> I64 {
	match Run() {
		.Ok(_) => 0
		.Err(e) => {
			Println(e.ToString())
			1
		}
	}
}
```

### Producer & Consumer Helpers

```lin
import kafka

fun StreamExample() -> Unit ! kafka.KafkaError {
	var producer = try kafka.Producer.Connect("127.0.0.1:9092", "events")
	defer { producer.Close() }
	_ = try producer.SendString(0 as I32, "user-1", "signed_in")

	var consumer = try kafka.Consumer.Connect("127.0.0.1:9092", "analytics-group", "events", 0 as I32)
	defer { consumer.Close() }
	_ = try consumer.SeekToCommitted()

	let records = try consumer.Poll()
	if records.Len() > 0 {
		try consumer.Commit()
	}
	.Ok(.())
}
```

## Benchmarks

Measured with `lin bench . --samples 5 --time 200ms` on Apple M6 (`aarch64-macos`, Lin `0.22.0-rc.1`), comparing `0.3.3` baseline against `0.3.4` (zero-pin big-endian wire reads, single-pass `KafkaProtocol.decode`, inlined `< 0x80` ZigZag fast paths, and zero-alloc `*Into` / span codecs):

| Benchmark | `0.3.3` Median | `0.3.4` Median | Throughput (`0.3.4`) | Allocs (`0.3.4`) | Speedup |
| --- | ---: | ---: | ---: | ---: | ---: |
| `BenchKafkaCrc32c64KB` | `7.1 us` | `5.3 us` | `11.62 GB/s` | `0 B / 0` | `1.34×` |
| `BenchKafkaWireRoundTrip64KB` | `17.4 us` | `9.2 us` | `6.66 GB/s` | `256.2 KB / 8` | `1.89×` |
| `BenchKafkaWireRoundTripInto64KB` (zero-alloc) | `17.4 us`* | `751.2 ns` | `81.25 GB/s` | `0 B / 0` | `23.16×` |
| `BenchKafkaRecordBatchEncodeDecode64` | `114.3 us` | `86.5 us` | `52.1 MB/s` | `28.8 KB / 579` | `1.32×` |
| `BenchKafkaRecordBatchEncodeIntoDecodeSpans64` (zero-alloc) | `114.3 us`* | `20.7 us` | `218.0 MB/s` | `0 B / 0` | `5.52×` |
| `BenchKafkaProduceSendRecv64KB` | `5.3 us` | `4.6 us` | `13.41 GB/s` | `65.4 KB / 9` | `1.15×` |
| `BenchSmartKafkaReadBufferDecodeAndSharedBytes/readbuffer_decode` | `414.9 ns` | `348.2 ns` | `156.1 MB/s` | `113 B / 2` | `1.19×` |
| `BenchSmartKafkaReadBufferDecodeAndSharedBytes/shared_bytes_encode` | `381.3 ns` | `325.2 ns` | `155.4 MB/s` | `128 B / 3` | `1.17×` |

*\*Compared against the `0.3.3` allocating round-trip baseline over the identical payload / 64-record batch.*

## Testing

Default unit and in-process loopback mock broker tests run completely offline:

```bash
lin test --no-cache
```

To also run the live integration test suite against a real Kafka / Redpanda broker:

```bash
docker run -d --name redpanda-test -p 19092:19092 redpandadata/redpanda:latest \
  redpanda start --smp 1 --memory 512M --overprovisioned --node-id 0 --mode dev-container \
  --kafka-addr internal://0.0.0.0:9092,external://0.0.0.0:19092 \
  --advertise-kafka-addr internal://127.0.0.1:9092,external://127.0.0.1:19092

LIN_KAFKA_TEST_ADDR=127.0.0.1:19092 lin test --no-cache -v

docker rm -f redpanda-test
```

## Error Handling & Frame Size Limits

- **Structured errors (`KafkaError` + `KafkaErrorKind`)**: All public fallible APIs return `! KafkaError` with zero bare `! String` exports. `KafkaError` carries `kind: KafkaErrorKind` (`InvalidInput`, `InvalidConfig`, `Protocol`, `LimitExceeded`, `Timeout`, `Io`, `Closed`, `Internal`; implements `Eq` and `ToString`), `code: KafkaErrorCode`, `message: String`, and `isProtocolError: Bool`. `ErrorCode()` returns `?KafkaErrorCode` — `.None` when the code is success/absent, `.Some(code)` for broker protocol errors and unknown server codes (`KafkaErrorCode.Unknown(code)`).
- **Compatibility `*WithError` / `*WithMaxFrameBytes` helpers**: Existing `*WithError` and `*WithMaxFrameBytes` exports remain available and delegate directly to the primary `! KafkaError` APIs.
- **TLS 1.3 (`tls >= 0.5.0`)**: Uses `tls` `*Typed` APIs (`HandshakeTyped`, `AddRootCaPemTyped`, `ReadTyped`, `WriteAllTyped`), mapping `tls.TlsErrorKind` directly into `KafkaErrorKind`.
- **Frame size limit**: `DEFAULT_MAX_FRAME_BYTES` is `104857600` bytes (100 MiB, matching Kafka's default `socket.request.max.bytes`). `KafkaConfig.maxFrameBytes` configures the limit per client (`WithMaxFrameBytes(...)`; `0` falls back to the default). Outgoing frames are validated before writing, incoming frames are rejected before slicing/allocating payload bytes, and gzip RecordBatch decompression enforces the same strict output limit.

## Known Limitations

- **Compression codecs**: `NONE` and `GZIP` (`COMPRESSION_GZIP`) are implemented; `SNAPPY`, `LZ4`, and `ZSTD` constants are defined but not yet implemented.
- **Manual multi-broker dialing**: `ClusterRouter` resolves `(topic, partition) -> leader` endpoints and batches requests per leader, while each `KafkaClient` instance holds one TCP or TLS 1.3 connection.
- **Connect timeout**: `KafkaConfig.connectTimeoutMs` configures the `std.net.TcpStream.ConnectWith` connect phase; `readTimeoutMs` and `writeTimeoutMs` configure socket read and write deadlines (TLS streams capture them during the handshake).

## License

Licensed under the [Apache License, Version 2.0](LICENSE).
