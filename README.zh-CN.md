[English](README.md) | 简体中文

# kafka

面向 [Lin](https://github.com/linlang-dev/lin) 编程语言的纯 Lin Apache Kafka 二进制线协议客户端。

## 环境要求

- Lin `>= 0.22.0`
- 纯 Lin 依赖：`"lin-community/tls" = ">=0.5.0"`、`"lin-community/gzip" = ">=0.3.1"`、`smart_socket = { pkg = "lin-community/smart-socket", version = "^0.2.3" }`

## 核心特性

- **`smart-socket ^0.2.3` 高性能传输适配器**（`src/smart_transport.lin`，`@file:When(BuildTarget.HAS_NET)`）：
  - `KafkaProtocol(maxFrameBytes)` 实现 `smart_socket.Protocol[KafkaFrame]`，基于 `ReadBuffer` 零拷贝探测 4 字节大端帧头并在分配前拦截负长度/超限帧。
  - 提供基于 `SharedBytes` 的零拷贝单帧/批量编码与多会话扇出广播（`EncodeKafkaSharedFrame`、`EncodeKafkaSharedBatch`、`WriteKafkaShared`、`BroadcastKafkaShared`）。
  - 内置空闲心跳插件（`KafkaHeartbeatPlugin`）、有界背压配置（`SmartTransportOptions`）、TLS 1.3 `CustomTransport` 钩子（`WrapTlsCustomTransport`、`WithKafkaTlsServer`）及 `SmartKafkaServer` / `SmartKafkaClient`。

- **100% 纯 Lin（`[pure]`）**：完全基于 Lin 标准库与纯 Lin `lin-community/tls`（TLS 1.3）、`lin-community/gzip`（RecordBatch v2 gzip 压缩）构建，无需 C / `librdkafka` FFI。
- **SASL 认证（`PLAIN`、`SCRAM-SHA-256`、`SCRAM-SHA-512`）**：
  - 支持 `SaslHandshake`（API 17，v0–v1）与 `SaslAuthenticate`（API 36，v0–v1）线协议编解码。
  - 内置 RFC 4616 `PLAIN` 编码（`EncodeSaslPlainBytes`）、RFC 5802 / RFC 7677 `ScramClient`（`ScramHi` PBKDF2-HMAC-SHA256/SHA512 与恒定时间服务端签名校验）及在线 `KafkaClient.AuthenticateSasl(SaslConfig)`。
- **多 Broker Leader 路由（`ClusterRouter`）**：
  - 从 `MetadataResponse` 构建 `BrokerEndpoint` 列表与 `(topic, partition) -> leader` 路由表，提供 `BrokerById`、`ControllerId`、`PartitionsForTopic`、`LeaderFor`、按 Leader 批量分组的 `GroupByLeader` 与 `InvalidatePartition`。
- **消费者组再均衡状态机（`ConsumerGroupStateMachine`）**：
  - 支持 `JoinGroup`（API 11，v2）、`Heartbeat`（API 12，v1）、`LeaveGroup`（API 13，v1）、`SyncGroup`（API 14，v1）及 `ConsumerProtocolMetadata`/`ConsumerProtocolAssignment` 编解码。
  - 内置 `Range`（`AssignRange`）与 `RoundRobin`（`AssignRoundRobin`）分区分配器，完整实现 `Unjoined -> CoordinatorFound -> Joined -> Synced -> RebalanceNeeded -> Left` 状态流转与在线 `KafkaClient.{JoinGroup,SyncGroup,Heartbeat,LeaveGroup}` RPC。
- **RecordBatch v2 Gzip 压缩**：
  - `RecordBatch.WithCompression(COMPRESSION_GZIP)` 支持压缩/解压 RecordBatch v2 负载，在压缩字节上执行 CRC32C 校验，并强制 `maxFrameBytes` 防解压炸弹上限。
- **目标无关二进制协议与 RecordBatch v2 编解码**：
  - 支持定长帧头、`RequestHeader` v1/v2（KIP-482）、`ResponseHeader` v0/v1（兼容 KIP-511 `ApiVersions` v0）。
  - 提供大端原语、无符号 varint、防溢出 ZigZag `VARINT`/`VARLONG`、nullable/compact 字符串与数组、KIP-482 `TAG_BUFFER`。
  - 纯 Lin **CRC32C（Castagnoli，反射多项式 `0x82F63B78`）**，通过 RFC 3720 / iSCSI 附录 B.4 全部测试向量（`"123456789" -> 0xE3069283`）。
  - 完整 **RecordBatch v2（`magic = 2`）** 编解码器，支持多批次解码及截断尾批安全处理。
  - **零分配热路径编解码**：新增 `FrameKafkaPacketInto`、`UnframeKafkaSpan`、`WireWriter.Reset` / `WriteRawSlice`、`Crc32cSlice` / `Crc32cUpdateSlice` 与 `DecodeRecordBatchSpansInto`（`RecordBatchHeader` + `RecordSpan`），在保留完整 CRC32C 与记录头边界校验的前提下实现 `0 B/op`、`0 allocs/op` 编解码。
  - 规范化 `KafkaErrorCode` 枚举（`IsOk()`、`IsRetriable()`、`Name()`）。
- **已支持 Kafka 协议 API**：
  - `ApiVersions`（v0–v3，自动兼容 v3 -> v0 回退）
  - `Metadata`（v1、v4 及 flexible v9）
  - `CreateTopics`（v0、v3）与 `DeleteTopics`（v0、v3）
  - `Produce`（v3–v7）、`Fetch`（v4–v11，含控制批过滤）与 `ListOffsets`（v1–v5）
  - 消费者组：`FindCoordinator`（v0–v2）、`JoinGroup`（v2）、`SyncGroup`（v1）、`Heartbeat`（v1）、`LeaveGroup`（v1）、`OffsetCommit`（v2–v7）、`OffsetFetch`（v1–v5）
  - SASL：`SaslHandshake`（v0–v1）、`SaslAuthenticate`（v0–v1）
- **明文 TCP 与纯 Lin TLS 1.3 传输**：
  - 通过 `KafkaConfig.tlsEnabled` 启用 RFC 8446 TLS 1.3，默认校验服务端证书链与主机名（支持 `serverName` 与自定义 `rootCaPem`）。
  - 任何 TLS 握手或证书校验失败均直接返回错误，绝不静默降级为明文。
- **高层客户端（`BuildTarget.HAS_NET`）**：
  - `KafkaClient`（`Connect`、`AuthenticateSasl`、`ApiVersions`、`Metadata`、`CreateTopic`、`DeleteTopic`、`ListOffsets`、`EarliestOffset`、`LatestOffset`、`Produce`、`ProduceBatch`、`Fetch`、`FindCoordinator`、`JoinGroup`、`SyncGroup`、`Heartbeat`、`LeaveGroup`、`CommitOffset`、`FetchOffset`、`Close`）
  - `Producer`（`Connect`、`Send`、`SendString`、`SendTo`、`SendBatch`、`Close`）与 `Consumer`（`Connect`、`Seek`、`SeekToBeginning`、`SeekToEnd`、`SeekToCommitted`、`Poll`、`Commit`、`Position`、`Close`）

## 安装

```toml
[dependencies]
"lin-community/kafka" = "0.3.4"
```

```bash
lin fetch
```

## 快速开始

```lin
import kafka

fun Run() -> Unit ! kafka.KafkaError {
	var client = try kafka.KafkaClient.Connect("127.0.0.1:9092")
	defer { client.Close() }

	// 可选 SASL 认证：
	// try client.AuthenticateSasl(kafka.SaslConfig.ScramSha256("user", "pass"))

	let apis = try client.ApiVersions()
	Println("Broker advertises " + apis.apiKeys.Len().ToString() + " APIs")
	_ = try client.CreateTopic("orders", 1 as I32, 1 as I16)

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

	let fetched = try client.Fetch("orders", 0 as I32, 0, 1048576 as I32)
	var i: I64 = 0
	for i < fetched.records.Len() {
		let rec = fetched.records[i]
		if let .Some(v) = rec.ValueString() {
			Println("offset=" + rec.offset.ToString() + " value=" + v)
		}
		i += 1
	}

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

### Producer 与 Consumer 助手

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

## 性能基准（Benchmarks）

在 Apple M6（`aarch64-macos`，Lin `0.22.0-rc.1`）下使用 `lin bench . --samples 5 --time 200ms` 实测，对比 `0.3.3` 基线与 `0.3.4`（无 GC pin 大端读取、单遍 `KafkaProtocol.decode`、内联 `< 0x80` ZigZag 快路径与零分配 `*Into` / span 编解码）：

| 基准项 | `0.3.3` 中位数 | `0.3.4` 中位数 | `0.3.4` 吞吐 | `0.3.4` 分配 | 加速比 |
| --- | ---: | ---: | ---: | ---: | ---: |
| `BenchKafkaCrc32c64KB` | `7.1 us` | `5.3 us` | `11.62 GB/s` | `0 B / 0` | `1.34×` |
| `BenchKafkaWireRoundTrip64KB` | `17.4 us` | `9.2 us` | `6.66 GB/s` | `256.2 KB / 8` | `1.89×` |
| `BenchKafkaWireRoundTripInto64KB`（零分配） | `17.4 us`* | `751.2 ns` | `81.25 GB/s` | `0 B / 0` | `23.16×` |
| `BenchKafkaRecordBatchEncodeDecode64` | `114.3 us` | `86.5 us` | `52.1 MB/s` | `28.8 KB / 579` | `1.32×` |
| `BenchKafkaRecordBatchEncodeIntoDecodeSpans64`（零分配） | `114.3 us`* | `20.7 us` | `218.0 MB/s` | `0 B / 0` | `5.52×` |
| `BenchKafkaProduceSendRecv64KB` | `5.3 us` | `4.6 us` | `13.41 GB/s` | `65.4 KB / 9` | `1.15×` |
| `BenchSmartKafkaReadBufferDecodeAndSharedBytes/readbuffer_decode` | `414.9 ns` | `348.2 ns` | `156.1 MB/s` | `113 B / 2` | `1.19×` |
| `BenchSmartKafkaReadBufferDecodeAndSharedBytes/shared_bytes_encode` | `381.3 ns` | `325.2 ns` | `155.4 MB/s` | `128 B / 3` | `1.17×` |

*\*与 `0.3.3` 同负载 / 同 64 条记录批次的分配式往返基线对比。*

## 测试与验证

默认单元测试与进程内回环 Mock Broker 测试可完全离线运行：

```bash
lin fmt --check . && lin check --deny-warnings . && lin test --no-cache -v .
```

如需对真实 Kafka / Redpanda 节点执行集成测试，可设置环境变量 `LIN_KAFKA_TEST_ADDR`：

```bash
LIN_KAFKA_TEST_ADDR=127.0.0.1:19092 lin test --no-cache -v
```

## 错误处理与帧大小上限

- **结构化错误（`KafkaError` + `KafkaErrorKind`）**：全部公开可失败 API 统一返回 `! KafkaError`（含 `InvalidInput`、`InvalidConfig`、`Protocol`、`LimitExceeded`、`Timeout`、`Io`、`Closed`、`Internal`，实现 `Eq` 与 `ToString`），零裸 `! String` 导出。`ErrorCode()` 返回 `?KafkaErrorCode`。
- **帧大小限制**：`DEFAULT_MAX_FRAME_BYTES` 为 `104857600` 字节（100 MiB），可通过 `KafkaConfig.maxFrameBytes` 配置。发送前校验帧长度与实际边界，接收前拦截超大帧，gzip 解压同样受此上限保护。
- **TLS 1.3（`tls >= 0.5.0`）**：复用 `tls` `*Typed` API，将 `tls.TlsErrorKind` 直接映射为 `KafkaErrorKind`。

## 已知限制（Known Limitations）

- **压缩算法**：已实现 `NONE` 与 `GZIP`（`COMPRESSION_GZIP`）；`SNAPPY`、`LZ4`、`ZSTD` 仅定义常量，尚未实现编解码。
- **多 Broker 建连**：`ClusterRouter` 负责解析 `(topic, partition) -> leader` 并按 Leader 分组批量请求；单个 `KafkaClient` 实例维护一条 TCP 或 TLS 1.3 连接，跨节点请求需由上层按路由表建连。
- **超时控制**：`connectTimeoutMs` 控制建连超时，`readTimeoutMs` 与 `writeTimeoutMs` 控制读写截止时间（TLS 连接在握手阶段捕获）。

## 许可证

基于 [Apache License, Version 2.0](LICENSE) 开源。
