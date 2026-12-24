# kafka

纯 Lin（`[pure]`）Apache Kafka 线协议编解码、RecordBatch v2（CRC32C 硬件加速）与生产者/消费者客户端库。

## 特性

- **零 FFI、全文件 `<= 600L`**（按语义拆分为 `wire` / `wire_reader` / `record_batch` / `record_codec` / `protocol` / `metadata_codec` / `topics_codec` / `fetch_codec` / `client` / `producer` / `consumer` / `errors` / `transport`）。
- **结构化错误（`0.3.0`）**：全部公开可失败 API 统一返回 `! KafkaError`（含 `KafkaErrorKind`、`KafkaErrorCode`、`Eq` / `ToString`），零裸 `! String` 导出；TLS 1.3 传输层已适配 `lin-community/tls >= 0.3.6` `*Typed` API。
- **硬件加速**：`Lin 0.21.0` 下 CRC32C 自动走 `core.cpu.Crc32cSlice`（实测 `14.41×` / `769.5 MB/s`）。

## 安装与验证

```bash
lin add lin-community/kafka
lin fmt --check . && lin check --deny-warnings . && lin test --no-cache -v .
```

## 许可证

Apache-2.0，详见 [LICENSE](LICENSE)。
