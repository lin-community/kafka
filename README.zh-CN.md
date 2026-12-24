# kafka

纯 Lin（`[pure]`）Apache Kafka 线协议编解码、RecordBatch v2（CRC32C 硬件加速）与生产者/消费者客户端库。

## 特性

- **零 FFI、全文件 `<= 540L`**（按语义拆分为 `wire` / `wire_reader` / `record_batch` / `record_codec` / `protocol` / `metadata_codec` / `topics_codec` / `fetch_codec` / `client` / `producer` / `consumer`）。
- **硬件加速**：`Lin 0.21.0` 下 CRC32C 自动走 `core.cpu.Crc32cSlice`（实测 `14.41×` / `769.5 MB/s`）。

## 安装与验证

```bash
lin add lin-community/kafka
lin fmt --check . && lin check --deny-warnings . && lin test --no-cache -v .
```

## 许可证

Apache-2.0，详见 [LICENSE](LICENSE)。
