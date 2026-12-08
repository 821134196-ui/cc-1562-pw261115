# 本地 RPC 批代理

`rpcbatch` 是一个纯标准库（asyncio）的本地批读取代理，放在上游 `read_batch(keys)` RPC 前面，负责合并、精确拆批和结果再分发。

## 语义

| 需求 | 实现 |
| --- | --- |
| 请求重叠时合并上游读取 | 按 key 共享航班；同 key 的并发调用只发一次上游。已起飞的航班仍可加入（`join in flight`）。 |
| 精确拆批 | 派发时对待发 key 去重，按上游 `max_batch_keys` / `max_batch_bytes` 取**能装下的最大键数**，重键跳过以保证批数最少；每个 key 至多送上游一次。 |
| 共享结果再分发 | 每个调用方只收到自己请求的 key，按自己的请求顺序，分成若干分段（`Chunk`）；`values` 与 `errors` 互斥，未覆盖的进 `missing`。 |
| 分段接收 | `stream=True` 返回 `ReadStream`，逐段 `async for` 消费。 |
| 期限后取已有部分 | `timeout=` 到期返回 `status="deadline_partial"`，只含已到达的 key；已到齐则是 `ok`。 |
| 缓冲区有上限 | 流式调用方按 `buffer_keys` 计预算；超限时该调用方被摘除（`status="overflow"`），**从不阻塞调度器或他人**。 |
| 慢调用方不拖累他人 | 投递全部 `put_nowait`，无阻塞等待；另见 overflow。 |
| 两人不同时间取消 | 取消只摘除该调用方；仅当某航班的全部 key 都无人需要时才取消上游。保留已收到的部分值，`on_cancel` 回调拿到冻结结果。 |
| 部分 key 失败 | 上游 `errors`/异常/缺键逐 key 下传（`lookup_failed`、`not_found`、`missing_from_upstream`、`upstream_error: ...`），永不整请求失败或挂起。 |
| 单 key 超上游字节上限 | 本地直接报 `key_exceeds_upstream_max_batch_bytes`，不发送。 |

## 使用

```python
proxy = BatchReadProxy(upstream, stream_buffer_keys=256)

# 一次性取回（可设期限）
result = await proxy.read(["k1", "k2"], timeout=0.05)
result.status, result.values, result.errors, result.missing

# 流式逐段消费
stream = await proxy.read(["k1", "k2"], stream=True, buffer_keys=8)
async for chunk in stream:
    ...

await proxy.aclose()
```

上游需提供 `max_batch_keys`、`max_batch_bytes` 和 `async read_batch(keys) -> BatchResponse`。

## 运行校验

```bash
python3 -m rpcbatch.replay -v      # 回放 6 个场景，打印每个调用方回传的键/值
python3 -m unittest discover tests -v
```

回放校验器不只比对状态码，而是比对**实际回传的键和值**：逐 key 核对值是否等于存储、分段内无外来/重复 key、`values+errors+missing` 恰好覆盖请求集合，并检查上游不变量（不超键数/字节上限、无重复读取）。

六个场景：`oversize-split`（需求超出上游上限）、`two-cancel-timings`（两人不同时机取消）、`partial-key-failures`（部分键失败）、`stalled-caller-isolated`（慢流式调用方隔离）、`deadline-partial`（期限取部分）、`byte-limit-split`（字节预算拆批 + 超宽键）。
