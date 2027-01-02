# rocketmq-grpc — RocketMQ 5.x gRPC（Proxy v2）模拟模块

## 定位与版本线

- 模拟 **RocketMQ 5.5.1 服务端线的 gRPC Proxy 协议（apache.rocketmq.v2.MessagingService）**，用于本地验证 RocketMQ 5.x Java gRPC 客户端（`org.apache.rocketmq:rocketmq-client-java`）的生产/消费链路。
- 官方客户端验证版本（仅测试作用域，不进入运行时）：
  - `org.apache.rocketmq:rocketmq-client-java:5.2.1`（内置 shaded gRPC/protobuf，依赖的协议定义为 `rocketmq-proto:2.1.2`，与本模块服务端协议一致）
- 与服务端协议定义一致：`org.apache.rocketmq:rocketmq-proto:2.1.2`；gRPC 运行库为 `io.grpc:grpc-*:1.84.1`、protobuf `4.36.2`（由 Spring Boot 4.2.1 BOM 统一管理）。
- `rocketmq-grpc` 与 `rocketmq-remoting` 是两个独立协议代际模块：本模块不启动 NameServer 或经典 Remoting Broker，只监听一个 gRPC 端口，客户端直接把该地址配置为 endpoints（如 `127.0.0.1:8082`）。
- 运行时依赖 `:core`、`rocketmq-proto`、gRPC（netty-shaded）与 protobuf；**不引入** `rocketmq-client-java`、`rocketmq-client`、`rocketmq-proxy` 等客户端/服务端实现 jar。
- 状态仅保存在内存，重启即丢失；不持久化、不做集群/主从/选主/故障转移。

## 配置项（`sim.plugins.rocketmq-grpc.*`）

| 配置 | 默认 | 说明 |
| --- | --- | --- |
| `enabled` | `true` | 打包即默认启用；`false` 时不监听端口、不出现于索引页/清单 |
| `port` | `8082` | gRPC 监听端口（客户端 endpoints 使用 `host:port`）。RocketMQ Proxy 默认 `8081`，本平台中 `8081` 已被 `xxl-job-3` 占用，因此默认改为 `8082`；如关闭 XXL-JOB 可改回 `8081` |
| `broker-name` | `broker-a` | 路由/分配中返回的 broker 名 |
| `queue-nums` | `4` | 每个自动创建 topic 的读/写队列数 |
| `max-messages-per-queue` | `10000` | 每队列消息上限；超过后发送返回 `TOO_MANY_REQUESTS`（42900） |
| `long-poll-timeout-ms` | `15000` | 服务端下发给 Push Consumer 并用于 `ReceiveMessage` 的默认长轮询时长（毫秒，范围 100..120000）；超时返回 `MESSAGE_NOT_FOUND` 并完成本次流 |
| `receive-batch-size` | `32` | 下发给 Push Consumer 的 `subscription.receive_batch_size`（实际单次返回不超过请求 `batch_size`） |
| `invisible-duration-ms` | `60000` | Push Consumer（`autoRenew=true`）投递消息时使用的默认不可见时长（毫秒）；Simple Consumer 使用请求里的 `invisible_duration` |
| `max-message-size` | `4194304` | 下发给生产者的 `publishing.max_body_size`（字节），同时用于发送体大小校验（上限 4 MiB） |

全局 `sim.port-offset` 会加到 `port`；`sim.advertised-host` 可强制路由中返回的主机名，否则沿用 `QueryRoute` 请求中的 endpoint 主机。

## 已实现协议与行为

### 服务与 RPC

监听 `apache.rocketmq.v2.MessagingService`。所有业务结果通过 proto `Status{code,message}` 返回，不使用 gRPC 传输错误表达业务失败。

| RPC | 支持情况 | 行为 |
| --- | --- | --- |
| `Telemetry`（双向流） | 支持 | 处理客户端 `TelemetryCommand.settings`：保存客户端上报的 Settings 并返回合并模拟器默认值后的 `TelemetryCommand{status=OK,settings=...}`；`thread_stack_trace`/`verify_message_result` 等客户端回报命令忽略。`onCompleted` 关闭响应流 | 
| `QueryRoute` | 支持 | 按请求中的 `topic.name` 自动创建/返回路由；返回 `queue-nums` 个 `MessageQueue`（id `0..N-1`、`permission=READ_WRITE`、broker id=0、broker endpoints 优先取 `sim.advertised-host`，否则取请求 `endpoints` 中的地址），`accept_message_types` 包含 `NORMAL/FIFO/DELAY/TRANSACTION/PRIORITY/LITE`（实际支持范围见下） |
| `QueryAssignment` | 支持 | 按 `topic` + `group` 返回该 topic 的每个可读队列（id `0..N-1`）作为一个 `Assignment`；Push Consumer 对每个队列分别发起 `ReceiveMessage` |
| `SendMessage` | 支持 | 单请求可包含同 topic 的多条消息（逐条返回 `entries`，混合结果返回 `MULTIPLE_RESULTS`）。支持 `NORMAL` 与 `DELAY`；`DELAY` 按 `system_properties.delivery_timestamp` 在到期前不可接收；消息体大小、空 body、属性 key 冲突、超队列上限等按 proto `Code` 返回明确错误；成功返回 `message_id`、`offset` |
| `ReceiveMessage`（服务端流） | 支持 | 弹出式（POP）消费：按 `group` 维护每个消息的可见期/ACK 状态；每队列按 `queue_offset` 顺序返回可用消息，直到 `batch_size` 或长轮询超时。成功时依次发送 `status=OK`、逐条 `message`、`delivery_timestamp` 并 `onCompleted`；无消息时发送 `status=MESSAGE_NOT_FOUND` 并完成。消息 `invisible_duration`：`auto_renew=false` 用请求值，`auto_renew=true` 用 `invisible-duration-ms` |
| `AckMessage` | 支持 | 按 `group`、`topic`、`message_id`、`receipt_handle` 确认；句柄不匹配/消息不存在返回 `INVALID_RECEIPT_HANDLE`；重复 ACK 幂等返回 OK；响应 `entries` 逐条给出结果 |
| `ChangeInvisibleDuration` | 支持 | 校验 receipt handle 后调整该 group 消息的不可见截止时间并返回新 receipt handle；`suspend` 仅作为 NAK/延迟重投递语义保留，不提供死信/重试队列 |
| `Heartbeat` | 支持 | 返回 `status=OK`（不维护真实 broker 心跳表） |
| `NotifyClientTermination` | 支持 | 返回 `status=OK`，清理该连接会话状态为无操作 |
| `PullMessage` / `UpdateOffset` / `GetOffset` / `QueryOffset` | 明确不支持 | 返回对应响应并带 `status.code=NOT_IMPLEMENTED`、`message` 说明仅支持 POP/Receive+Ack 路径 |
| `ForwardMessageToDeadLetterQueue` / `RecallMessage` / `EndTransaction` / `SyncLiteSubscription` | 明确不支持 | 返回 `status.code=NOT_IMPLEMENTED`，不修改任何消息状态 |
| 其他 RPC / 服务（如 `Admin`） | 不支持 | gRPC 默认返回 `UNIMPLEMENTED` |

### 消息类型与过滤

- 支持的消息类型：`NORMAL`、`DELAY`（`delivery_timestamp` 未设置或已过去时立即投递；未来时间则延迟到该时刻后可接收）。
- 明确拒绝的消息类型（`SendMessage` 顶层 `status.code=NOT_IMPLEMENTED`，不写入存储）：`FIFO`（含 `message_group` 的队列有序语义）、`TRANSACTION`（HalfMessage/事务回查/提交回滚）、`PRIORITY`、`LITE`。
- TAG 过滤：请求 `filter_expression.type=TAG` 时支持 `*`（或空）与 `A || B || ...` 精确 TAG 列表；不带 TAG 的消息只匹配 `*`。
- `filter_expression.type=SQL`（SQL92）与 ClassFilter：返回 `status.code=NOT_IMPLEMENTED`，不静默返回不匹配消息。
- 用户属性原样随消息返回；`message_id` 使用客户端在 `system_properties.message_id` 提交的值（缺省时生成 32 位十六进制），发送响应回传同一值；`offset` 为队列内单调递增的 `queue_offset`。

### 消费可见期与 ACK

- 每个 `(group, message_id)` 维护独立状态：`acked`、`invisibleUntil`、`deliveryAttempt`、`receiptHandle`；不同消费组互不影响（聚合同组语义，不做广播）。
- 同一队列按 `queue_offset` 顺序挑选可见且未 ACK 的消息；达到 `batch_size` 截断。无可用消息时等待新消息或长轮询超时，发送新消息时唤醒等待中的接收请求。
- 每次投递都会生成新的 receipt handle 并递增 `delivery_attempt`；ACK 必须携带当前 handle。模拟器不校验客户端 metadata（`x-mq-*`），也不做认证/ACL。
- 不实现服务端自动续期（auto-renew）：Push Consumer 默认不可见期由 `invisible-duration-ms` 控制；若消费耗时超过不可见期，同一队列的下一次轮询可能再次收到该消息（直到 ACK）。
- 不实现消费重试/DLQ、顺序消费、消费进度持久化；重启后全部消息、ACK/不可见状态和消费者组丢失。

### 队列、路由与 broker

- topic 在首次路由、发送或接收时自动创建，队列数为 `queue-nums`；发送请求携带的 `system_properties.queue_id` 必须在 `0..queue-nums-1`，否则 `BAD_REQUEST`。
- 路由中的 broker 始终是单个 master（id=0）；`broker.endpoints` 用客户端请求中的 endpoint 地址（端口为客户端连接到的端口），以便客户端继续连接同一个模拟器；`sim.advertised-host` 非空时覆盖主机名。
- 每个队列上限 `max-messages-per-queue`（含延迟未到期消息）；达到上限的发送条目返回 `TOO_MANY_REQUESTS`。
- gRPC 只使用普通 TCP 明文，不启用 TLS、认证或压缩协商；客户端与模拟器之间必须使用 `http://`/明文 endpoints。

## 明确不做 / 不支持

- 不模拟真实 RocketMQ Proxy 的 NameServer/Broker 内部结构、多 broker 路由、主从高可用、集群消费重平衡协调、广播消费独立位点。
- 不支持事务消息、FIFO/顺序消息、优先级消息、Lite 消息、延迟级别（gRPC 协议使用消息自身 `delivery_timestamp`，不实现经典 Remoting 的延迟级别）、批量事务、消费重试/DLQ、消息轨迹、加密、ACL/签名、TLS。
- 不支持 SQL92/ClassFilter 过滤（明确返回 `NOT_IMPLEMENTED`，不静默交付不匹配消息）；只实现 TAG `*`/`||` 过滤。
- 不支持 `PullMessage`、位点读写 RPC、`Admin` 服务、`RecallMessage`、`ForwardMessageToDeadLetterQueue`、`SyncLiteSubscription`。
- 不支持服务端自动续期、消费者组持久化、跨进程状态共享。

## 官方客户端回归测试

测试位于 `plugins/rocketmq-grpc/src/test/java/io/mwone/plugins/rocketmq/grpc/`。由于 `rocketmq-client-java` 是一个内置 shaded gRPC/protobuf 与 `apache.rocketmq.v2` 协议类的 fat jar，与服务端未 shaded 的 `rocketmq-proto` 在同一 JVM 中会冲突，因此测试使用独立子 JVM 运行官方客户端（`RocketmqGrpcClientRunner`），Spring Boot 测试应用只运行服务端。

- `RocketmqGrpcClientsTest.producerAndPushConsumerExchangeMessages`：官方 `Producer` 发送 `NORMAL` 消息（收到 receipt、messageId 非空、offset 有值），官方 `PushConsumer` 通过 `QueryAssignment` + `ReceiveMessage` 消费并 ACK，验证消息体、TAG 与用户属性。
- `producerAndSimpleConsumerReceiveAckAndChangeInvisible`：官方 `SimpleConsumer` 接收后 ACK，并验证 `changeInvisibleDuration` 更新句柄/不可见期（未 ACK 前二次接收不到，ACK 后不再返回）。
- `tagFilterAndUnsupportedRequests`：TAG 过滤只收到匹配消息；SQL 过滤、FIFO/事务消息、`PullMessage` 等明确返回协议 `NOT_IMPLEMENTED`（客户端抛对应异常或收到明确 status）。
- `delayedMessageIsInvisibleUntilDeliveryTimestamp`：`DELAY` 消息在 `delivery_timestamp` 前不可接收，到期后可接收。
- `RocketmqGrpcServiceTest`：协议级回归（无需官方客户端进程）验证 `QueryRoute`/`QueryAssignment`/`Telemetry settings` 合并、TAG 过滤与租约/可见期、长轮询唤醒、延迟消息、SQL/事务/FIFO/优先级/Pull/位点等明确返回 `NOT_IMPLEMENTED`、无效参数与重复 ACK 幂等。

本地验证命令：

```bash
./gradlew --no-daemon :rocketmq-grpc:cleanTest :rocketmq-grpc:test
```

## 接入示例

### 官方 Java gRPC 客户端（rocketmq-client-java 5.2.1）

依赖（仅示例客户端工程使用，本平台运行时不含它）：

```xml
<dependency>
  <groupId>org.apache.rocketmq</groupId>
  <artifactId>rocketmq-client-java</artifactId>
  <version>5.2.1</version>
</dependency>
```

生产：

```java
ClientConfiguration config = ClientConfiguration.newBuilder()
        .setEndpoints("127.0.0.1:8082")
        .enableSsl(false) // simulator port is plaintext gRPC
        .setRequestTimeout(Duration.ofSeconds(3))
        .build();
ClientServiceProvider provider = ClientServiceProvider.loadService();
Producer producer = provider.newProducerBuilder().setClientConfiguration(config).setTopics("demo-topic").build();
Message message = provider.newMessageBuilder()
        .setTopic("demo-topic")
        .setTag("TagA")
        .setBody("hello".getBytes(StandardCharsets.UTF_8))
        .build();
SendReceipt receipt = producer.send(message);
producer.close();
```

Push 消费：

```java
PushConsumer consumer = provider.newPushConsumerBuilder()
        .setClientConfiguration(config)
        .setConsumerGroup("demo-group")
        .setSubscriptionExpressions(Map.of("demo-topic", new FilterExpression("*")))
        .setMessageListener(messageView -> {
            // messageView.getBody() ...
            return ConsumeResult.SUCCESS;
        })
        .build();
```

Simple 消费：

```java
SimpleConsumer consumer = provider.newSimpleConsumerBuilder()
        .setClientConfiguration(config)
        .setConsumerGroup("demo-simple-group")
        .setSubscriptionExpressions(Map.of("demo-topic", new FilterExpression("*")))
        .setAwaitDuration(Duration.ofSeconds(5))
        .build();
List<MessageView> messages = consumer.receive(16, Duration.ofSeconds(30));
for (MessageView view : messages) {
    // process ...
    consumer.ack(view);
}
consumer.close();
```

#### 与经典 Remoting 模块的差异

- 本模块只支持 gRPC endpoints（`host:port`），不提供 `rocketmq.name-server` 配置；经典 Remoting 4.x/5.x 客户端使用 `rocketmq-remoting` 模块（NameServer `9876` + Broker `10911`）。
- gRPC 5.x 消费是 POP 模式（接收 + receipt handle + ACK + 不可见期），没有拉取位点提交；不使用队列锁。
- 延迟消息通过消息自身的 `delivery_timestamp` 表达，不通过经典 Remoting 的 `DELAY` 属性/延迟级别。
