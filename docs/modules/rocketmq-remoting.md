# rocketmq-remoting — RocketMQ Remoting 模拟器（NameServer + Broker）

## 定位与版本线

- 模拟 **RocketMQ 5.5.1 服务端线的经典 Remoting 协议**：同一进程内同时提供 NameServer 与 Broker 两个端口，覆盖 4.x/5.x 经典 Remoting 客户端（`DefaultMQProducer`、`DefaultMQPushConsumer`、`DefaultMQPullConsumer` 等）。
- 官方客户端验证版本（仅 `testImplementation`，不进入运行时）：
  - `org.apache.rocketmq:rocketmq-client:5.5.1`（经典 Remoting 客户端；测试作用域排除其传递的 Netty，复用核心的 Boot 管理 Netty 4.2.x）
- **RocketMQ gRPC（5.x proxy 协议）不在本模块范围**，由独立模块 [rocketmq-grpc](rocketmq-grpc.md) 提供；本模块也不模拟 NameServer 集群/Broker 集群，只做单 NameServer + 单 Master Broker（brokerId=0）的地址级模拟。
- 运行时只依赖 `:core`（及其 Netty 基线），不引入任何 `org.apache.rocketmq` 客户端 jar。

## 配置

配置前缀：`sim.plugins.rocketmq-remoting`（默认值见 `config/application.yml`）。

| 键 | 默认值 | 说明 |
| --- | --- | --- |
| `enabled` | `true` | 插件开关；关闭后不监听端口、不出现在索引页与清单 |
| `namesrv-port` | `9876` | NameServer 端口（客户端 `rocketmq.name-server` 地址） |
| `broker-port` | `10911` | Broker 端口（发送、拉取、心跳、位点） |
| `broker-name` | `broker-a` | 路由信息中的 broker 名 |
| `cluster` | `DefaultCluster` | 路由信息中的集群名 |
| `queue-nums` | `4` | 每个 topic 的读/写队列数 |
| `max-messages-per-queue` | `10000` | 每个队列内存消息上限；达到上限后发送返回 `SYSTEM_BUSY` |
| `max-pull-hold-ms` | `30000` | 拉取长轮询最大挂起时间（实际取请求 `suspendTimeoutMillis` 与该值的较小者） |
| `consumer-timeout-seconds` | `120` | 心跳超时清理消费者组的阈值（秒） |

## 已实现协议请求

### NameServer（namesrv 端口）

- `GET_ROUTEINFO_BY_TOPIC (105)`：解析 `topic`，返回单个 broker 的 `TopicRouteData` JSON（`queueDatas` 含只读/只写队列数与 `perm=6`，`brokerDatas` 含 `cluster`/`brokerName`/`brokerAddrs:{"0":"host:brokerPort"}`，`filterServerTable:{}`）。任意 topic 自动生成路由（自动创建），不需要管理端预先建 topic。
- 路由中的 broker 主机：优先取 `sim.advertised-host`，否则取当前 NameServer 连接的服务端本地地址（即客户端实际访问到的主机）；端口取 `broker-port`。
- 其他 NameServer 请求码返回 `REQUEST_CODE_NOT_SUPPORTED (3)`；未实现 broker 注册/主题管理等管理请求。

### Broker（broker 端口）

- `SEND_MESSAGE (10)` / `SEND_MESSAGE_V2 (310)`：单条消息发送；解析 V1/V2 自定义头（`topic`/`queueId`/`sysFlag`/`bornTimestamp`/`flag`/`properties`/`reconsumeTimes`/`batch` 等），body 原样保存为消息体；自动创建 topic 与固定数量队列；返回 `msgId`（优先取客户端 `UNIQ_KEY` 属性，否则生成 32 位十六进制）、`queueId`、`queueOffset`。队列满返回 `SYSTEM_BUSY`，非法 topic/queueId 返回 `INVALID_PARAMETER`，批量消息（`SEND_BATCH_MESSAGE` 320 或 `batch=true`）返回 `REQUEST_CODE_NOT_SUPPORTED`。
- **事务消息明确拒绝**：发送时 `sysFlag` 事务位非 0 或属性 `TRAN_MSG=true`（HalfMessage）返回 `REQUEST_CODE_NOT_SUPPORTED`，remark 明确说明不支持事务消息；`END_TRANSACTION (37)`、`CHECK_TRANSACTION_STATE (39)` 同样返回 `REQUEST_CODE_NOT_SUPPORTED` 并带明确说明，不写入消息、不投递、不触发本地事务回调。
- **延迟投递**：属性 `DELAY`（`Message.setDelayTimeLevel`）取 1..18，按 RocketMQ 默认级别表 `1s 5s 10s 30s 1m 2m 3m 4m 5m 6m 7m 8m 9m 10m 20m 30m 1h 2h` 延迟；另支持 `TIMER_DELAY_MS`、`TIMER_DELAY_SEC`、`TIMER_DELIVER_MS`（绝对时间戳）。延迟期间消息不计入目标队列位点/不可拉取，到期才进入队列并唤醒长轮询；非法或越界延迟属性返回 `INVALID_PARAMETER`。发送响应的 `queueOffset` 对延迟消息为估算值，以实际拉取到的消息 `queueOffset` 为准。
- `PULL_MESSAGE (11)`：按 `topic`/`queueId`/`queueOffset`/`maxMsgNums` 返回消息（按 RocketMQ 消息存储记录格式编码：magic、bodyCRC、queueId、flag、queueOffset、physicOffset、sysFlag、bornTimestamp/bornHost、storeTimestamp/storeHost、reconsumeTimes、preparedTransactionOffset、body、topic、properties）；应答头含 `nextBeginOffset`、`minOffset`、`maxOffset`、`suggestWhichBrokerId=0`、`offsetDelta=0`。无新消息时挂起长轮询（不超过 `max-pull-hold-ms`），有新消息写入对应队列立即唤醒，超时返回 `PULL_NOT_FOUND (19)`；非法偏移返回 `PULL_OFFSET_MOVED (21)`。
- **SQL92 过滤**：`PULL_MESSAGE` 的 `expressionType=SQL92` 时，Broker 按请求 `subscription`（若拉取未携带，则使用心跳/`CHECK_CLIENT_CONFIG` 为同一 consumerGroup+topic 注册的 SQL 表达式）过滤消息。支持 `AND`/`OR`/`NOT`、括号、`=`/`!=`/`<>`/`<`/`<=`/`>`/`>=`、`[NOT] BETWEEN`、`[NOT] IN`、`IS [NOT] NULL`、`[NOT] LIKE`（`%`/`_`）、`TRUE`/`FALSE`、单引号字符串、数字及属性名；缺失属性按 `null` 处理，可数值转换的字符串按数值比较，其余按字符串比较。`nextBeginOffset` 推进到已扫描位置；不匹配时按长轮询等待后续消息。非法 SQL 在 `CHECK_CLIENT_CONFIG` 返回 `SUBSCRIPTION_PARSE_FAILED (23)`（remark 带解析错误），在拉取时返回 `INVALID_PARAMETER (29)`；`expressionType` 非 `TAG`/`SQL92` 返回 `INVALID_PARAMETER`。TAG 过滤仍由客户端本地完成。
- `GET_MAX_OFFSET (30)` / `GET_MIN_OFFSET (31)`：返回队列最大/最小位点（最小固定 0）。
- `QUERY_CONSUMER_OFFSET (14)`：按 `consumerGroup`/`topic`/`queueId` 查询已提交位点，返回成功并带 `offset`；不存在时按 `setZeroIfNotFound` 返回 0，否则返回 `QUERY_NOT_FOUND (22)`。
- `UPDATE_CONSUMER_OFFSET (15)`：保存消费组在该队列的位点；支持同步应答与 oneway（不回复）。
- `HEART_BEAT (34)`：解析 `HeartbeatData` JSON 中的 `clientID` 与 `consumerDataSet[].groupName`，登记消费者组成员与最近心跳；应答成功并带 `IS_SUPPORT_HEART_BEAT_V2=false`、`IS_SUB_CHANGE=false`。
- `UNREGISTER_CLIENT (35)`：按 `clientID` 与 `consumerGroup`（或清理该 client 的全部组）移除消费者登记。
- `GET_CONSUMER_LIST_BY_GROUP (38)`：清理过期消费者后返回 `{"consumerIdList":[...]}` 成功体；无消费者时返回错误码 1（remark 以 `no consumer for this group,` 开头）。
- `CHECK_CLIENT_CONFIG (46)`：返回成功。
- `CONSUMER_SEND_MSG_BACK (36)`：明确返回 `REQUEST_CODE_NOT_SUPPORTED`（不实现消费失败回退/重试队列）。
- `LOCK_BATCH_MQ (41)` / `UNLOCK_BATCH_MQ (42)`：按 body `{consumerGroup, clientId, mqSet:[{topic, brokerName, queueId}]}` 管理每个消费组队列锁；`LOCK_BATCH_MQ` 返回 `{"lockOKMQSet":[...]}`，只包含本次成功加锁的队列（同 client 重入/刷新，其他 client 持锁且未超过 60s 时不返回；过期锁可被抢占），`UNLOCK_BATCH_MQ` 只释放该 client 持有的锁。用于 `MessageListenerOrderly` / 有序消费的重平衡加锁流程；消费者注销/过期清理时同时释放其持有的锁。
- 其他请求码返回 `REQUEST_CODE_NOT_SUPPORTED (3)`。

统一协议细节：Remoting 帧 = 4 字节总长度（不含长度字段本身）+ 4 字节 header 长度标记（高字节为序列化类型，本模块仅支持 JSON=0）+ JSON header + body；应答 header 的 `flag=1` 表示 response，`opaque` 与请求一致；连接级 oneway（请求 `flag` 的 oneway 位）不回复。请求/应答只依赖 Jackson 3 序列化 JSON，不需要 fastjson。

## 行为说明

- **Topic/队列**：任意 topic 在首次路由/发送/拉取时自动创建，队列数为 `queue-nums`；消息只保存在内存，无持久化、无过期删除；队列满后发送失败，不回绕也不丢弃旧消息。
- **位点**：消费位点按 `consumerGroup + topic + queueId` 保存在 broker 内存。新消费组查询位点返回 `QUERY_NOT_FOUND`，由客户端按 `ConsumeFromWhere` 决定起点：`CONSUME_FROM_FIRST_OFFSET` 从 0 开始，`CONSUME_FROM_LAST_OFFSET` 先查 `GET_MAX_OFFSET` 从当前最大位点开始（跳过已有消息）。`UPDATE_CONSUMER_OFFSET` 保存客户端提交的位点；同一消费组重启后从已提交位点续消费。
- **长轮询**：无新消息时 pull 请求在 broker 挂起，直到对应 `topic@queueId` 有新消息或超时；发送新消息时会唤醒该队列上等待的 pull 请求。`suspendTimeoutMillis` 超过 `max-pull-hold-ms` 时按上限处理；为 0 时立即返回 `PULL_NOT_FOUND`。
- **消费者组与重平衡**：通过心跳登记 `clientID` 到消费组，`GET_CONSUMER_LIST_BY_GROUP` 返回组内客户端列表供客户端重平衡；心跳超过 `consumer-timeout-seconds` 未更新会被清理；`UNREGISTER_CLIENT` 立即移除。
- **过滤**：TAG 过滤仍由 Push Consumer 客户端（`PullAPIWrapper`）按 `tagsSet` 本地完成；SQL92 由 Broker 按上述子集执行。类过滤（ClassFilter）不在支持范围。
- **消息属性**：发送请求的 `properties` 字符串原样保存并随拉取消息返回（`TAGS`、`KEYS`、`UNIQ_KEY` 等属性保留）；`msgId` 优先取 `UNIQ_KEY` 值。
- **发送与消费**：`SEND_MESSAGE`/`SEND_MESSAGE_V2` 单条发送；支持 Push/Pull 客户端的拉取路径；默认消费模型为 CLUSTERING，广播消费与集群消费共用同一份组位点（不区分）。
- **多端口**：NameServer 与 Broker 各一个 TCP 端口；两个端口由同一插件启动，共享 broker 状态；不模拟多 broker、NameServer 集群或 Broker 主从。

## 管理 API（仅索引端口）

- `GET /api/plugins/rocketmq-remoting/topics`：列出已创建 topic（按名称排序），返回 `topic`、`queueNums`、`messageCount` 以及每队列的 `queues[{queueId,messageCount,pendingDelayed}]`。列表中通常会出现大量 `%RETRY%<consumerGroup>`（官方 push consumer 启动时创建/订阅重试主题所致）及其他内部主题，属正常行为，可同样用管理接口查看或清理。
- `GET /api/plugins/rocketmq-remoting/messages?topic=&queueId=&limit=`：列出指定 topic 的已存消息（按 queueId/queueOffset 顺序），`queueId` 可选（省略遍历所有队列），`limit` 默认 100、最大 1000，`<=0` 返回 `[]`；未知 topic 返回 `[]`，缺少 topic 或 queueId 越界返回 400。每条含 `topic`、`queueId`、`queueOffset`、`commitLogOffset`、`msgId`、`tags`、`keys`、`properties`、`body`（UTF-8）、`bodyBase64`（精确字节）、`bodySize`、`bornTimestamp`、`storeTimestamp`、`reconsumeTimes`。仍在延迟定时器中的消息不计入列表。
- `DELETE /api/plugins/rocketmq-remoting/topics/{topic}/messages?queueId=`：清空该 topic（或仅指定队列）的已存消息，将对应队列消息列表清空、offset 归零并递增队列 epoch 使未触发的延迟消息失效、从延迟定时器 pending 计数中移除、以 `PULL_NOT_FOUND` 唤醒对应队列上的长轮询 pull waiter，并删除该 topic/queue 的消费组位点记录。返回 `{"topic":"...","queueId":0|null,"deleted":N,"clearedOffsets":M}`；幂等，未知 topic 返回 `deleted=0`，不删除 topic 注册本身。主题名中的 `%` 在路径里需编码为 `%25`，例如清理 `%RETRY%simple-consumer`：`DELETE /api/plugins/rocketmq-remoting/topics/%25RETRY%25simple-consumer/messages`。
- 管理 API 统一错误体为 `{"code":"bad_request|not_found|internal_error","message":"..."}`，服务未启动返回 503 `service_unavailable`；`/api/manifest` 与 `/api/openapi.json` 暴露接口、示例、`RocketmqTopicSummary`/`RocketmqMessageSummary` schema 与公共 `ErrorResponse`。NameServer 与 Broker 共享同一 broker 状态，因此管理 API 操作对两个端口上的客户端一致生效。

## 明确不做 / 不支持

- RocketMQ gRPC 协议（`rocketmq-client-java` / 5.x proxy）：由独立模块 `rocketmq-grpc` 提供。
- 消息持久化、主从同步/HA、broker 注册与路由表动态变化、多 broker/多 NameServer。
- 批量发送（`SEND_BATCH_MESSAGE` 返回 `REQUEST_CODE_NOT_SUPPORTED`）、事务消息（HalfMessage/结束事务/回查均明确返回 `REQUEST_CODE_NOT_SUPPORTED`）、消费重试/DLQ、消息回退（`CONSUMER_SEND_MSG_BACK` 返回不支持）、轨迹/加密。
- Broker 侧 TAG 过滤（依赖客户端本地过滤）；SQL92 只支持上述子集，不支持的语法会明确返回解析错误；ClassFilter 不支持。管理类请求（查看/重置位点、创建/删除 topic、broker 信息、客户端连接列表等）。
- 消息压缩由发送端决定是否压缩并体现在 `sysFlag` 中，broker 原样保存与返回；不实现 broker 侧压缩/解压。

## 已验证客户端与回归测试

测试位于 `plugins/rocketmq-remoting/src/test/java/io/mwone/plugins/rocketmq/`，使用模块内 `RocketmqTestApplication` 启动 NameServer + Broker 两个随机端口，测试客户端为 `org.apache.rocketmq:rocketmq-client:5.5.1`。

- `RocketmqClientsTest.producerAndPushConsumerExchangeMessagesWithLongPollingAndTags`：
  - 官方 `DefaultMQProducer` 发送消息（`SEND_OK`、非空 `msgId`）；
  - 官方 `DefaultMQPushConsumer`（订阅 `TagA || TagC`）收齐 2 条匹配消息、忽略 `TagB`；
  - 消费者启动后先等待再发送，验证长轮询能即时唤醒。
- `pushConsumerConsumesMessagesProducedBeforeStartWithFirstOffset`：生产者先发送 2 条并关闭，消费者以 `CONSUME_FROM_FIRST_OFFSET` 启动后可拉取历史消息（跨两个队列，顺序不保证）。
- `committedOffsetResumesConsumptionForSameGroup`：同一消费组第一个消费者消费 2 条后关闭，broker 收到并保存两个队列各 1 的提交位点；发送第 3 条后，新消费者以 `CONSUME_FROM_LAST_OFFSET` 从已提交位点续消费，只收到第 3 条。
- `defaultLastOffsetConsumerSkipsMessagesProducedBeforeStart`：默认 `CONSUME_FROM_LAST_OFFSET` 的新消费组不会收到启动前已发送的消息，只收到启动后新消息。
- `orderedConsumerConsumesMessagesAfterQueueLock`：官方 `DefaultMQPushConsumer` + `MessageListenerOrderly` 在 `LOCK_BATCH_MQ`/`UNLOCK_BATCH_MQ` 支持后能收到全部消息（此前锁请求被拒绝导致有序消费者静默不消费）。
- `sql92SubscriptionFiltersMessagesOnBroker`：`MessageSelector.bySql("a between 0 and 3")` 只收到 `a=1/2`，`a=9/5` 被 Broker 过滤；心跳注册的 SQL 订阅参与过滤。
- `transactionalMessageIsRejectedAndNeverDelivered`：`TransactionMQProducer` 半消息发送得到明确不支持异常，`executeLocalTransaction` 未执行、消息未投递。
- `delayedMessageIsDeliveredAfterDelayLevel`：`setDelayTimeLevel(1)` 不立即投递，约 1s 后才被消费。
- `managementApiListsAndDeletesMessagesAndClearsConsumerOffsets`：官方生产者/消费者配合索引端口 topics/messages 查询、按队列/整 topic 清理消息并释放/清除消费位点、统一 400 错误体与 OpenAPI schema。
- `Sql92FilterTest`：SQL92 子集的比较、BETWEEN、IN、IS NULL、LIKE、布尔组合及非法语法单测。

本地验证命令：

```bash
./gradlew --no-daemon :rocketmq-remoting:cleanTest :rocketmq-remoting:test
```

## 接入示例

### rocketmq-spring-boot-starter

```yaml
rocketmq:
  name-server: localhost:9876
  producer:
    group: my-producer-group
```

```properties
rocketmq.name-server=localhost:9876
rocketmq.producer.group=my-producer-group
```

### 原生经典 Remoting 客户端

```java
// 生产者
DefaultMQProducer producer = new DefaultMQProducer("my-producer-group");
producer.setNamesrvAddr("localhost:9876");
producer.start();
SendResult result = producer.send(new Message("demo-topic", "TagA", "hello".getBytes()));

// Push 消费者
DefaultMQPushConsumer consumer = new DefaultMQPushConsumer("my-consumer-group");
consumer.setNamesrvAddr("localhost:9876");
consumer.subscribe("demo-topic", "*");
consumer.registerMessageListener((MessageListenerConcurrently) (messages, context) -> ConsumeConcurrentlyStatus.CONSUME_SUCCESS);
consumer.start();
```

也可以只配置 NameServer 地址 `localhost:9876`，broker 地址由 NameServer 路由查询动态得到。

## 已知限制

- 数据全部在内存中，重启后消息、消费位点与消费者组登记全部丢失；队列上限（默认每队列 10000 条）用于限制内存占用。
- 单 NameServer + 单 Broker；路由总是自动创建任意 topic，不区分是否真实创建；broker 名/集群名固定来自配置。
- 不进行 broker 侧 TAG/SQL 过滤；Push Consumer 的 TAG 过滤是客户端完成的。`ExpressionType.SQL92`/类过滤等依赖服务端过滤的场景不可用。
- `SUSPEND_TIMEOUT` 与长轮询在 broker 端按每个队列的等待列表处理；大量空闲消费者会按每个未完成拉取请求各保留一个 waiter，直到有新消息或超时（或连接关闭后的超时任务结束）。
- 不支持批量、事务、重试/DLQ、广播独立位点；延迟只支持 `DELAY` 1..18 级与 `TIMER_*` 属性，不支持任意定时调度/时间轮持久化；失败消息回退请求会被拒绝。
- 消费者组成员超时清理依赖 `consumer-timeout-seconds`，默认 120 秒；异常断开的客户端不会立即从组内移除。
- 只验证了 `rocketmq-client:5.5.1` 经典 Remoting 客户端；gRPC 客户端、其他语言客户端（go/cpp/python 等的 Remoting/gRPC 实现）不在验证范围内。
