# NOTE

## 工程结构

```
settings.json                子工程清单（组别 apps / modules / plugins）
build.gradle                 构建入口 + verifyRuntimeDependencies
build-common.gradle          各组别公共配置（Java 17、Spring Boot 插件、测试）
gradle-version.properties    依赖版本集中管理（Boot 4.2.1、Cloud 2026.0.1、测试客户端版本）
gradle/advanced-modularity/  settings.json 加载脚本（来自模板，勿改）
apps/app/                    Spring Boot 可执行入口、索引页静态资源、外置配置、dist 任务
modules/core/                插件契约、端口规划与预检、额外 Tomcat 连接器、端口隔离、
                             动态地址、索引 API、/llms.txt 与 /api/manifest
plugins/<id>/                中间件插件（apollo-3 / eureka / redis-8 / ...）
config/application.yml       随发行包分发的默认外置配置
bin/mw-in-one.sh|.bat        启动脚本（JAVA_OPTS、MW_JAR 可覆盖）
docs/modules/<id>.md         每模块文档
ROADMAP.md                   路线图与当前状态
```

## 已确认的工程事实（避免重复踩坑）

- Spring Boot 4.2.1 使用 Jackson 3（`tools.jackson`；注解仍是 `com.fasterxml.jackson.annotation`）。核心与插件不要引入 Jackson 2，除非有第三方库强制传递（如 Redisson 只在测试作用域）。
- Boot 4 的 Tomcat 相关包在 `org.springframework.boot.tomcat.*`：`TomcatWebServerFactory.addAdditionalConnectors(...)` 用于注册额外端口，`WebServerApplicationContext` 在 `org.springframework.boot.web.server.context`。
- 重要：`@SpringBootConfiguration` 的自动配置类里若把 `@RestController` 写成嵌套成员类，会被配置类解析器自动注册，再写 `@Bean` 会重复映射。控制器放顶层类或顶层 `@Bean` 返回。
- Gradle 9 必须显式声明 `junit-platform-launcher`；本工程已在公共脚本里配置。
- 官方客户端测试要使用模块内的测试应用（`@SpringBootTest` 自启核心自动配置 + 被测插件自动配置），不要连接真实中间件。
- RESP3 细节（Redis）：double 应答为 `,<value>\r\n`（无长度前缀），set/map/push 前缀分别为 `~`/`%`/`>`；`HGETALL`/`CONFIG GET`/`CLUSTER SHARDS`/哨兵映射在 RESP3 是 map，`SMEMBERS` 等是 set，`Z* WITHSCORES` 与带 count 的 `ZPOPMIN/MAX` 在 RESP3 是嵌套 `[member, score]` 数组（RESP2 为扁平数组，分数为 bulk 字符串）。
- 异步应答命令（Pub/Sub 订阅确认、阻塞命令）在命令分发器里必须用专用“无应答”哨兵值，不能用 `null` 表示“已处理但不回复”；`null` 在命令组约定里表示“本组不处理该命令”，否则会继续落到 unknown command。
- `@DynamicPropertySource` 注册 List 配置必须用逗号分隔字符串（如 `"7000,7001,7002"`），不要写 YAML 的 `[...]` 形式，否则 Spring 会当成单个元素绑定失败。
- Redis/Redisson 协议要点：Redisson 哨兵模式写入后会发送 `WAIT 1 1000`；JedisSentinelPool 会订阅哨兵 `__sentinel__:hello`；Redisson Cluster 解析 `CLUSTER NODES` 文本（8 个固定字段后接 slot 区间）；Redisson 脚本依赖 `redis.call/pcall`、`struct.pack/unpack('dLc0', ...)`（`c0` 语义）、全局 `unpack` 与 `table.getn`、`cjson`；LuaJ 沙箱必须移除 `os/io/package/luajava/dofile/loadfile/require`。[docs/modules/redis-8.md](docs/modules/redis-8.md) 有完整清单。
- Redis 模块测试需强制重跑用 `./gradlew --no-daemon :redis-8:cleanTest :redis-8:test`（否则 Gradle 可能判定 UP-TO-DATE）；Windows Bash 下 `MSYS_NO_PATHCONV=1 ./gradlew ... > file` 可能把 wrapper 路径改写成 `C;...`，改用管道或去掉环境变量后重定向。
- **XXL-JOB 3.4.2**：admin Open API 使用 HTTP 200 + `xxl-tool` `Response` JSON（成功 `{"code":200,"msg":"Success"}`，失败 `{"code":500,"msg":"..."}`）；执行器触发向执行器地址 POST `/run`，回调体时间字段官方拼写为 `logDateTim`；默认 `access-token=default_token`（与官方一致），数据面 `/api/registry*`、`/api/callback` 严格只在 admin 端口（默认 8081），管理 API `/api/xxl-job/**` 与页面只在索引端口。官方 `XxlJobExecutor` 销毁时存在 JobThread 会等待 5 秒，xxl 回归测试因此较慢。
- **ZooKeeper 3.8.x 客户端协议**：错误应答正文必须是 `ErrorResponse(err)`（单个 int），否则客户端反序列化报 EOF 并重连；`addWatch` 成功也必须带 `ErrorResponse(0)` 正文（客户端用 `ErrorResponse` 作为该请求的应答记录）。Watch 匹配遵循官方 `WatchManager`：递归持久 watch 不接收 `NodeChildrenChanged`，节点创建/删除以节点路径的 `NodeCreated`/`NodeDeleted` 通知递归 watch；`addWatch` 同时注册 data 与 child 两个 watch 表。Curator 5.8.0 传递的 ZooKeeper 是 3.9.2，若要按 3.8.8 线回归需在 `curator-x-discovery` 依赖上 exclude `org.apache.zookeeper` 并显式引 3.8.8；已验证 Curator 5.8.0 + ZooKeeper 3.8.8 组合通过。`creatingParentContainersIfNeeded` 会发容器创建（op createContainer/flags=4），本模拟器按普通持久节点接受（不自动清理）。
- **RocketMQ Remoting 5.5.1**：帧 = 4 字节总长度 + 4 字节 header 长度标记（高字节 0=JSON）+ JSON header + body；应答 `flag=1`、`opaque` 与请求一致、oneway 请求不回复。NameServer `GET_ROUTEINFO_BY_TOPIC(105)` 可对任意 topic 合成单 broker 路由（自动创建）；Broker 需覆盖 10/310 发送、11 拉取（长轮询，超时 `PULL_NOT_FOUND`）、30/31 最大/最小位点、14/15 位点查询/提交、34 心跳、35 注销、38 组内消费者列表、46 配置检查；36 等其余请求返回 code 3。消息拉取体必须按官方存储记录格式编码（magic=-626843481，含 queueOffset/physicOffset/bornHost/storeHost/body/topic/properties）；Tag 过滤由 Push Consumer 客户端本地按订阅 tagsSet 完成，broker 不做服务端过滤。测试依赖 `rocketmq-client:5.5.1` 需排除其传递的 `io.netty`，复用核心 Boot 管理的 Netty；RocketMQ gRPC 是后续独立模块。
- **RocketMQ gRPC（5.5.1 线 / rocketmq-client-java 5.2.1，proto 2.1.2）**：协议服务名为 `apache.rocketmq.v2.MessagingService`；服务端用未 shaded 的 `rocketmq-proto:2.1.2` + `grpc-netty-shaded`，验证由 `verifyRuntimeDependencies` 放行白名单中的 `org.apache.rocketmq:rocketmq-proto` 与 `io.grpc:*` 运行库（`rocketmq-client-java` 仍在禁用组中）。`rocketmq-client-java` 是内置 shaded gRPC/protobuf 且自带同名 `apache.rocketmq.v2.*` 类的 fat jar，不能与服务端未 shaded 的 `rocketmq-proto` 同 JVM 运行：官方客户端测试必须用独立子 JVM（`RocketmqGrpcClientRunner`），主测试 JVM 用 `testCompileOnly` 且测试任务 `include '**/*Test.class'` 排除 runner 被 JUnit 扫描。客户端 `ClientConfigurationBuilder` 的 `sslEnabled` 默认是 `true`，连接明文模拟器必须 `.enableSsl(false)`。客户端启动时通过 Telemetry 双向流发送 `Settings` 并等待回包，回包必须补全 `subscription.receive_batch_size`/`long_polling_timeout` 与 `retryPolicy` 的 exponential_backoff 策略（否则 PushConsumer 同步 Settings 抛 `Unrecognized backoff policy strategy`），生产者还要下发 `publishing.max_body_size`（0 会被客户端当成超限）。`ReceiveMessage` 是服务端流，成功顺序为 status OK → 每条 message → delivery_timestamp → complete；无消息时 status `MESSAGE_NOT_FOUND`（`StatusChecker` 对 ReceiveMessage 的该码视为正常空结果），长轮询要按 `long_polling_timeout` 挂起并在新消息到来时唤醒。`QueryAssignment` 官方对非 FIFO 返回 id=-1 单队列，本模拟器返回每个 read queue 的独立 assignment（0..N-1）；`ack`/`change_invisible_duration` 用 receipt handle，重复 ack 幂等。消息体回传为只读 ByteBuffer，测试读取须用 `remaining()/get()`，不能调 `.array()`。
- RocketMQ 消息属性串的分隔符：`NAME_VALUE_SEPARATOR = 1`（key/value 之间），`PROPERTY_SEPARATOR = 2`（属性之间）；不要写反（`MessageDecoder` 官方定义）。`DefaultMQPushConsumer` 默认 `postSubscriptionWhenPull=false`，SQL 订阅表达式不在 PULL 头里，而是在心跳 `consumerDataSet[].subscriptionDataSet`（以及 `CHECK_CLIENT_CONFIG(46)` 的 `subscriptionData`）中注册给 Broker，Broker 必须按 `consumerGroup+topic` 保存后再在 pull 时按 `expressionType=SQL92` 使用；`LOCK_BATCH_MQ(41)/UNLOCK_BATCH_MQ(42)` 是 `MessageListenerOrderly` 重平衡能否消费的前提，返回体为 `{"lockOKMQSet":[...]}`；HalfMessage 由发送 `sysFlag` 事务位（或 `TRAN_MSG=true`）识别并直接返回 code 3；延迟级别属性键为 `DELAY`（1..18 对应 `1s 5s 10s ... 2h`）。提示：`MessageDecoder` 属性串解析错误会同时导致 `UNIQ_KEY`、延迟、SQL 过滤全部失效且不报错。
- Jackson 3（`tools.jackson`）读文本节点用 `asString()` + `isTextual()`（不要用 Jackson 2 的 `asText()`）；读取对象字段遍历用 `node.properties()`。
