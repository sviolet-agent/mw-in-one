# mw-in-one 路线图

> 本文件只记录长期计划与模块进度；会话过程与临时细节只放在 `.harness-temp/`（不进入交付物）。

## 定位回顾

- 单进程、多端口、按需模拟常用中间件，降低本地开发时的内存占用。
- 只模拟客户端视角的服务端行为，锁定客户端版本线；集群形态仅为地址级模拟（共享状态，不做复制/选主/故障转移）。
- 一个 fat jar + `bin/mw-in-one.sh|.bat` + 外置 `config/application.yml`；索引页默认 1234 端口，提供 `/llms.txt`、`/api/manifest` 与 `/api/openapi.json`，供 AI/CLI 直接发现管理接口。

## 模块状态

| 模块 id | 中间件 / 形态 | 状态 | 模块文档 |
| --- | --- | --- | --- |
| `eureka` | Eureka Server（REST，JSON+XML，多端口共享注册表，实例删除/重置管理 API） | 已完成 | [docs/modules/eureka.md](docs/modules/eureka.md) |
| `apollo-3` | Apollo 配置中心（服务端 3.1.0 线，配置读写/长轮询/管理页（列表选择编辑、发布、删除），索引端口管理 API 支持列表/详情/发布/删除/批量删除/reset 并唤醒长轮询） | 已完成 | [docs/modules/apollo-3.md](docs/modules/apollo-3.md) |
| `redis-8` | Redis 8.6.10 线（单机 / 哨兵 / Cluster，RESP2+RESP3，Lua/Redisson，keys 查询与 db/flush 管理 API） | 已完成 | [docs/modules/redis-8.md](docs/modules/redis-8.md) |
| `xxl-job-3` | XXL-JOB 3.4.2 手动触发型调度中心（执行器注册、触发页、回调记录、自动化触发 API、executorAddress 指定执行器、过期执行器查看/清理、状态过滤与记录清理，规范前缀 `/api/plugins/xxl-job-3/**`） | 已完成 | [docs/modules/xxl-job-3.md](docs/modules/xxl-job-3.md) |
| `zookeeper-3` | ZooKeeper 3.8.8 服务注册发现（会话、节点、watch、多端口 ensemble 外观，tree 查询与子树删除管理 API） | 已完成 | [docs/modules/zookeeper-3.md](docs/modules/zookeeper-3.md) |
| `rocketmq-remoting` | RocketMQ 5.5.1 线经典 Remoting（NameServer + Broker、收发/长轮询/位点/心跳、有序消费锁、SQL92 子集过滤、延迟级别、topics/messages 查询与消息清理管理 API；事务/批量明确拒绝） | 已完成 | [docs/modules/rocketmq-remoting.md](docs/modules/rocketmq-remoting.md) |
| `rocketmq-grpc` | RocketMQ 5.x gRPC Proxy v2（5.5.1 服务端线 / `rocketmq-client-java` 5.2.1；路由/分配、NORMAL/DELAY 发送、POP 长轮询接收、ACK/不可见期、Telemetry/心跳；事务/FIFO/SQL/Pull 明确拒绝） | 已完成 | [docs/modules/rocketmq-grpc.md](docs/modules/rocketmq-grpc.md) |

平台骨架（core + app + 索引页 + 清单/OpenAPI + 条件打包 + 启动脚本）：已完成。

管理面统一约定：索引端口管理 API 错误体统一为 `{"code":"bad_request|not_found|internal_error","message":"..."}`；`/api/openapi.json` 提供 `components.schemas`（公共 `ErrorResponse` 与插件结构复用）、动态 `servers[0].url` 与统一错误响应；`/llms.txt` 与 `/api/manifest` 同构暴露管理接口、示例与操作注意事项。

## 后续计划（方案待定）

- **近期**：ZooKeeper（仅服务注册发现场景，后续小版本/新一代客户端按需扩展）、其他常用中间件评估（方案待定）。
- **中期**：Kafka（精简场景）、Nacos 3.x。
- **远期**：其他协议代际模块（如 Nacos 3.x gRPC、Kafka 5.x 等按需评估）。

新增模块原则上单独开会话：先确认详细规格与锁定客户端版本，再开发、回归、写文档、提交。
