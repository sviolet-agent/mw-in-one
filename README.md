# mw-in-one

面向本地开发的**单进程多端口中间件模拟平台**：只启动一个 JAR，就能在最小资源占用下模拟 Eureka、Apollo、Redis、XXL-JOB、ZooKeeper、RocketMQ 等常用中间件，免去本地为一堆中间件单独起进程/容器。

> 这是本地开发模拟环境，**不是生产中间件**：除 Apollo 配置默认持久化到 `data/apollo/configs.json` 外，其余数据保存在内存中、重启即丢；集群形态只是地址级模拟，多个虚拟节点共享同一份状态，不做复制、选主或故障转移。不支持的操作会返回协议标准错误，不会静默成功。

## 模块

| 模块 | 说明 | 状态 | 文档 |
| --- | --- | --- | --- |
| `apollo-3` | Apollo 配置中心（服务端 3.1.0 线；配置读取、长轮询推送、本地 `data/apollo` 持久化、多 Config Service 端口、AI/CLI 管理 API 与管理页） | 已完成 | [docs/modules/apollo-3.md](docs/modules/apollo-3.md) |
| `eureka` | Eureka 注册中心（REST JSON+XML、注册/续约/查询/增量/下线、默认 2 端口共享注册表） | 已完成 | [docs/modules/eureka.md](docs/modules/eureka.md) |
| `redis-8` | Redis 8.6.10 线（默认哨兵 / 单机 / Cluster；RESP2+RESP3；常用数据结构、TTL、Pub/Sub、事务、Lua/Redisson） | 已完成 | [docs/modules/redis-8.md](docs/modules/redis-8.md) |
| `xxl-job-3` | XXL-JOB 3.4.2 手动触发型调度中心（执行器注册/心跳、触发页、回调记录、`/api/plugins/xxl-job-3/**` 管理/触发/执行器清理接口，保留 `/api/xxl-job/**` 别名） | 已完成 | [docs/modules/xxl-job-3.md](docs/modules/xxl-job-3.md) |
| `zookeeper-3` | ZooKeeper 3.8.8 服务注册发现（会话、持久/临时/顺序节点、一次性与持久/递归 watch、多端口 ensemble 地址外观） | 已完成 | [docs/modules/zookeeper-3.md](docs/modules/zookeeper-3.md) |
| `rocketmq-remoting` | RocketMQ 5.5.1 线经典 Remoting（NameServer + Broker；发送、长轮询消费、有序消费锁、SQL92 子集过滤、延迟级别、位点、心跳/消费者组） | 已完成 | [docs/modules/rocketmq-remoting.md](docs/modules/rocketmq-remoting.md) |
| `rocketmq-grpc` | RocketMQ 5.x gRPC Proxy v2（5.5.1 线 / `rocketmq-client-java` 5.2.1；路由/分配、NORMAL+DELAY 发送、POP 长轮询接收、receipt handle/ACK/不可见期、Telemetry 设置握手、心跳） | 已完成 | [docs/modules/rocketmq-grpc.md](docs/modules/rocketmq-grpc.md) |

完整路线图见 [ROADMAP.md](ROADMAP.md)。

## 构建

要求：JDK 17 及以上（本工程按 `--release 17` 编译）。使用仓库自带的 Gradle Wrapper（Gradle 9.9.4）。

```bash
# 全部模块打进一个 fat jar -> apps/app/build/libs/mw-in-one.jar
./gradlew --no-daemon :app:bootJar

# 运行测试（单元测试 + 各模块官方客户端端到端回归，无需真实中间件）
./gradlew --no-daemon test

# 运行时依赖校验（官方客户端库只能出现在测试依赖中）
./gradlew --no-daemon verifyRuntimeDependencies

# 发行目录/压缩包：jar + 启动脚本 + 外置配置 + 文档 -> apps/app/build/dist
./gradlew --no-daemon :app:dist
./gradlew --no-daemon :app:distZip
```

条件打包（不参与构建的模块不会出现在 fat jar 与清单中）：

```bash
./gradlew --no-daemon :app:bootJar -PmwPlugins=eureka,apollo-3
```

Windows 上用 Bash 执行 wrapper 时按需加 `MSYS_NO_PATHCONV=1`；也可直接使用 `gradlew.bat`。

## 运行

```bash
# Linux / macOS / Git Bash（脚本会自动切到工程根目录/发行包根目录，从任意目录调用都会读取该目录下的 config/application.yml）
./bin/mw-in-one.sh

# Windows
bin\mw-in-one.bat

# [仅限Linux] 将mw-in-one配置为系统服务自启动
sudo sh ./bin/mw-in-one.sh
```

- 索引页：<http://localhost:1234/>
- 给 AI 的清单：<http://localhost:1234/llms.txt>（JSON 版：`/api/manifest`；管理接口 OpenAPI：`/api/openapi.json`）
- 外置配置：应用根目录的 `config/application.yml`（或 `config/application.properties`），启动脚本自动切到应用根目录后再启动；默认值见该文件与各模块文档
- 默认端口形态：Redis 默认哨兵（6379/6380 + 26379-26381）、Eureka 默认 2 端口（8761/8762）、ZooKeeper 默认 3 端口（2181/2182/2183）、RocketMQ gRPC 默认 `8082`（避开 XXL-JOB 的 `8081`）；Apollo 配置持久化在 `data/apollo/configs.json`
- JVM 参数：通过环境变量 `JAVA_OPTS` 覆盖（默认 `-Xms64m -Xmx384m`）；也可用 `MW_JAR` 指定 jar 路径
- 端口：索引页 `server.port`（默认 1234）；各插件端口见模块文档；支持 `sim.port-offset` 整体偏移（不含索引端口）
- 固定地址主机：`sim.advertised-host`；留空则按访问时的 Host / `X-Forwarded-Host` / `Forwarded` 动态生成，适配内外网访问
- 管理 API（仅索引端口）：统一错误体为 `{"code":"bad_request|not_found|internal_error","message":"..."}`；`/llms.txt`、`/api/manifest` 与 `/api/openapi.json` 动态暴露管理接口、示例与 `components.schemas`（公共 `ErrorResponse` + 插件结构），OpenAPI `servers[0].url` 按当前请求地址生成
- 测试隔离管理接口：Redis（keys 查询、db flush）、ZooKeeper（tree 查询/删除）、RocketMQ Remoting（topics/messages 查询与消息清理）、Eureka（实例删除、注册表 reset）、Apollo（批量删除、`reset` 发布空配置并唤醒长轮询）、XXL-JOB（executorAddress 指定执行器、过期执行器查看与按地址清理）

## 插件机制

- 每个中间件是一个独立 Gradle 子模块（`plugins/<id>`），作为 `java-library` 提供 `@AutoConfiguration`（注册到 `META-INF/spring/...AutoConfiguration.imports`）与 `SimPlugin` Bean。
- 未打进 fat jar 的插件自然不存在；打进的插件默认启用，可用 `sim.plugins.<id>.enabled: false` 关闭（关闭后不监听端口、不出现在页面与清单中）。
- 所有 HTTP 插件的端口由同一个嵌入式 Tomcat 通过额外 Connector 提供；二进制协议插件使用 Netty 在核心分配的端口上监听。
- 管理 API 只在索引端口暴露；数据面端口只响应各自协议路由，其他路径返回 404。每个管理接口同时在 `llms.txt`、`/api/manifest` 的 `managementApis` 与 `/api/openapi.json` 中声明方法、路径、请求/响应示例和错误格式；HTML 页面仅面向人类使用。
- 官方客户端库只作为测试依赖，构建期由 `verifyRuntimeDependencies` 校验。

## 目录结构

```text
apps/app/             Spring Boot 入口、索引页静态资源、application.yml、dist 任务
modules/core/         插件契约、端口规划/预检、连接器注册、端口隔离、地址解析、清单服务
plugins/              各中间件插件（apollo-3、eureka、redis-8、xxl-job-3、zookeeper-3、rocketmq-remoting）
config/               外置配置示例（随发行包分发）
bin/                  启动脚本
docs/modules/         模块文档（实现清单 / 不支持清单 / 已知限制 / 已验证客户端版本）
ROADMAP.md            路线图与模块状态
AGENTS.md            后续迭代会话的公共提示词与开发约束
```

## 许可

Apache-2.0，见 [LICENSE](LICENSE)。
