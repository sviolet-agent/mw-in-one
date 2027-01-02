# eureka — Eureka 注册中心模拟模块

## 定位与版本线

- 模拟 **Eureka Server（2.0.6 协议线）** 的客户端视角 REST 接口，替代本地启动真实 Eureka Server。
- 官方客户端验证版本：`org.springframework.cloud:spring-cloud-starter-netflix-eureka-client:5.1.1`（Spring Cloud 2026.0.1，内含 `com.netflix.eureka:eureka-client:2.0.6`，与 Spring Boot 4.2.1 对齐）。客户端库只作为测试依赖。
- 注册表、租约与变更队列全部在内存中；多端口共享同一份状态。

## 配置项（`sim.plugins.eureka.*`）

| 配置 | 默认 | 说明 |
| --- | --- | --- |
| `enabled` | `true` | 打包即启用；`false` 时不监听端口、不显示 |
| `ports` | `[8761, 8762]` | Eureka Server 端口列表，默认 2 个端口（模拟多节点地址）；共享同一份注册表与增量队列 |
| `lease-expiration-duration-seconds` | `90` | 固定租约时长：超过该时长未续约即剔除 |
| `eviction-interval-ms` | `5000` | 后台租约清理周期（读请求也会惰性清理） |
| `delta-retention-ms` | `180000` | 增量队列保留时间（默认 3 分钟） |

全局 `sim.port-offset` 会加到以上插件端口；`sim.advertised-host` 可强制地址主机名。客户端 `defaultZone` 默认形如 `http://<host>:8761/eureka/,http://<host>:8762/eureka/`。

## 已实现接口与特性

### 数据面（Eureka 端口，路径前缀 `/eureka`）

- `POST /eureka/apps/{appName}`：注册实例（请求体支持 JSON 与 XML，JSON 支持 `{"instance":{...}}` 根包装或裸对象），成功 `204`。
  - 校验 `instanceId`、`hostName`、`ipAddr`、`app`、`dataCenterInfo.name` 必填，且 `app` 必须与路径应用名一致（忽略大小写），失败 `400`。
  - 应用名统一大写；`instanceId` 为应用内唯一键。
  - 已有同 ID 实例且注册表副本的 `lastDirtyTimestamp` 更大时保留现有副本并刷新租约。
  - 重新注册保留已有状态覆盖（`overriddenStatus`）；状态为 `UP` 时记录服务上线时间。
  - 注册记入增量队列（`ADDED`）。
- `PUT /eureka/apps/{appName}/{id}?status=&lastDirtyTimestamp=&overriddenstatus=`：续约 → `200`；实例不存在返回 `404`。
  - 客户端 `lastDirtyTimestamp` 大于服务端时返回 `404`，促使客户端重新注册。
  - 状态被覆盖为 `UNKNOWN`（删除状态覆盖后）且实例状态也是 `UNKNOWN` 时返回 `404`，要求重新注册。
  - 续约刷新服务端租约时间戳；若存在状态覆盖则同步实例状态。
- `DELETE /eureka/apps/{appName}/{id}`：下线实例 → `200`；不存在 → `404`；记入增量队列（`DELETED`，带 `evictionTimestamp`）。
- `PUT /eureka/apps/{appName}/{id}/status?value=&lastDirtyTimestamp=`：状态覆盖（`UP`/`DOWN`/`STARTING`/`OUT_OF_SERVICE`/`UNKNOWN`），成功 `200`；不存在 `404`；非法状态 `400`。状态变化时记录 `MODIFIED` 并刷新租约；`UP` 时更新服务上线时间。
- `DELETE /eureka/apps/{appName}/{id}/status`：删除状态覆盖（可选 `value`，默认 `UNKNOWN`），成功 `200`；不存在 `404`。等价于真实服务端：`overriddenStatus` 与 `status` 置为 `UNKNOWN` 并记录 `MODIFIED`，客户端下次续约得到 `404` 后重新注册。
- `PUT /eureka/apps/{appName}/{id}/metadata?k=v&...`：合并 metadata，成功 `200`；不存在 `404`；记录 `MODIFIED`。
- 查询：
  - `GET /eureka/apps` 与 `GET /eureka/apps/`：全量注册表。
  - `GET /eureka/apps/delta`：增量注册表。
  - `GET /eureka/apps/{appName}`：单个应用；`GET /eureka/apps/{appName}/{id}` 与 `GET /eureka/instances/{id}`：单个实例。
  - `GET /eureka/vips/{vip}`、`GET /eureka/svips/{secureVip}`：按 VIP/sVIP 过滤（返回 Applications 结构，hashcode 按过滤结果计算）。
  - 不存在返回 `404`。
- 响应格式协商：`Accept` 含 `json` 返回 JSON，否则返回 XML（与真实 Eureka Server 相同）；UTF-8。
  - JSON 采用 eureka-client 2.x `EurekaJacksonCodec` 布局：根包装 `applications`/`application`/`instance`，键名 `versions__delta`、`apps__hashcode`、`port:{"$":8080,"@enabled":"true"}`，时间戳与 `isCoordinatingDiscoveryServer` 等按字符串输出。
  - XML 采用 XStream 布局：`<applications>`、`<versions_delta>`、`<apps_hashcode>`、`<overriddenstatus>`、`<port enabled="true">8080</port>`、`<metadata>` 子元素为键名等。
  - 增量条目带 `actionType`（`ADDED`/`MODIFIED`/`DELETED`）；全量快照不带。
- 增量语义：
  - 每个实例只保留最近一次变更（`LinkedHashMap` 覆盖 + 按保留时间过期），超过 `delta-retention-ms` 自动出队。
  - `versions__delta` 每次注册/续约触发的变更/状态变更/元数据变更/取消/过期递增。
  - `apps__hashcode` 始终是**全量注册表**的 reconcile hash（与 eureka-client `Applications.getReconcileHashCode()` 相同：按状态名排序的 `STATUS_count_` 串，例如 `UP_2_`、`DOWN_1_UP_2_`）——客户端用它校验增量结果，不一致会触发全量回退。
- 租约：固定时长（`lease-expiration-duration-seconds`），到期由后台周期任务或读请求惰性剔除，并写入 `DELETED` 增量记录。不做自我保护。
- 多端口：所有端口共享同一份注册表与增量队列，`/eureka` 路由在任一端口都可用。

### 管理面（仅在索引端口）

- `GET /api/plugins/eureka/instances`：当前实例列表（应用、实例 ID、主机/IP、端口、状态、覆盖状态、metadata、最近续约时间、租约时长等）。
- `DELETE /api/plugins/eureka/instances/{app}/{instanceId}`：按 `app`（大小写不敏感，与 Eureka 一致）和 `instanceId` 删除实例并写入 `DELETED` 增量记录，便于测试隔离；幂等，实例不存在时返回 200 且 `deleted=false`。URL 路径中的 `instanceId` 会先做 URL 解码。
- `POST /api/plugins/eureka/reset`：清空全部注册表并向增量队列写入 `DELETED` 记录（应用名使用大写，符合 Eureka 客户端台账语义），使后续客户端拉取能感知下线；返回 `{"reset":true,"removed":N}`。幂等，空注册表时返回 0。
- 管理 API 统一错误体为 `{"code":"bad_request|not_found|internal_error","message":"..."}`；空应用名/实例 ID 返回 400 `bad_request`，服务未启动返回 503 `service_unavailable`。
- `/llms.txt`、`/api/manifest` 与 `/api/openapi.json` 暴露上述接口与示例；OpenAPI `components.schemas` 含公共 `ErrorResponse` 和 `EurekaInstance`，`servers[0].url` 按请求 Host/转发头动态生成，跨主机访问时无需改文档。
- 页面：`/pages/eureka/index.html`（只读实例表格，索引页提供入口）。

## 明确不做

- 自我保护、Peer 复制、多区域/Remote Region、AZ、ASG/DNS 元数据语义。
- Eureka Dashboard、`X-Eureka-Accept` 紧凑/迷你载荷（始终返回完整载荷）、鉴权与 TLS。
- 真实服务端的管理类接口（除客户端视角 REST 子集外）。
- 持久化：重启后注册表与增量队列丢失。

## 已知限制 / 沿用注意点

- 增量校验是重点：`apps__hashcode` 必须是全量 reconcile hash 而不是增量集合的 hash，否则客户端每个拉取周期都会打 hash 不一致日志并回退全量；增量队列必须正确产生 `DELETED` 记录并在保留时间后清理。
- 客户端 JSON 解码走 `EurekaJacksonCodec`（`LegacyJacksonJson`），其根包装与双下划线键名不能改；XML 走 XStream converter（单下划线键名、`overriddenstatus` 小写）。
- 真实 Eureka 2.0.6 的取消下线返回 `200`（不是 204），续约在脏时间戳更新时返回 `404` 让客户端重注册，这两点已按源码对齐。
- `instanceId` 含 `/` 时无法放进 URL 路径，不支持。
- 仅锁定 eureka-client 2.0.6；旧版 1.x 客户端的 XML/compact 细节未验证。

## 已验证

- 官方客户端回归：`EurekaClientE2ETest`（spring-cloud-starter-netflix-eureka-client 5.1.1 / eureka-client 2.0.6：注册、跨端口共享注册表、官方客户端拉取并发现第二个手工注册的实例、context 关闭时自动下线）。
- 管理 API 回归：`EurekaSimulatorTest`（索引端口实例列表、按 app/instanceId 删除实例并写入 DELETED 增量、`POST /reset` 清空注册表并写 DELETED 记录、统一错误体、OpenAPI `EurekaInstance`/`ErrorResponse` 组件与默认错误响应）。
- 协议级回归：`EurekaSimulatorTest`（JSON/XML 注册与查询、根包装与字段、续约/脏时间戳、状态覆盖与删除、metadata、取消、404/400、增量 ADDED/MODIFIED/DELETED 与全量 hash 一致、固定租约过期剔除、管理 API 仅在索引端口、`/api/overview` 与 `/llms.txt` 动态 Host）。

## 配置示例

```yaml
sim:
  plugins:
    eureka:
      enabled: true
      ports: [8761, 8762]
      lease-expiration-duration-seconds: 90
      eviction-interval-ms: 5000
      delta-retention-ms: 180000
```

客户端配置：

```yaml
spring:
  application:
    name: my-service
eureka:
  client:
    service-url:
      defaultZone: http://localhost:8761/eureka/
```

### 跨主机与客户端排障

- 客户端不在模拟器所在机器时，`defaultZone` 填模拟器机器 IP（如 `http://192.168.1.20:8761/eureka/` 或 `8762`；两个端口共享同一注册表），并放行入站连接。`eureka.instance.hostname` 决定本实例注册到注册表的地址；若其他机器的客户端要调用本实例，需填本机对外 IP，而不是 `127.0.0.1`。模拟器租约时长由 `sim.plugins.eureka.lease-expiration-duration-seconds` 决定，客户端侧的 `lease-expiration-duration-in-seconds` 不改变模拟器的剔除时间。
- 若客户端启动报 `No qualifying bean of type 'com.netflix.discovery.shared.transport.jersey.TransportClientFactories<?>'`，这是 Spring Cloud Netflix Eureka 5.1.1 的客户端传输条件冲突，不是模拟器拒绝注册：只要 classpath 上存在 Jersey 客户端（典型来源是同时引入的 `spring-cloud-starter-netflix-eureka-server` 带进来的 `eureka-client-jersey3` / Jersey 4），RestClient 传输会自动退让；只有 `@EnableEurekaServer` 生效（`EurekaServerMarkerConfiguration.Marker` 存在）时，Eureka Server 的自动配置才会补上 Jersey3 的 `TransportClientFactories`。当示例工程禁用/移除了内嵌 Eureka Server 但依赖仍在时就会缺这个 Bean。
  - 使用外部 Eureka 模拟器时，推荐移除 `spring-cloud-starter-netflix-eureka-server` 依赖以及对应的 `@EnableEurekaServer` 配置（只保留 `spring-cloud-starter-netflix-eureka-client`）。此时 Eureka 客户端默认走 RestClient，已验证可正常注册到模拟器。
  - 若暂不调整依赖，可设置 `eureka.client.jersey.enabled: false`（或 `-Deureka.client.jersey.enabled=false`），强制客户端切回 RestClient；保持与内嵌 Eureka Server 同时启用时还需自行确认 Server 端对 Jersey 客户端的依赖。
