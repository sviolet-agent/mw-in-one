# apollo-3 — Apollo 配置中心模拟模块

## 定位与版本线

- 模拟 Apollo **Config Service / Admin Service**（服务端 3.1.0 协议线），供本地开发和 AI Web Coding 使用。
- 官方客户端验证版本：`com.ctrip.framework.apollo:apollo-client:2.6.0`（Apollo 服务端 3.1.0 默认依赖 apollo-java 2.5.x，2.6.0 是其兼容升级版；客户端库只作为测试依赖）。
- 不启动 Portal、不连 MySQL；已发布的配置默认持久化到本地 `data/apollo/configs.json`（重启自动加载），管理界面由索引服务器提供。

## 配置项（`sim.plugins.apollo-3.*`）

| 配置 | 默认 | 说明 |
| --- | --- | --- |
| `enabled` | `true` | 打包即启用；`false` 时不监听端口、不显示 |
| `data-dir` | `data/apollo` | 本地持久化目录（`configs.json`）；相对路径按进程工作目录解析；留空则仅内存保存 |
| `config-service-ports` | `[8080]` | Config Service 端口列表，可多个；共享同一份配置 |
| `admin-service-ports` | `[8090]` | Admin Service 端口列表；仅提供 `/services/*` 元数据发现 |
| `long-poll-timeout-ms` | `60000` | `/notifications/v2` 挂起超时；超时返回 304 |

全局 `sim.port-offset` 会加到以上所有插件端口；`sim.advertised-host` 可强制地址主机名。

## 已实现接口与特性

### 数据面（Config Service 端口：`/configs`、`/notifications`、`/services`）

- `GET /configs/{appId}/{cluster}/{namespace}`（参数 `releaseKey`、`dataCenter`、`ip`、`label`）：
  - 命中当前 releaseKey 返回 `304`；不存在返回 `404`（JSON 错误体）。
  - `cluster` 不存在时回退到 `default` 集群。
  - properties 命名空间（无后缀或 `.properties` 后缀）把文本解析为 `configurations` 键值 Map；解析支持注释 `#`/`!`、`=`/`:`/空白分隔、续行和反斜杠转义。
  - 文件命名空间（`.yaml` / `.yml` / `.json` / `.txt` / `.xml`）把原文放在 `configurations.content`。
  - 请求的 `.properties` 后缀会被归一化（`application` 与 `application.properties` 是同一份配置），响应 `namespaceName` 保留客户端请求的原名。
  - 返回字段：`appId`、`cluster`（实际命中集群）、`namespaceName`、`configurations`、`releaseKey`。
- `GET /notifications/v2?appId=&cluster=&notifications=[...]`：
  - 发布后对匹配的等待请求立即返回 `[{"namespaceName","notificationId"}]`；无变化到达超时返回 `304`。
  - 使用 Servlet 异步（`DeferredResult`），不占用 Tomcat 工作线程。
  - 通知 id 全局单调递增；长轮询同时监听 `default` 集群回退；`dataCenter`/`ip` 不参与语义。
  - 非法 `notifications` 返回 400。
- `GET /services/config`、`GET /services/admin`、`GET /services/meta`（空数组）：Meta 发现接口，地址主机按当前访问 Host/转发头动态生成，`/services/config` 返回全部 Config Service 端口，`/services/admin` 返回全部 Admin Service 端口。

### Admin Service 端口

- 只开放 `/services/*`（与 Config Service 端口返回内容一致）；不实现 Admin Service 写接口（配置发布走索引页管理 API）。

### 管理面（仅在索引端口）

- 页面：`/pages/apollo-3/index.html`（索引页提供入口）。
- `GET /api/plugins/apollo-3/configs`：配置列表。
- `GET /api/plugins/apollo-3/configs/{appId}/{cluster}/{namespace}`：读取配置原文与 releaseKey。
- `PUT /api/plugins/apollo-3/configs/{appId}/{cluster}/{namespace}`，body `{"content":"..."}`：保存并发布（新建或覆盖），返回新 releaseKey；发布后立即唤醒匹配的长轮询。
- 命名空间字符限制：`[A-Za-z0-9._-]+`，长度 ≤ 128；内容 ≤ 2MB。

### 本地持久化

- 每次发布都会把全部配置原子写入 `<data-dir>/configs.json`（先写临时文件再替换），包含 `appId`、`cluster`、`namespace`、`content`、`releaseKey`、`releaseId`、`updatedAt`。
- 启动时自动读取该文件并恢复配置与 release 序号；文件不存在时以空配置启动。文件损坏时记录告警并忽略损坏项，不会阻止启动。
- 索引页/管理 API 的发布操作与磁盘写入一致：写盘失败会回滚本次内存变更并返回错误，不会出现“页面成功但磁盘未保存”的情况。
- `data-dir` 留空可恢复纯内存模式；删除 `configs.json` 即可清空已持久化配置。

## 明确不做

- MySQL、Apollo Portal、多环境（env）、多环境配置复制、发布历史/回滚、灰度发布、审批、权限、密钥签名。
- 公共命名空间（public namespace）、`dataCenter`/`label` 维度配置、增量同步（`configSyncType=IncrementalSync`）。
- Admin Service 业务接口（`/apps`、`/releases` 等）、`/configfiles/...` 系列端点。
- MySQL/Portal 级持久化与历史版本：只保存当前最新配置快照，不保存发布历史。

## 已知限制 / 沿用注意点

- namespace 不支持包含 `/`（客户端/服务端路径按单段处理）；`appId`/`cluster`/`namespace` 区分大小写。
- 文件命名空间不做语法校验，原文保存与返回。
- 长轮询默认 60s，必须小于 Apollo 客户端 90s 的读超时，否则客户端会周期性超时重试。
- 未实现增量同步：响应不带 `configSyncType`，客户端按全量同步处理。

## 已验证

- 官方客户端回归：`ApolloClientE2ETest`（apollo-client 2.6.0：meta 发现 → properties 读取 → 长轮询推送刷新 → YAML `ConfigFile` 内容及更新）。
- Spring Boot 启动链路回归：`ApolloSpringBootstrapE2ETest`（Spring Boot 4.2.1 + `apollo-client` 2.6.0：`app.id`、`apollo.meta`、`apollo.bootstrap.enabled/eagerLoad/namespaces` 写在 Spring 配置中，启动 Bean 内调用 `ConfigService.getConfig("application")` 能拿到远程配置且 `ConfigSourceType != NONE`）。
- 协议级回归：`ApolloSimulatorTest`（多 Config 端口共享、304、404/400、default 集群回退、`.properties` 归一化、长轮询立即返回与超时 304、`/services` 动态 Host、管理 API 仅在索引端口、管理页静态资源）。
- 持久化回归：`ApolloConfigStorePersistenceTest`（发布后重启加载、releaseKey/releaseId/updatedAt 保持、YAML 命名空间、重启后序号递增、空 `data-dir` 纯内存）。

## 配置示例

```yaml
sim:
  plugins:
    apollo-3:
      enabled: true
      data-dir: data/apollo
      config-service-ports: [8080, 8081]
      admin-service-ports: [8090]
      long-poll-timeout-ms: 60000
```

客户端连接片段：

```properties
app.id=my-app
apollo.meta=http://localhost:8080
```

或在 JVM 上指定：`-Dapp.id=my-app -Dapollo.meta=http://localhost:8080`。

### 跨主机访问与排障

- 客户端和模拟器不在同一台机器时，`apollo.meta` 必须填**客户端能访问到的模拟器地址**，例如 `http://192.168.1.20:8080`（不要用 `localhost`）；同时放行对应端口的入站连接。Config Service（默认 8080）、Admin Service（默认 8090）和索引端口（默认 1234）都能响应 `/services/config`，客户端发现到的 Config Service 地址主机取自请求的 `Host` 头；若经过端口转发/NAT 让 Host 不等于客户端可达地址，用 `sim.advertised-host` 强制指定对外主机名/IP。
- 可用 `curl http://<模拟器IP>:8080/services/config` 确认返回的 `homepageUrl` 是客户端可达地址，再 `curl http://<模拟器IP>:8080/configs/<appId>/<cluster>/<namespace>` 确认返回 200 及 `configurations`。请求未到达模拟器时模拟器不会打印任何 Apollo 日志；请求到达但未命中配置时模拟器会打印 `Apollo 配置未找到: appId=..., cluster=..., namespace=...` 及当前已发布的配置列表；启动时还会打印已加载的持久化文件路径与条数（默认 `<工作目录>/data/apollo/configs.json`）。
- `ConfigSourceType.NONE` 的含义是客户端首次远程拉取失败且没有本地缓存（例如地址不可达、404、`apollo.meta` 未生效）。可在客户端启动日志中查找 `Located meta services from apollo.meta configuration: ...`（确认实际 meta 地址）和 `Load Apollo Config failed - appId: ..., cluster: ..., namespace: ..., url: ...`（确认实际请求 URL）。使用其他项目脚手架时注意检查其 `apollo-env.properties` 的 `dev.meta/fat.meta/...` 是否仍指向外部演示服务；修改资源文件后需要重新构建，避免运行旧的 `build/resources` 或旧 jar。
