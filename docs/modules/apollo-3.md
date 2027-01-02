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

- 页面：`/pages/apollo-3/index.html`（索引页提供入口）。左侧列出已发布配置，点击条目会读取详情并回填右侧表单（appId/cluster/namespace/content/releaseKey）；页面上的“删除配置”按钮经确认后调用单条 DELETE 接口，成功后刷新列表并回到新建状态。
- `GET /api/plugins/apollo-3/configs`：配置摘要列表（按 appId/cluster/namespace 排序），字段为 `appId`、`cluster`、`namespace`、`format`、`formatName`、`size`、`releaseKey`、`updatedAt`；**不返回 `content`**，读取正文走详情接口。
- `GET /api/plugins/apollo-3/configs/{appId}/{cluster}/{namespace}`：精确读取（不回退 `default` 集群）配置详情，含 `content` 与发布元数据；不存在返回 404 `{"code":"not_found","message":"配置不存在"}`，非法 token/参数返回 400 `{"code":"bad_request","message":"..."}`。
- `PUT /api/plugins/apollo-3/configs/{appId}/{cluster}/{namespace}`：保存并发布（新建或覆盖）。body 为 `{"content":"...","format":"..."}`；`content` 省略/null 按空字符串处理，可选 `format` 为 `properties|yaml|yml|json|txt|xml`，省略时按 namespace 后缀判定。返回新 releaseKey；发布后立即唤醒匹配的长轮询。
- `DELETE /api/plugins/apollo-3/configs/{appId}/{cluster}/{namespace}`：从内存与持久化文件删除精确配置，便于测试隔离。幂等：不存在时仍返回 200，`{"deleted":false,...}`；删除会递增通知序号并立即唤醒匹配的长轮询等待者，之后数据面读取返回 404，再发布会产生新的 releaseId/releaseKey。
- `DELETE /api/plugins/apollo-3/configs?appId=...&cluster=...&namespace=...`：批量删除，`appId` 必填，`cluster`/`namespace` 可选（省略表示该 app 下所有集群/命名空间）；只写盘一次、对每个被删配置各推进一次通知并唤醒匹配等待者。返回 `{"deleted":<条数>,"configs":[{appId,cluster,namespace}...]}`，无匹配时 `deleted=0, configs=[]` 且仍返回 200。
- `POST /api/plugins/apollo-3/configs/{appId}/{cluster}/{namespace}/reset`：重置配置并唤醒客户端。将目标配置发布为空内容（`content=""`，不影响 `format`）并递增 releaseKey，匹配的长轮询立即返回新 notificationId；这是让运行中的 Apollo 客户端清空缓存值的推荐测试隔离动作（官方 2.6.0 客户端收到配置 404 时保留旧缓存，单纯 DELETE 只能唤醒等待者但不会清空客户端已有值）。幂等；不存在时会新建一条空配置并分配新的 releaseId/releaseKey。管理文档中的 200 示例即 `content=""`、`size=0`。
- 格式判定：无后缀或 `.properties` 结尾为 properties；`.yaml`/`.yml`/`.json`/`.txt`/`.xml` 为原文文件命名空间；其他后缀按 properties 处理。namespace 尾部的 `.properties` 会被归一化（`application` 与 `application.properties` 指向同一配置）。
- properties 解析：`#`/`!` 开头为注释；首个未转义的 `=`、`:` 或空白分隔 key/value；行尾 `\` 续行；支持 `\t`/`\n`/`\r`/`\f`/`\uXXXX` 转义；重复 key 后值覆盖前值。文件命名空间不校验语法，数据面按 `configurations.content` 原文返回。
- releaseKey：`<updatedAt epoch 毫秒>-<content 的 SHA-256 前 16 位小写十六进制>-<releaseId>`；releaseId 为进程内全局递增序号（从持久化文件恢复）。相同内容再次发布也会产生新 releaseKey。
- 长轮询通知：发布成功后，匹配的 `GET /notifications/v2` 等待请求立即收到 `[{"namespaceName","notificationId"}]`；无变化到超时返回 304（默认 60s）。删除单个/批量配置也会推进通知并唤醒等待者；等待者重新拉取会得到 404，客户端是否清空本地缓存取决于客户端实现（Apollo Java 2.6.0 会保留旧值，因此清空客户端值应使用 `PUT` 空内容或 `POST .../reset`）。
- 命名空间字符限制：`appId`/`cluster`/`namespace` 均匹配 `[A-Za-z0-9._-]+`，长度 ≤ 128；内容 ≤ 2MB。
- AI/CLI 文档：`/llms.txt` 顶部给出 `indexUrl` 与统一“管理 API（Management APIs for AI/CLI）”章节，包含每个接口的方法、路径、请求头、请求/响应 JSON 示例与错误示例，以及 3 条可复制的 curl；`/api/manifest` 提供同构的 `managementApis`、`managementExamples`、`managementNotes`，`/api/openapi.json` 提供 OpenAPI 3.0.3 文档。HTML 页面仅面向人类使用。

### 本地持久化

- 每次发布或删除都会把全部配置原子写入 `<data-dir>/configs.json`（先写临时文件再替换），包含 `appId`、`cluster`、`namespace`、`format`、`content`、`releaseKey`、`releaseId`、`updatedAt`；删除写盘失败会回滚内存删除。旧文件没有 `format` 字段时按 namespace 后缀推断。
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
- 删除配置后通知已被唤醒，但官方 Java 客户端拉取配置收到 404 时仍保留本地旧缓存；测试中若希望客户端真正读到空值，请调用 `POST .../reset`（发布空内容并唤醒）或 `PUT` 空内容，而不是只依赖 `DELETE`。

## 管理 API 错误与 OpenAPI

- 管理 API 统一错误体为 `{"code":"bad_request|not_found|internal_error","message":"..."}`。`DELETE`/`POST reset` 的写盘失败返回 500 `internal_error`，参数或 token 非法返回 400 `bad_request`，不存在的精确配置读取返回 404 `not_found`。
- `/api/openapi.json` 的 `components.schemas` 包含公共 `ErrorResponse` 以及 Apollo 的 `ApolloConfigSummary`、`ApolloConfigDetail`（trigger/request 等结构同理在各自插件文档中复用），各 operation 的 400/404/500 响应引用这些 schema 并提供示例；`servers[0].url` 按当前请求 Host/转发头动态生成。

## 已验证

- 官方客户端回归：`ApolloClientE2ETest`（apollo-client 2.6.0：meta 发现 → properties 读取 → 长轮询推送刷新 → YAML `ConfigFile` 内容及更新）。
- Spring Boot 启动链路回归：`ApolloSpringBootstrapE2ETest`（Spring Boot 4.2.1 + `apollo-client` 2.6.0：`app.id`、`apollo.meta`、`apollo.bootstrap.enabled/eagerLoad/namespaces` 写在 Spring 配置中，启动 Bean 内调用 `ConfigService.getConfig("application")` 能拿到远程配置且 `ConfigSourceType != NONE`）。
- 协议级回归：`ApolloSimulatorTest`（多 Config 端口共享、304、404/400、default 集群回退、`.properties` 归一化、长轮询立即返回与超时 304、DELETE/reset 唤醒长轮询、批量删除、统一错误体、`/services` 动态 Host、管理 API 仅在索引端口、管理页静态资源（页面脚本不含 NUL 属性字符、含删除按钮与 DELETE 调用）、OpenAPI `components.schemas`/错误响应/动态 servers、`managementApis`/`llms.txt` curl 示例）。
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
