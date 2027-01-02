# xxl-job-3 — XXL-JOB 手动触发型调度中心

## 定位与版本线

- 模拟 **XXL-JOB 3.4.2 调度中心（admin）线**，只提供**手动触发**能力：执行器注册/心跳/移除、触发下发、执行结果回调与触发记录查询。
- 官方客户端验证版本（仅 `testImplementation`，不进入运行时）：
  - `com.xuxueli:xxl-job-core:3.4.2`（`XxlJobSimpleExecutor` / `@XxlJob` / `XxlJobHelper`）
- 运行时只依赖 `:core` 与 Spring Boot 自带能力，不引入 `com.xuxueli`、数据库驱动、Netty 或 Gson；对外 HTTP 协议按 3.4.2 admin/core 源码实现。
- 模拟器只扮演 **admin**，不负责执行任务；执行器可以是真实的 3.4.2 executor 或任何实现相同 HTTP 协议的进程。
- 执行器注册表与触发记录都只保存在内存中，进程重启即丢失；不做集群/持久化。

## 配置项（`sim.plugins.xxl-job-3.*`）

| 配置 | 默认 | 说明 |
| --- | --- | --- |
| `enabled` | `true` | 打包即启用；`false` 时不监听端口、不注册管理页 |
| `port` | `8081` | Admin 数据面端口，执行器的 `xxl.job.admin.addresses` 指向此端口；`sim.port-offset` 会加到该端口 |
| `access-token` | `default_token` | 共享令牌。Admin 侧校验请求头 `XXL-JOB-ACCESS-TOKEN`（与官方一致）；调用执行器 `/run` 时发送同一请求头。**空字符串（或纯空白）表示不校验** |
| `executor-timeout-seconds` | `90` | 执行器存活阈值：`lastRegistryTime` 超过该秒数未刷新即视为下线（官方 `BEAT_TIMEOUT * 3 = 90`） |
| `executor-request-timeout-ms` | `3000` | 调用执行器 `POST /run` 的连接/读取超时（毫秒） |
| `wait-ms` | `3000` | `POST /api/plugins/xxl-job-3/trigger`（别名 `/api/xxl-job/trigger`）未传 `waitMs` 时的默认等待回调时长（毫秒） |
| `max-records` | `200` | 内存触发记录上限，超出后淘汰最旧记录（最小按 1 处理） |

示例（外置配置，随发行包整合时加入 `config/application.yml`）：

```yaml
sim:
  plugins:
    xxl-job-3:
      enabled: true
      port: 8081
      access-token: default_token
      executor-timeout-seconds: 90
      executor-request-timeout-ms: 3000
      wait-ms: 3000
      max-records: 200
```

## 端口与路由规划

插件只声明一个 HTTP 节点：`key=admin`、`role=admin`、`basePort=port`（默认 8081）。

| 端口 | 路由 | 用途 |
| --- | --- | --- |
| Admin 数据面端口（默认 8081） | `POST /api/registry`、`POST /api/registryRemove`、`POST /api/callback` | 执行器注册/心跳、移除、执行结果回调 |
| 索引端口（默认 1234） | `POST /api/plugins/xxl-job-3/trigger`、`GET /api/plugins/xxl-job-3/records`、`GET /api/plugins/xxl-job-3/records/{id}`、`DELETE /api/plugins/xxl-job-3/records`、`GET /api/plugins/xxl-job-3/executors`、`DELETE /api/plugins/xxl-job-3/executors/{address}`、`GET /pages/xxl-job-3/index.html` | 页面与自动化管理 API（标准前缀） |

管理 API 的规范前缀是 `/api/plugins/xxl-job-3/**`；历史前缀 `/api/xxl-job/**` 保留为兼容别名，两个前缀指向同一组控制器与行为。页面使用规范前缀。

端口隔离：

- 数据面三个 `/api/registry*`、`/api/callback` 只在 Admin 数据面端口应答；在索引端口访问返回 `404` JSON（`{"code":"not_found","message":"..."}`）。
- 管理 API 与页面只在索引端口应答；在 Admin 数据面端口由核心 `PortAccessFilter` 返回 `404`。

## 已实现 API 与行为

### 执行器侧协议（Admin 数据面端口）

所有协议失败均沿用官方 `OpenApiController` 约定：**HTTP 200 + `Response` JSON**；成功为 `{"code":200,"msg":"Success"}`，失败为 `{"code":500,"msg":"<原因>"}`（与 xxl-tool 2.5.0 `GsonTool` 输出一致，省略 null 字段）。

- **`POST /api/registry`**
  - body 为 3.4.2 `RegistryRequest`：`{"registryGroup":"EXECUTOR","registryKey":"<appName>","registryValue":"<address>"}`。
  - 校验顺序：请求体非空 → 令牌（配置非空时须与 `XXL-JOB-ACCESS-TOKEN` 完全相等，否则 `code=500,msg="The access token is wrong."`）→ 字段完整且 `registryGroup` 必须为 `EXECUTOR`（否则 `code=500,msg="Illegal Argument."`）。
  - 成功则 upsert `(appName, address)`：刷新 `lastRegistryTime`，保留首次 `registeredAt`；返回成功 Response。
- **`POST /api/registryRemove`**
  - 请求体与校验规则同上；存在则删除，不存在也返回成功（与官方一致）。
- **`POST /api/callback`**
  - body 为 `CallbackRequest` JSON 数组：`[{"logId":..,"logDateTim":..,"handleCode":200|500|502,"handleMsg":"..."}]`。
  - 按 `logId` 查找触发记录并更新结果；`logDateTim` 仅随官方字段保留，不参与查找。
  - 未知 `logId`、已被记录上限淘汰的记录、重复回调都返回成功但不覆盖已有终态（官方 admin 也是异步回调并忽略无效记录）。
  - 数组非法/非数组/令牌错误返回失败 Response，HTTP 仍为 200。

### 执行器存活判定

- 每次 `registry` 刷新该地址的 `lastRegistryTime`；`now - lastRegistryTime > executor-timeout-seconds * 1000` 视为过期。
- 过期执行器不会自动从注册表删除（无后台清理线程）；`GET /executors` 默认只返回存活项，`includeExpired=true` 返回全部注册项并为每项计算 `alive`。
- 同一 `appName` 下触发目标选择：未指定 `executorAddress` 时取**最早 `registeredAt` 的存活执行器**，同时间按地址排序；指定 `executorAddress` 时只在该地址仍存活时选中它，否则记录 `NO_EXECUTOR` 并在 `message` 中说明该地址不可用。只取一个执行器，不做失败重试/切换。

### 管理 API（仅索引端口）

以下路径均同时支持历史别名 `/api/xxl-job/**`（行为一致），文档、页面与示例使用 `/api/plugins/xxl-job-3/**`：

- **`POST /api/plugins/xxl-job-3/trigger`**
  - JSON body：`appName`（必填）、`jobHandler`（必填，兼容别名 `executorHandler`）、`executorParams`（可选，默认 `""`）、`waitMs`（可选，默认配置 `wait-ms`，限制 `0..10000`）、`jobId`（可选，正整数；默认由 `jobHandler` 哈希得到稳定值）、`executorAddress`（可选，指定目标执行器地址；须为存活状态且归一化后匹配）。
  - 缺少 `appName`/`jobHandler`、body 非 JSON 对象等参数错误：HTTP 400，`{"code":"bad_request","message":"..."}`；`waitMs` 会被夹到 `0..10000`。
  - 其余情况 HTTP 200，返回触发记录 JSON（即使状态为 `NO_EXECUTOR`/`REJECTED`/`FAILED`/`TIMEOUT`）。
  - `waitMs=0` 为异步模式：执行器接受后立即返回当前记录（通常为 `RUNNING`），后续通过记录查询轮询。
  - `waitMs>0`：同步等待回调，直到成功/失败/超时；等待超时记录变为 `TIMEOUT`，**晚到的回调仍会把记录更新为最终结果**（`message` 带 `(received after wait timeout)` 说明）。
- **`GET /api/plugins/xxl-job-3/records?limit=50&status=`**：返回最新在前的记录数组；`limit <= 0` 返回空数组，超过 `max-records` 按上限截断；可选 `status` 在分页前过滤（大小写不敏感匹配 `RUNNING`/`SUCCESS`/`FAILED`/`TIMEOUT`/`NO_EXECUTOR`/`REJECTED`），非法状态返回 400 `{"code":"bad_request","message":"..."}`。
- **`GET /api/plugins/xxl-job-3/records/{id}`**：返回单条记录；不存在（或已被上限淘汰）返回 HTTP 404 `{"code":"not_found","message":"..."}`。
- **`GET /api/plugins/xxl-job-3/executors?includeExpired=false`**：返回执行器数组，字段：`appName`、`address`、`alive`、`registeredAt`、`lastRegistryTime`、`ageMs`。默认只返回存活执行器（`alive=true`）；`includeExpired=true` 返回所有已注册执行器（含过期项，`alive=false`），供跨机测试清理失效实例。
- **`DELETE /api/plugins/xxl-job-3/executors/{address}?appName=`**（也支持 `DELETE /api/plugins/xxl-job-3/executors?address=...&appName=...`）：按地址删除注册项，可选 `appName` 限定应用。路径段使用不含 `/` 的地址形式（如 `127.0.0.1:9999`）；完整 URL（含 `/`）通过 `address` 查询参数传入，避免 Web 容器拒绝编码斜杠。地址归一化后匹配（补 `http(s)://`、小写、去尾斜杠），幂等返回 `{"deleted":N,"address":"归一化地址"}`，仅当传入 `appName` 时额外回显 `appName`。例如路径传 `127.0.0.1:9999` 或查询参数传 `http://127.0.0.1:9999/` 都返回 `address="http://127.0.0.1:9999"`。无需访问数据面 8081 或携带 accessToken。
- **`DELETE /api/plugins/xxl-job-3/records`**：不带 `status` 时清空全部触发记录；带 `status` 时只清理该状态的记录。返回 `{"deleted":<移除条数>}`；非法状态返回 400；不影响已注册执行器。
- **AI/CLI 文档**：`/llms.txt` 顶部给出 `indexUrl` 与统一“管理 API（Management APIs for AI/CLI）”章节，逐个列出方法、路径、请求头、请求/响应 JSON 示例与错误示例，并给出可复制 curl（触发并等待回调、executorHandler/jobId/executorAddress 示例、查询成功记录、清空记录、清理失效执行器）；`/api/manifest` 提供同构的 `managementApis`、`managementExamples`、`managementNotes`，`/api/openapi.json` 提供 OpenAPI 3.0.3 文档，`components.schemas` 含 `XxlJobExecutor`、`XxlJobTriggerRequest`、`XxlJobTriggerRecord` 与公共 `ErrorResponse`，触发记录结构不再在多个 operation 内联重复。HTML 页面仅面向人类使用。

### 触发记录字段

`id` 与 `logId` 取同一值（时间种子 + 原子递增的 64 位整数，线程安全且单进程唯一）；`records/{id}` 中的 `id` 即 `logId`。

| 字段 | 说明 |
| --- | --- |
| `id` / `logId` | 触发记录标识，也是发送给执行器的 `logId` 与回调匹配键 |
| `appName` | 目标执行器应用名 |
| `jobHandler` | 目标 JobHandler（BEAN 模式） |
| `executorParams` | 传给执行器的参数，默认 `""` |
| `executorAddress` | 实际选中的执行器地址；`NO_EXECUTOR` 时为 `null` |
| `jobId` | 发送给执行器的 jobId（默认先按 handler 哈希） |
| `status` | `RUNNING` / `SUCCESS` / `FAILED` / `TIMEOUT` / `NO_EXECUTOR` / `REJECTED` |
| `message` | 当前状态的可读说明（触发/接受/拒绝/失败原因、超时或迟到回调说明） |
| `result` | 执行器回调的 `handleMsg`（未回调时为 `null`） |
| `handleCode` | 回调 `handleCode`（200/500/502 等；未回调时为 `null`） |
| `createdAt` / `updatedAt` | 创建/最近更新时间（epoch 毫秒） |
| `callbackAt` | 回调接收时间（epoch 毫秒；未回调时为 `null`） |

### 记录状态说明

| 状态 | 触发条件 | 是否终态 |
| --- | --- | --- |
| `NO_EXECUTOR` | 触发时无该 `appName` 的存活执行器；记录仍会保存并可查询 | 是 |
| `RUNNING` | 执行器 `/run` 返回 `Response.code=200`（已接受触发），尚未收到回调；`waitMs=0` 时立即返回此状态 | 否（等待回调） |
| `REJECTED` | 执行器 `/run` 返回非 200 的 `Response`（如 `job handler [...] not found.`）；`message` 包含 code 与执行器 msg | 是 |
| `FAILED` | 调用 `/run` 连接失败、HTTP 非 2xx、响应非合法 JSON；或回调 `handleCode=500` | 是 |
| `SUCCESS` | 回调 `handleCode=200` | 是 |
| `TIMEOUT` | 等待 `waitMs` 后仍无回调（等待超时，可被迟到回调覆盖）；或回调 `handleCode=502` | 等待超时时否；回调 502 时为是 |

回调状态映射：`200 -> SUCCESS`，`500 -> FAILED`，`502 -> TIMEOUT`，其他非 200 `handleCode` 记为 `FAILED` 并保留 `handleCode`/`result`。首个回调优先；已收到回调的记录忽略后续重复回调。

### 发给执行器的触发协议（3.4.2 `TriggerRequest`）

向选中执行器地址的 `POST {address}/run` 发送 JSON（地址末尾 `/` 会自动归一化）：

```json
{
  "jobId": 123456789,
  "executorHandler": "demoJobHandler",
  "executorParams": "hello",
  "executorBlockStrategy": "SERIAL_EXECUTION",
  "executorTimeout": 0,
  "logId": 1767260000001,
  "logDateTime": 1767260000001,
  "glueType": "BEAN",
  "glueSource": "",
  "glueUpdatetime": 0,
  "broadcastIndex": 0,
  "broadcastTotal": 1
}
```

- 请求头：`Content-Type: application/json`；配置了非空 `access-token` 时附带 `XXL-JOB-ACCESS-TOKEN: <token>`。
- `executorTimeout` 恒为 `0`（不限制执行时长）；`executorBlockStrategy` 恒为 `SERIAL_EXECUTION`；`glueType` 恒为 `BEAN`、`glueSource=""`；`broadcastIndex=0`、`broadcastTotal=1`。
- 执行器返回 `/run` 响应体为 `Response` JSON：`code=200` 视为接受，其他 code 视为 `REJECTED`。

## 管理页面

- 地址：`http://<index-host>:<index-port>/pages/xxl-job-3/index.html`（默认 `http://localhost:1234/pages/xxl-job-3/index.html`）。
- 内容：
  - 已注册执行器表（appName、address、存活、最近心跳/年龄、注册时间），可一键填入 appName；每 5 秒自动刷新。
  - 手动触发表单：appName、JobHandler、executorParams、waitMs（0-10000，默认 3000），点击“触发一次”调用 `POST /api/plugins/xxl-job-3/trigger` 并展示返回记录与新记录详情。
  - 触发记录表（状态、logId、执行器、JobHandler、参数、结果/消息、时间），每 2 秒自动轮询 `GET /api/plugins/xxl-job-3/records?limit=50`，晚到回调会自动刷新为最终状态；也支持手动刷新与查看单条记录详情。
- 静态资源位于 `META-INF/resources/pages/xxl-job-3/index.html`，只在索引端口提供。

## 执行器接入示例

### 依赖

Maven：

```xml
<dependency>
  <groupId>com.xuxueli</groupId>
  <artifactId>xxl-job-core</artifactId>
  <version>3.4.2</version>
</dependency>
```

Gradle：

```groovy
implementation 'com.xuxueli:xxl-job-core:3.4.2'
```

### 执行器配置（`application.properties`）

```properties
xxl.job.admin.addresses=http://<mw-in-one-host>:8081
xxl.job.admin.accessToken=default_token
xxl.job.admin.timeout=3

xxl.job.executor.enabled=true
xxl.job.executor.appname=my-executor
# 同机可留空/127.0.0.1；跨机时客户端应声明 mw-in-one 所在机器可访问的实际地址
xxl.job.executor.ip=
# 可选：显式声明完整注册地址（非空优先于 ip:port），例如 http://10.0.0.8:9999/
# xxl.job.executor.address=http://10.0.0.8:9999/
xxl.job.executor.port=9999
xxl.job.executor.logpath=./logs/xxl-job
xxl.job.executor.logretentiondays=7
```

`xxl.job.executor.port` 需与模拟器 Admin 端口（默认 8081）和索引端口（默认 1234）不同；执行器地址按 `xxl.job.executor.address`（非空时优先）或 `http://<ip>:<port>/` 注册。3.4.2 客户端源码中 `ip` 留空时用 `IPTool.getIp()` 自动探测本机网卡地址，因此跨机部署不需要 mw-in-one 与客户端同机：只要 `admin.addresses` 指向 mw-in-one 的 Admin 数据面端口，并让客户端声明 mw-in-one 所在网络能访问到的实际 IP/地址即可。注册值为 loopback（`127.*`、`localhost`、`::1`）时模拟器会记录一次 WARN 日志，提示该地址仅在同机场景可用。

### 注册执行器（Spring Boot）

```java
@Configuration
public class XxlJobConfig {

    @Value("${xxl.job.admin.addresses}")
    private String adminAddresses;
    @Value("${xxl.job.admin.accessToken}")
    private String accessToken;
    @Value("${xxl.job.admin.timeout}")
    private int timeout;
    @Value("${xxl.job.executor.appname}")
    private String appname;
    @Value("${xxl.job.executor.ip}")
    private String ip;
    @Value("${xxl.job.executor.port}")
    private int port;
    @Value("${xxl.job.executor.logpath}")
    private String logPath;
    @Value("${xxl.job.executor.logretentiondays}")
    private int logRetentionDays;

    @Bean
    public XxlJobSpringExecutor xxlJobExecutor() {
        XxlJobSpringExecutor executor = new XxlJobSpringExecutor();
        executor.setAdminAddresses(adminAddresses);
        executor.setAccessToken(accessToken);
        executor.setTimeout(timeout);
        executor.setAppname(appname);
        executor.setIp(ip);
        executor.setPort(port);
        executor.setLogPath(logPath);
        executor.setLogRetentionDays(logRetentionDays);
        return executor;
    }
}
```

无 Spring 环境可使用 `XxlJobSimpleExecutor` 并通过 `setXxlJobBeanList(...)` 传入带 `@XxlJob` 方法的 bean。

### JobHandler

```java
@Component
public class DemoJobHandler {

    @XxlJob("demoJobHandler")
    public void execute() throws Exception {
        String param = XxlJobHelper.getJobParam();
        XxlJobHelper.log("param={}", param);
        if (param != null && param.contains("fail")) {
            XxlJobHelper.handleFail("bad param: " + param);
            return;
        }
        XxlJobHelper.handleSuccess("done:" + param);
    }
}
```

## curl 示例

假设索引端口为默认 `1234`，Admin 数据面端口为默认 `8081`。

手动触发并等待回调（`waitMs` 最长 10000）：

```bash
curl -s -X POST 'http://localhost:1234/api/plugins/xxl-job-3/trigger' \
  -H 'Content-Type: application/json' \
  -d '{"appName":"my-executor","jobHandler":"demoJobHandler","executorParams":"hello","waitMs":3000}'
```

异步触发（`waitMs=0`，随后轮询记录）：

```bash
curl -s -X POST 'http://localhost:1234/api/plugins/xxl-job-3/trigger' \
  -H 'Content-Type: application/json' \
  -d '{"appName":"my-executor","jobHandler":"demoJobHandler","executorParams":"hello","waitMs":0}'
```

查询存活执行器、记录列表与单条记录：

```bash
curl -s 'http://localhost:1234/api/plugins/xxl-job-3/executors'
curl -s 'http://localhost:1234/api/plugins/xxl-job-3/executors?includeExpired=true'
curl -s 'http://localhost:1234/api/plugins/xxl-job-3/records?limit=20'
curl -s 'http://localhost:1234/api/plugins/xxl-job-3/records/<id>'
```

直接模拟执行器注册（使用与配置一致的访问令牌）：

```bash
curl -s -X POST 'http://localhost:8081/api/registry' \
  -H 'Content-Type: application/json' \
  -H 'XXL-JOB-ACCESS-TOKEN: default_token' \
  -d '{"registryGroup":"EXECUTOR","registryKey":"my-executor","registryValue":"http://127.0.0.1:9999/"}'
```

> 手动注册示例中的 `http://127.0.0.1:9999/` 仅适用于执行器与 mw-in-one 同机。跨机时应填写客户端声明/可达的实际地址（如 `http://10.0.0.8:9999/`）；平台发现注册值为 loopback 时会打印一次 WARN 日志。

指定执行器地址触发一次（多实例共享 appName 时避免落到最早注册的实例），并清理失效执行器：

```bash
curl -s -X POST 'http://localhost:1234/api/plugins/xxl-job-3/trigger' \
  -H 'Content-Type: application/json' \
  -d '{"appName":"my-executor","executorHandler":"demoJobHandler","jobId":123456789,"executorAddress":"http://127.0.0.1:9999/","waitMs":3000}'
curl -s -X DELETE 'http://localhost:1234/api/plugins/xxl-job-3/executors/127.0.0.1:9999?appName=my-executor'
curl -s -X DELETE 'http://localhost:1234/api/plugins/xxl-job-3/executors?address=http%3A%2F%2F127.0.0.1%3A9999%2F&appName=my-executor'
```

## 明确不做 / 已知限制

- 不做 cron/定时调度、任务列表/分组管理、数据库（MySQL）持久化、执行日志归档与日志查询。
- 不做 GLUE（在线源码/脚本）模式；不实现路由策略全家桶（默认选最早注册的存活执行器，可用 `executorAddress` 显式指定单个存活实例）；不实现阻塞策略细分（始终下发 `SERIAL_EXECUTION`）、分片广播、子任务、失败告警。
- 不提供 admin 的其它 open API、执行器 `kill`/`idleBeat`/`log` 调用、登录/SSO、TLS。
- 执行器与触发记录只存在内存中；重启全部丢失。记录达到 `max-records` 后最旧记录被淘汰，此后到达的回调会被忽略。
- 访问令牌只是共享明文串的相等校验，不提供签名/权限模型；空字符串禁用校验。
- 触发目标选择不重试、不切换到下一个执行器；执行器注册心跳间隔由官方客户端决定（默认 30 秒），存活判定使用固定超时阈值。
- `waitMs` 等待超时只表示“尚未收到回调”，不代表执行器没有执行；迟到回调会覆盖 `TIMEOUT` 为最终结果（可从 `message` 中看到迟到说明）。
- 管理 API 与数据面接口按端口严格隔离（见“端口与路由规划”），索引端口不提供执行器注册/回调接口。
- 执行器地址由客户端注册时声明；平台不校验地址可达性，loopback（`127.*`/`localhost`/`::1`）仅在同机部署时有效并会打印一次 WARN。跨机部署时请让客户端声明 mw-in-one 所在网络可访问的 IP 或 `xxl.job.executor.address`。

## 已验证客户端与测试用例

模块测试位于 `plugins/xxl-job-3/src/test/java/io/mwone/plugins/xxljob/`，使用独立测试应用 `XxlJobTestApplication` + `TestPorts` 动态分配端口；不依赖真实 xxl-job-admin/MySQL。

官方客户端回归（`XxlJobExecutorE2ETest`，`com.xuxueli:xxl-job-core:3.4.2` 的 `XxlJobSimpleExecutor` + `@XxlJob`）：

1. `officialExecutorRegistersTriggersSuccessAndFailAndIsRemovedOnShutdown`：执行器注册后可在 `/api/plugins/xxl-job-3/executors`（兼容 `/api/xxl-job/executors`）查到；触发带参 `demoJobHandler` 得到 `SUCCESS` 且执行器实际收到参数；`failJobHandler`（`XxlJobHelper.handleFail`）得到 `FAILED`；未知 `appName` 得到 `NO_EXECUTOR`；关闭执行器（触发 `/api/registryRemove`）后不再存活。
2. `officialExecutorLateCallbackAfterWaitTimeoutUpdatesRecordToFinalResult`：慢 handler 在 `waitMs` 内未回调得到 `TIMEOUT`，随后官方回调到达，记录更新为 `SUCCESS` 并保留 `late:<param>` 结果。
3. `wrongAccessTokenIsRejectedByAdminAndExecutorNeverBecomesAlive`：执行器使用错误令牌时注册被 Admin 拒绝，不会出现在存活列表。

协议/页面回归（`XxlJobSimulatorTest`）：

1. `registryValidatesTokenGroupRemovesEntriesAndExpiresStaleHeartbeats`：registry/registryRemove 的令牌校验、缺失字段与非 `EXECUTOR` 组失败 Response、注册/列表/移除、`lastRegistryTime` 超过 `executor-timeout-seconds` 后默认列表排除、`includeExpired=true` 保留 `alive=false` 并可经索引端口按地址删除。
2. `triggerSendsProtocolFieldsHandlesCallbacksRejectionsFailuresAndLateResults`：触发参数校验 400 统一错误体、`NO_EXECUTOR`、发给执行器的 `TriggerRequest` 全字段与访问令牌/Content-Type、`waitMs=0` 异步 `RUNNING`、回调 `SUCCESS`/重复忽略/502 映射 `TIMEOUT`、等待超时 `TIMEOUT` 与迟到回调更新、执行器非 200 Response -> `REJECTED`、连接失败 -> `FAILED`、非法回调校验。
3. `recordsAreNewestFirstCappedAndQueryable`：`max-records` 上限淘汰、最新在前、`limit` 截断与 0 值、单条查询与 404。
4. `managementApisPagesAndDataPlaneRoutesArePortIsolated`：管理 API/页面仅在索引端口、Admin 端口拒绝管理 API 与页面、数据面接口仅在 Admin 端口（索引端口 404）。
5. `presentationExposesAdminAddressExecutorSnippetsAndPage`：`/api/overview` 与 `/llms.txt` 暴露 `xxl.job.admin.addresses`、执行器配置/触发片段、管理页路径与节点角色/端口。
6. `recordsSupportStatusFilterCleanupAndAiDocs`：`status` 过滤（分页前过滤/大小写不敏感/非法值 400）、按状态与全量清理记录、`managementApis`/OpenAPI `components.schemas`/`llms.txt` 文档与 curl 示例。
7. `triggerSupportsExecutorAddressAliasAndExecutorCleanup`：多实例同 `appName` 下缺省落最早注册实例、`executorAddress` 精确选择、`executorHandler` 别名与 `jobId` 透传、未知地址 `NO_EXECUTOR`、规范/历史前缀等价、按地址删除执行器（可选 `appName`）。

令牌关闭回归（`XxlJobTokenDisabledTest`）：

1. `blankAccessTokenDisablesValidationOnRegistryRemoveAndCallback`：`access-token` 为空时，registry/registryRemove/callback 不带请求头或携带任意令牌均可通过。
