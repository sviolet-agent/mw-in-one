# mw-in-one 迭代开发约束（公共提示词）

本文件是后续所有迭代会话的统一规范，长期有效。`AGENTS.md` 属于用户私有文件，**不要修改**；需要项目级约束时只写本文件。

## 项目是什么

面向本地开发（框架开发、借助 AI 的 Web Coding）的轻量**单进程**中间件模拟平台：
一个 Spring Boot 应用（JDK 17+ / Spring Boot 4.2.1）暴露多个端口，用协议级模拟替代启动多个真实中间件。
**模拟的是客户端眼中的服务端**：不搬原中间件核心代码、不做生产级功能、不做磁盘持久化（配置中心可选内存/文件）。

## 硬性约束

1. **锁定版本**：每个插件只承诺文档中列出的客户端/服务端版本线，不追求跨版本兼容；协议代际变化另起模块。
2. **官方客户端只能进测试依赖**：不得出现在任何模块的运行时 classpath / fat jar 中。`./gradlew verifyRuntimeDependencies` 会拦截常见官方客户端 group；引入新客户端时把它加到 `build.gradle` 的黑名单里。
3. **先规格后实现**：每个模块开工前先确认已验证客户端版本、接口/命令/请求码白名单、明确不做清单，并写进 `docs/modules/<id>.md`。
4. **不支持的操作必须返回协议标准错误**（Redis 错误串、HTTP 4xx、gRPC UNIMPLEMENTED 等），不得静默成功或挂起。
5. **集群只做地址级**：多端口/多节点共享一份内存状态，不做复制、选主、故障转移、集群内部通信；页面与 `/llms.txt` 必须写明。
6. **插件契约**：插件是 `java-library` 模块，通过 `META-INF/spring/org.springframework.boot.autoconfigure.AutoConfiguration.imports` 注册 `@AutoConfiguration`；开关统一为 `sim.plugins.<id>.enabled`（打包即默认启用）。
7. **接口与地址**：插件只声明端口规划（`PluginPlan`）和展示（`PluginPresentation`）；地址的主机名由核心按请求 Host/转发头动态生成，配置 `sim.advertised-host` 可强制覆盖；端口可整体加 `sim.port-offset`。管理 API 只挂在索引端口，数据面端口由核心过滤器隔离。
8. **新增协议能力必须附官方客户端回归测试**；能用真实客户端断言的行为不靠 curl 猜测。
9. **交付物干净**：会话过程记录、抓包、临时脚本、日志只进 `.harness-temp/`（已 gitignore）；交付文档写长期结论，不写会话过程。只有真正影响后续迭代的大坑才写进模块文档。
10. **一个模块一次迭代**：完成实现、回归测试、模块文档、`ROADMAP.md` 状态更新后提交一次。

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

## 开发与验证命令

```bash
./gradlew --no-daemon :app:bootJar              # fat jar -> apps/app/build/libs/mw-in-one.jar
./gradlew --no-daemon :app:dist                 # 发行目录（jar+脚本+配置+文档）
./gradlew --no-daemon :app:bootJar -PmwPlugins=apollo-3,eureka   # 条件打包：只打入选插件
./gradlew --no-daemon test                      # 单测 + 官方客户端回归（各模块自启模拟端）
./gradlew --no-daemon verifyRuntimeDependencies # 运行时依赖校验
```

- 构建/测试命令用短超时（几十秒）先看输出；需要长时间运行的进程用后台作业，不要用 `&` 让调用挂住。
- Windows 本地 Bash：`MSYS_NO_PATHCONV=1 ./gradlew --no-daemon ...`；`JAVA_HOME` 为 JDK 21，按 release 17 编译。
- 远程 Linux 测试机与 Docker 按 `AGENTS.md` 中的方式使用；应用放 `/home/sviolet/ap/`，临时文件放 `/home/sviolet/bak/`。

## 新增插件的步骤

1. 在 `plugins/<id>/` 新建 `java-library` 模块，`settings.json` 里加入 `plugins` 组，`apps/app/build.gradle` 的 `availablePlugins` 列表加入 id。
2. `build.gradle`：`implementation project(':core')`；需要的非官方库（如 Lua、XML 序列化）放 `implementation`；官方客户端只放 `testImplementation`。
3. 实现 `SimPlugin`（`descriptor/plan/start/stop/present`）和 `@AutoConfiguration`（加 `@ConditionalOnProperty(prefix="sim.plugins.<id>", name="enabled", havingValue="true", matchIfMissing=true)`），注册到 `AutoConfiguration.imports`。
4. HTTP 插件：控制器/管理 API 以独立 `@RestController` 类 + `@Bean` 注册（或让自动配置自身管理 Bean），**不要依赖组件扫描**；数据面路由前缀写进 `NodePlan`，管理 API 不要放进前缀。
5. 在 `docs/modules/<id>.md` 写模块文档；在 `ROADMAP.md` 更新状态；补官方客户端回归测试。
6. 运行 `verifyRuntimeDependencies`、模块测试和 `:app:bootJar`，检查 jar 与 `/api/manifest`，然后提交。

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
- Jackson 3（`tools.jackson`）读文本节点用 `asString()` + `isTextual()`（不要用 Jackson 2 的 `asText()`）；读取对象字段遍历用 `node.properties()`。
