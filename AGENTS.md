# 迭代开发约束

> 本AGENTS.md固化, 禁止修改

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
11. **git规范**：禁止git push，禁止修改历史提交（任何修改都要创建新的提交）。

## 工程结构

* 记录到: ./NOTE.md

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

## 新增插件的步骤

1. 在 `plugins/<id>/` 新建 `java-library` 模块，`settings.json` 里加入 `plugins` 组，`apps/app/build.gradle` 的 `availablePlugins` 列表加入 id。
2. `build.gradle`：`implementation project(':core')`；需要的非官方库（如 Lua、XML 序列化）放 `implementation`；官方客户端只放 `testImplementation`。
3. 实现 `SimPlugin`（`descriptor/plan/start/stop/present`）和 `@AutoConfiguration`（加 `@ConditionalOnProperty(prefix="sim.plugins.<id>", name="enabled", havingValue="true", matchIfMissing=true)`），注册到 `AutoConfiguration.imports`。
4. HTTP 插件：控制器/管理 API 以独立 `@RestController` 类 + `@Bean` 注册（或让自动配置自身管理 Bean），**不要依赖组件扫描**；数据面路由前缀写进 `NodePlan`，管理 API 不要放进前缀。
5. 在 `docs/modules/<id>.md` 写模块文档；在 `ROADMAP.md` 更新状态；补官方客户端回归测试。
6. 运行 `verifyRuntimeDependencies`、模块测试和 `:app:bootJar`，检查 jar 与 `/api/manifest`，然后提交。

## 已确认的工程事实（避免重复踩坑）

* 记录到: ./NOTE.md
