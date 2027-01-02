# zookeeper-3 — ZooKeeper 服务注册发现模拟器

## 定位与版本线

- 模拟 **ZooKeeper 3.8.x 服务端协议**，锁定 **3.8.8 客户端/服务端线**，只覆盖服务注册发现场景所需的会话、节点与 watch 语义。
- 官方客户端验证版本（仅 `testImplementation`，不进入运行时）：
  - `org.apache.zookeeper:zookeeper:3.8.8`（原生 `ZooKeeper` API）
  - `org.apache.curator:curator-x-discovery:5.8.0`（`ServiceDiscovery` / `ServiceCache` / `CuratorCache`，测试依赖中排除 Curator 传递的更高版本 ZooKeeper，固定使用 3.8.8 客户端）
- 运行时只依赖 `:core`（及其 Netty 基线），不引入 ZooKeeper/Curator 客户端 jar。

## 配置

配置前缀：`sim.plugins.zookeeper-3`（默认值见 `config/application.yml`）。

| 键 | 默认值 | 说明 |
| --- | --- | --- |
| `enabled` | `true` | 插件开关；关闭后不监听端口、不出现在索引页与清单 |
| `ports` | `[2181, 2182, 2183]` | 客户端端口列表，默认 3 个端口模拟三节点 ensemble 地址；共享同一份数据树、会话表与 watch 表 |
| `min-session-timeout-ms` | `1000` | 客户端请求会话超时的下限（协商超时会被夹在该范围内） |
| `max-session-timeout-ms` | `60000` | 客户端请求会话超时的上限 |
| `session-sweep-interval-ms` | `200` | 会话过期扫描间隔 |

## 已实现能力

- **会话**：连接握手（含 3.8 客户端的可选 `readOnly` 字段）、新建会话、按 `sessionId`/口令重连、PING 保活、会话超时过期、主动 `closeSession`、连接断开后会话保留到超时、过期/关闭时删除该会话的临时节点。会话超时按客户端请求值夹在 `min/max-session-timeout-ms` 之间。
- **节点**：根节点 `/`、持久节点、临时节点、持久顺序节点、临时顺序节点（10 位数字后缀）；支持 `create`、`create2`、`createContainer`/容器标记（按普通持久节点保存，不自动清理）、`delete`、`deleteContainer`。`exists`、`getData`、`setData`、`getChildren`、`getChildren2`、`getACL`（返回 `world:anyone` 开放 ACL）、`setACL`、`check`、`sync`、`auth`、`getEphemerals`、`getAllChildrenNumber`。
- **Watch**：
  - 一次性 data/exists watch（`exists` 对不存在节点也会登记 watch，节点创建时触发 `NodeCreated`）、child watch、watch 触发后移除、`removeWatches`/`checkWatches`。
  - 持久 watch（`addWatch`，mode=0）与持久递归 watch（mode=1），按 ZooKeeper `WatchManager` 语义匹配：精确路径上的持久 watch 接收数据/子节点变化；递归 watch 接收目标路径及所有后代的 `NodeCreated`/`NodeDeleted`/`NodeDataChanged`，不接收 `NodeChildrenChanged`（后代创建/删除通过对应节点事件体现）。
  - `setWatches`/`setWatches2` 在重连时恢复客户端未完成的一次性/持久 watch 登记。
  - Watch 事件按会话投递到当前活动连接；`addWatch` 成功应答带 `ErrorResponse(0)`，错误应答带 `ErrorResponse(err)`，与官方客户端解析一致。
- **多端口 ensemble**：所有端口共用同一份数据、会话与 watch 表；客户端可用逗号分隔的 connect-string 连接任一端口，跨端口可见同一份状态。会话可重连到其他端口（按存储的会话口令校验）。
- **四字命令**：`ruok`/`isro`（`imok`）、`srvr`、`stat`、`mntr`、`conf`、`envi`；其他四字命令返回 not-in-whitelist 文本并关闭连接。

## 管理 API（仅索引端口）

- `GET /api/plugins/zookeeper-3/tree?path=/`：返回 `path` 指向的节点及其整棵子树（嵌套 JSON），字段含 `path`、`data`（UTF-8）、`dataBase64`（精确字节）、`size`、`version`、`cversion`、`aversion`、`ephemeral`、`ephemeralOwner`、`container`、`czxid`、`mzxid`、`pzxid`、`ctime`、`mtime`、`children`（按名称排序）。路径不存在返回 404 `{"code":"not_found","message":"..."}`，非法路径返回 400 `{"code":"bad_request","message":"..."}`。
- `DELETE /api/plugins/zookeeper-3/tree?path=/`：删除 `path` 指向的子树（子节点先于父节点后序删除并触发对应 watch）；`path=/` 保留根节点、删除其余所有节点；幂等，不存在或不含子节点时返回 `{"path":"...","deleted":0,"paths":[]}`。删除临时节点时会同步从所属会话摘除，避免会话过期时重复删除。
- 管理 API 统一错误体为 `{"code":"bad_request|not_found|internal_error","message":"..."}`，服务未启动返回 503 `service_unavailable`；`/api/manifest` 与 `/api/openapi.json` 暴露接口、示例、`ZookeeperTree` schema 与公共 `ErrorResponse`。所有 ensemble 端口共享同一份数据树，这些索引端口接口作用于同一状态。

## 明确不做 / 不支持

- `multi` 事务、`multiRead`、`reconfig`、`whoAmI`、`createTTL`（统一返回 `Unimplemented` 错误）。
- ACL 鉴权与权限校验（`auth`/`setACL` 仅接受请求）；配额、持久化/快照、AdminServer、动态重配置。
- 选主、quorum 复制、故障转移；多端口只是共享内存状态。
- 容器节点自动清理、TTL 节点过期、真实资源配额。
- 断线期间的一次性 watch 事件不补发（服务端在触发时移除一次性 watch；重连后由客户端 `setWatches`/持久 watch 重置恢复后续事件）。
- 四字命令只保留上述健康检查类；不模拟 `dump`/`cons`/`wchs`/`dc` 等诊断命令及 `4lw.commands.whitelist` 配置。

## 已验证客户端与回归测试

测试位于 `plugins/zookeeper-3/src/test/java/io/mwone/plugins/zookeeper/`，使用模块内 `ZookeeperTestApplication` 启动 3 个共享 ensemble 端口。

- `ZookeeperClientsTest`（4 个用例）：
  - `curatorServiceDiscoveryRegistersDiscoversAndCleansUpAcrossEnsemblePorts`：Curator 5.8.0 `ServiceDiscovery` 在两个不同端口注册两个 `DYNAMIC` 实例，另一端口上的 `ServiceCache` 实时发现；`unregisterService` 后缓存移除；关闭 provider 客户端触发 `closeSession` 后临时实例节点消失且缓存清空。
  - `officialZooKeeperClientSupportsNodesSequentialAndOneShotWatches`：官方 `ZooKeeper` 3.8.8 客户端创建持久/临时/临时顺序节点，跨端口读数据、`setData` 版本更新、`getChildren`/`exists`，一次性 data watch 与 child watch 触发语义正确，关闭会话后临时节点删除。
  - `curatorCacheReceivesPersistentRecursiveEvents`：`CuratorCache`（基于持久递归 `addWatch`）收到子节点的 `NODE_CREATED`、`NODE_CHANGED`、`NODE_DELETED` 事件。
  - `fourLetterHealthCommandsRespond`：`ruok`/`isro`/`srvr`/`mntr` 返回预期健康检查文本。
- `ZkStoreTest`（2 个用例）：会话超时后临时节点被删除且不可用原口令重连；有效口令重连保留会话与临时节点。
- `ZookeeperManagementApiTest`：索引端口嵌套树查询、404/400 统一错误体、子树删除触发 watch、临时节点随树删除、根节点保留、OpenAPI `ZookeeperTree`/`ErrorResponse` 与文档。

本地验证命令：

```bash
./gradlew --no-daemon :zookeeper-3:cleanTest :zookeeper-3:test
```

## 接入示例

### Spring Cloud Zookeeper

```yaml
spring:
  cloud:
    zookeeper:
      connect-string: localhost:2181,localhost:2182,localhost:2183
      enabled: true
```

或 properties：

```properties
spring.cloud.zookeeper.connect-string=localhost:2181,localhost:2182,localhost:2183
spring.cloud.zookeeper.enabled=true
```

### Curator / 原生 ZooKeeper 客户端

```java
// Curator
CuratorFramework client = CuratorFrameworkFactory.newClient("localhost:2181,localhost:2182,localhost:2183", new ExponentialBackoffRetry(100, 3));
client.start();

// 原生客户端
ZooKeeper zk = new ZooKeeper("localhost:2181,localhost:2182,localhost:2183", 4000, event -> { });
```

多端口 ensemble 共享同一份数据、会话与 watch 表；默认即开启 `2181,2182,2183` 三个端口。

### 健康检查

```bash
printf ruok | nc localhost 2181
# imok
```

## 已知限制

- 数据、会话与 watch 全部在内存中，重启即丢失；`sim.advertised-host` 只影响索引页/清单中展示的地址，ZooKeeper 协议本身不负责返回服务地址。
- 多端口共享同一状态，不存在真实 ensemble 的复制/选主/Quorum/故障转移；客户端连到任一端口看到的数据完全一致。
- 容器节点按普通持久节点处理，不会在子节点清空后自动删除；如需严格容器语义请直接使用真实 ZooKeeper。
- 顺序节点的 10 位编号由父节点上的独立计数器生成（与真实 ZooKeeper 的编号来源可能不同，但保证唯一、递增且长度固定）。
- `getACL` 固定返回 `world:anyone` 全权限；`setACL`/`auth` 只更新/接受请求不做鉴权。
- 断线期间不补发一次性 watch 事件；客户端重连后通过 `setWatches`/`setWatches2` 与持久 watch 重置恢复后续 watch 投递。
- 当前回归客户端版本为 ZooKeeper 3.8.8，未承诺与 3.9+/3.10 客户端的所有新特性兼容（协议基线相同，但新增 op 可能返回未实现）。
