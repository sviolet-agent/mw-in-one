# redis-8 — Redis 模拟模块

## 定位与版本线

- 模拟 **Redis 8.6.10 服务端协议线**，支持 RESP2 与 RESP3，单进程内提供三种部署形态：**standalone（单机）/ sentinel（哨兵）/ cluster（集群）**，只启动当前 `mode` 选中的形态。
- 官方客户端验证版本（仅测试依赖，不进入运行时）：
  - `redis.clients:jedis:8.0.2`
  - `io.lettuce:lettuce-core:7.8.0.RELEASE`（默认协商 RESP3）
  - `org.redisson:redisson:4.9.0`（默认 codec 与 `StringCodec` 均验证）
- 运行时仅新增 `org.luaj:luaj-jse:3.0.1`（Lua 执行）；网络使用 Spring Boot 管理的 Netty。
- 所有节点共享**同一个内存引擎**（一份数据集、发布订阅注册表、阻塞等待队列、Lua 脚本缓存）；哨兵与 Cluster 只是**地址级模拟**：静态拓扑、共享状态，不做复制、选主、故障转移或集群总线通信。

## 配置项（`sim.plugins.redis-8.*`）

| 配置 | 默认 | 说明 |
| --- | --- | --- |
| `enabled` | `true` | 打包即启用；`false` 时不监听端口、不显示 |
| `mode` | `sentinel` | `standalone` / `sentinel` / `cluster`，只启动选中的形态；默认哨兵模式（1 主 1 从 + 3 哨兵） |
| `port` | `6379` | standalone 端口 |
| `sentinel.master-port` | `6379` | 哨兵模式 master 端口（完整数据命令） |
| `sentinel.replica-port` | `6380` | 哨兵模式 replica 端口（完整数据命令，与 master 共享状态且可写） |
| `sentinel.sentinel-ports` | `[26379, 26380, 26381]` | 哨兵节点端口列表（至少 1 个；每个端口仅响应哨兵命令子集） |
| `sentinel.master-name` | `mymaster` | master 名称（`SENTINEL GET-MASTER-ADDR-BY-NAME` 等使用） |
| `sentinel.quorum` | `2` | `SENTINEL CKQUORUM` 判定使用的法定人数（不触发真实选主） |
| `cluster.ports` | `[7000, 7001, 7002]` | Cluster 节点端口列表（1~16384 个） |

全局 `sim.port-offset` 会加到以上所有端口；`sim.advertised-host` 会写入 `CLUSTER NODES/SLOTS/SHARDS`、哨兵主从地址、`MOVED` 和 `INFO replication` 的主机字段；留空时取客户端连接到达本机时的本地地址。
索引页只展示当前 `mode` 实际监听的形态；外置配置由启动脚本从应用根目录的 `config/application.yml` 读取，修改 `mode` 后需重启进程生效（启动日志会打印实际模式与节点端口）。

Cluster 槽位固定均分：第 `i` 个节点（从 0 起，共 `n` 个）拥有 `floor(i*16384/n) .. floor((i+1)*16384/n)-1`；默认 3 节点为 `0-5460`、`5461-10921`、`10922-16383`。

## 形态行为

### standalone

- 单个 TCP 端点，16 个逻辑 DB（`SELECT 0..15`），全部命令可用。
- 每个节点独立监听；单机形态只有一个节点。

### sentinel

- master 与 replica 两个数据端口都提供完整数据命令子集，读写都落到共享引擎，因此 replica 立刻能读到 master 的写入；`INFO replication` / `ROLE` / `HELLO` 分别返回 master / slave 角色，master 的 `INFO replication` 报告 `connected_slaves:1` 与 `slave0`，replica 报告 `master_host/master_port` 与 `master_link_status:up`。
- 哨兵端口只响应：`PING`、`ECHO`、`HELLO`、`AUTH`（报未配置密码错误）、`CLIENT`、`CONFIG`（GET 等模拟值）、`COMMAND`、`RESET`、`TIME`、`LASTSAVE`、`ROLE`（返回 `sentinel`）、自定义 `INFO`（`redis_mode:sentinel`、`master0:...`）、`SUBSCRIBE/UNSUBSCRIBE/PSUBSCRIBE/PUNSUBSCRIBE/PUBLISH/PUBSUB` 以及 `SENTINEL` 子命令；其余命令返回 `ERR unknown command`。
- 哨兵端口支持 `SENTINEL MASTERS / MASTER <name> / REPLICAS / SLAVES / SENTINELS <name> / GET-MASTER-ADDR-BY-NAME / CKQUORUM / IS-MASTER-DOWN-BY-ADDR(返回 0) / MYID / RESET(0) / FLUSHCONFIG / FAILOVER(报错) / HELP`。
- `SENTINEL master` 返回的字段包含 `name/ip/port/runid/flags/link-*/last-*/down-after-milliseconds/info-refresh/role-reported/config-epoch/num-slaves/num-other-sentinels/quorum/failover-timeout/parallel-syncs`；replica 与 sentinel 条目包含红锁/客户端发现所需常见字段。`SENTINELS` 不包含当前哨兵自身。
- 不做故障转移：`SENTINEL FAILOVER` 返回错误；哨兵之间不发送 hello 消息（但接受客户端订阅）。

### cluster

- 所有节点端口均可执行数据命令；带 key 的命令按槽位路由校验：
  - 所有 key 落到不同 slot → `CROSSSLOT Keys in request don't hash to the same slot`；
  - slot 不属于当前节点 → `MOVED <slot> <host>:<port>`，指向拥有该槽的固定节点；
  - key 位置覆盖常见单 key、多 key、`MSET` 键值对、`EVAL/EVALSHA` 的 numkeys 段、`ZUNION/ZINTER/ZDIFF` 及其 STORE 变体、`SINTERSTORE/SUNIONSTORE/SDIFFSTORE`、阻塞命令、双 key 命令（`RENAME/SMOVE/LMOVE/RPOPLPUSH/BLMOVE/BRPOPLPUSH`）。
- 槽位划分固定（见上）；`CLUSTER INFO/MYID/NODES/SLOTS/SHARDS/KEYSLOT/COUNTKEYSINSLOT/GETKEYSINSLOT/MEET` 可用；`CLUSTER` 其余子命令返回 `ERR CLUSTER <SUB> is not supported by mw-in-one (fixed topology)`；非 cluster 模式下所有 `CLUSTER` 命令返回 `ERR This instance has cluster support disabled`。
- `CLUSTER NODES` 行格式：`<40位id> <host>:<port>@<port+10000> <myself,master|master> - 0 0 1 connected <slot区间...>`（Slots 连续区间以 `start-end` 表示，单槽为 `slot`）。
- `CLUSTER SHARDS` / `CLUSTER SLOTS` 使用客户端连接时看到的 host；`CLUSTER SHARDS` 每个分片含 `slots` 与 `nodes`（`id/port/ip/endpoint/role/replication-offset/health`）。
- Cluster 下仅 DB 0：`SELECT 0` 成功，其他库报 `ERR SELECT is not allowed in cluster mode`；`KEYS/SCAN/RANDOMKEY/DBSIZE` 只返回当前节点拥有的槽内的 key；`FLUSHDB` 只清当前节点槽内的 key，`FLUSHALL` 清全部共享数据。
- Cluster 下 Lua 脚本直接操作共享引擎，不做槽位路由校验（客户端应把脚本发到正确节点；脚本内 key 通常使用相同 hash tag）。

## 已实现命令与能力

### 连接 / 服务器 / 管理

- `PING [message]`、`ECHO`、`QUIT`、`HELLO [2|3] [AUTH ...] [SETNAME ...]`（`HELLO 3` 协商 RESP3；未配置密码时 `AUTH` 返回标准错误）、`RESET`、`SELECT`。
- `CLIENT SETINFO/SETNAME/GETNAME/ID/INFO/LIST/REPLY ON/MAINT_NOTIFICATIONS/NO-EVICT/CAPA/GETREDIR(-1)/HELP/TRACKING(报不支持)`。
- `COMMAND`（`COUNT`/`DOCS`/`INFO`/`LIST`/`GETKEYS` 的最小实现，`COMMAND` 无参返回空数组）、`INFO [section...]`（Server/Clients/Memory/Persistence/Stats/Replication/CPU/Cluster/Keyspace 模拟字段）、`CONFIG GET <pattern...>`（返回模拟配置映射，含 `maxmemory/cluster-require-full-coverage/databases/notify-keyspace-events` 等）、`CONFIG SET`（标准错误，只读模拟配置）、`CONFIG RESETSTAT/REWRITE`、`ROLE`、`TIME`、`LASTSAVE`、`DBSIZE`、`FLUSHDB [ASYNC|SYNC]`、`FLUSHALL`、`READONLY/READWRITE`（cluster 返回 OK，其他形态报未启用 cluster）、`MODULE LIST`（空数组）、`ACL WHOAMI/LIST/USERS/GETUSER`、`MEMORY USAGE`、`WAIT`（master 且存在 replica 时返回 1，否则 0）。
- `SAVE/BGSAVE/BGREWRITEAOF/SHUTDOWN/DEBUG/MONITOR/SLOWLOG/LATENCY/FUNCTION` 返回 `ERR unsupported command in mw-in-one: <CMD>`。

### Keys / TTL

- `DEL/UNLINK/EXISTS/TOUCH`、`EXPIRE/PEXPIRE/EXPIREAT/PEXPIREAT`（支持 `NX/XX/GT/LT`）、`TTL/PTTL`、`PERSIST`、`EXPIRETIME/PEXPIRETIME`、`TYPE`。
- `KEYS pattern`、`SCAN cursor [MATCH][COUNT][TYPE]`（简化游标：对当前 key 快照顺序下标迭代；修改数据期间不保证严格 Redis 哈希表游标语义）、`RANDOMKEY`、`RENAME/RENAMENX`。

### Strings

- `GET/SET`（`NX XX GET EX PX EXAT PXAT KEEPTTL`）、`SETNX/SETEX/PSETEX/MSET/MSETNX/MGET/GETSET/GETDEL/GETEX`（`EX/PX/EXAT/PXAT/PERSIST`）、`APPEND/STRLEN`、`INCR/DECR/INCRBY/DECRBY/INCRBYFLOAT`、`GETRANGE/SUBSTR/SETRANGE`、`SETBIT/GETBIT/BITCOUNT`（`BYTE`/`BIT` 单位）。
- 二进制安全（key/value 以字节透明方式存取）。

### Hashes

- `HSET/HSETNX/HMSET/HGET/HMGET/HGETALL/HDEL/HEXISTS/HLEN/HKEYS/HVALS/HINCRBY/HINCRBYFLOAT/HSCAN/HRANDFIELD`（`count`、`WITHVALUES`）。

### Lists（含阻塞）

- `LPUSH/RPUSH/LPUSHX/RPUSHX`、`LPOP/RPOP [count]`、`LLEN/LRANGE/LINDEX/LSET/LREM/LTRIM/LINSERT/LMOVE/RPOPLPUSH`。
- 阻塞命令：`BLPOP/BRPOP/BLMOVE/BRPOPLPUSH`。异步等待实现：不占用 Netty 事件循环；push 类命令修改列表后唤醒等待者；超时返回 null 应答（RESP2 null array / RESP3 null）；已存在元素时立即返回。
- 唤醒触发点：`LPUSH/RPUSH/LPUSHX/RPUSHX/LMOVE/RPOPLPUSH/BLMOVE/BRPOPLPUSH` 以及 `EXEC` 内的上述命令（通过命令本身触发）。

### Sets

- `SADD/SREM/SMEMBERS/SISMEMBER/SMISMEMBER/SCARD/SPOP [count]/SRANDMEMBER [count]/SMOVE/SINTER/SUNION/SDIFF/SINTERSTORE/SUNIONSTORE/SDIFFSTORE/SSCAN`。

### Sorted Sets（含阻塞）

- `ZADD`（`NX XX GT LT CH INCR`）、`ZREM`、`ZSCORE`、`ZMSCORE`、`ZCARD`、`ZCOUNT`、`ZLEXCOUNT`、`ZRANK/ZREVRANK [WITHSCORE]`。
- `ZRANGE`（`BYSCORE/BYLEX/REV/LIMIT/WITHSCORES`）、`ZREVRANGE`、`ZRANGEBYSCORE`、`ZREVRANGEBYSCORE`、`ZRANGEBYLEX`、`ZREVRANGEBYLEX`、`ZREMRANGEBYRANK/ZREMRANGEBYSCORE/ZREMRANGEBYLEX`、`ZINCRBY`。
- `ZPOPMIN/ZPOPMAX [count]`、`BZPOPMIN/BZPOPMAX`（异步等待 + 超时）、`ZUNION/ZINTER/ZDIFF`、`ZUNIONSTORE/ZINTERSTORE/ZDIFFSTORE`（`WEIGHTS/AGGREGATE/WITHSCORES`）、`ZSCAN`、`ZRANDMEMBER`（`count/WITHSCORES`）。
- 相同 score 的成员按字节序排序（ISO-8859-1 字符串自然序与字节序一致）；score 使用 double 存储。

### Pub/Sub

- `SUBSCRIBE/UNSUBSCRIBE/PSUBSCRIBE/PUNSUBSCRIBE/PUBLISH/PUBSUB CHANNELS/NUMSUB/NUMPAT`。
- RESP2 订阅模式下只允许 `SUBSCRIBE/UNSUBSCRIBE/PSUBSCRIBE/PUNSUBSCRIBE/PING/QUIT/RESET`（其余命令返回 `ERR Can't execute ... only ... are allowed in this context`）；RESP3 使用 push 帧，订阅模式下可执行任意普通命令。
- 发布订阅在全部节点间共享（cluster 下为全局 Pub/Sub，不做 shard pub/sub）。
- 关闭连接自动清理订阅；频道/模式 glob 匹配同 Redis（`*`、`?`、`[...]`、`\` 转义）。

### 事务

- `MULTI/EXEC/DISCARD/WATCH/UNWATCH`：WATCH 记录 key 版本与所在库 flush 版本；任何写入/过期/清库使版本变化；`EXEC` 时版本不一致返回 null 数组；入队期间未知命令或不允许的命令会使事务以 `EXECABORT` 失败。
- 不允许在 MULTI 内入队：`MULTI/EXEC/DISCARD/WATCH/UNWATCH/SUBSCRIBE/UNSUBSCRIBE/PSUBSCRIBE/PUNSUBSCRIBE/BLPOP/BRPOP/BZPOPMIN/BZPOPMAX/BLMOVE/BRPOPLPUSH`。
- `WATCH` 在 `MULTI` 内报错并中止事务；`DISCARD`/`RESET` 清理事务与监视状态；`EXEC` 执行时按顺序在当前连接上下文执行排队命令（`SELECT` 会改变后续命令库）。

### Lua 脚本

- `EVAL/EVALSHA/EVAL_RO/EVALSHA_RO`、`SCRIPT LOAD/EXISTS/FLUSH/KILL/DEBUG`（`KILL` 返回 `NOTBUSY`，`DEBUG` 报不支持）。
- LuaJ 3.0.1（Lua 5.2 语义）沙箱：每次执行新建 Globals；移除 `os/io/package/luajava/debug/dofile/loadfile/require`；提供 `table.getn` 与全局 `unpack` 兼容层。
- 提供 `redis.call/pcall`、`redis.error_reply`、`redis.status_reply`、`redis.sha1hex`、`redis.replicate_commands`、`redis.set_repl`、`redis.log`、`redis.breakpoint`、`redis.debug`、`redis.setresp`（无实际作用）。
- 提供库：`cjson.encode/decode/null`、`struct.pack/unpack/size`（Redis `lua_struct.c` 子集：`b/B/h/H/l/L/T/d/f/i/I/c/s/x`、`<`/`>` 端序、`c0` 前值长度语义、64 位 Linux 原生尺寸、无对齐填充默认值）、`bit`（LuaBitOp 子集 `tobit/bnot/band/bor/bxor/lshift/rshift/arshift/rol/ror/bswap/tohex`）。
- 不支持 `cmsgpack`；不做脚本超时/强制终止（脚本在全局引擎锁内同步执行）；`*_RO` 不额外强制只读；`redis.call` 调用阻塞/PubSub/事务/服务器管理类命令返回 `ERR This Redis command is not allowed from script`；Lua 始终按 RESP2 风格观察内部命令应答（`HGETALL` 等为扁平数组），脚本内的命令在当前连接所选 DB 执行。
- Lua 返回约定：number 截断为整数应答；string → bulk；false/nil → null；true → 1；table 若含 `ok`/`err` 字段返回状态/错误应答，否则按数组返回（遇 nil 截止）。

### RESP2 / RESP3 细节

- RESP3 下：`HELLO`、`HGETALL`、`CONFIG GET`、`CLUSTER SHARDS`、哨兵 `master/replicas/sentinels/masters` 映射为 map 类型；`SMEMBERS/SINTER/SUNION/SDIFF`（及带 count 的 `SPOP`）映射为 set 类型；带分数的排序集合命令（`ZRANGE WITHSCORES` 系列、`ZPOPMIN/ZPOPMAX` 带 count、`ZRANDMEMBER WITHSCORES`、`HRANDFIELD WITHVALUES`）返回嵌套 `[member, score/value]` 数组；`ZSCORE/ZMSCORE/ZINCRBY` 等分数与 `ZRANK WITHSCORE` 使用 RESP3 double 类型（`,<value>\r\n`，无长度前缀）；null 使用 `_`；Pub/Sub 使用 push `>`。
- RESP2 下对应使用数组/扁平键值/bulk 字符串/null bulk 或 null array。
- `CLUSTER NODES` 文本、`INFO` 文本、`ROLE`、`COMMAND` 等在两种协议下保持文本/数组结构。

## 管理 API（仅索引端口）

- `GET /api/plugins/redis-8/keys?db=&pattern=`：列出指定逻辑库中匹配 glob（默认 `*`）的 key，按 key 排序，返回 `key`（UTF-8）、`keyBase64`（精确字节）、`db`、`type`、`ttlMs`（无过期 `-1`）；已过期 key 不返回。`db` 默认 0；standalone/sentinel 接受 `0..15`，cluster 仅接受 `0`，非法 db 返回 400 `{"code":"bad_request","message":"..."}`。
- `DELETE /api/plugins/redis-8/db?db=`：传入 `db` 清空该逻辑库，省略 `db` 清空所有逻辑库（FLUSHALL 语义，cluster 也可用）；返回 `{"db":0|"all":false,"all":true|false,"flushed":N}`。会递增 WATCH 版本使事务失败；不会清理 Pub/Sub 订阅或释放阻塞等待者。
- 管理 API 统一错误体为 `{"code":"bad_request|not_found|internal_error","message":"..."}`，服务未启动时返回 503 `service_unavailable`；`/api/manifest` 与 `/api/openapi.json` 暴露接口、示例、`RedisKeyInfo` schema 与公共 `ErrorResponse`。所有节点共享同一引擎，因此无论客户端连接哪个模式/端口，管理 API 看到的是同一份数据。

## 明确不做 / 不支持

- 磁盘持久化（RDB/AOF）、复制/主从同步、哨兵选主与故障转移、Cluster 总线/迁移/扩缩容/`SETSLOT`/`ADDSLOTS` 等拓扑变更、ACL 管理/RBAC、TLS、密码鉴权（`AUTH` 始终返回未配置密码错误）。
- Streams（`X*`）、HyperLogLog/PF*、GEO、模块、Keyspace 通知、客户端缓存/`CLIENT TRACKING`、`cmsgpack`、`OBJECT`/`DUMP`/`RESTORE`/`MIGRATE`/`COPY`/`MOVE`、`SORT*`、`BITOP`/`BITPOS`/`BITFIELD`、`PUBSUB SHARD*`、`FUNCTION*`、`SCRIPT DEBUG`。
- 管理类命令 `SAVE/BGSAVE/BGREWRITEAOF/SHUTDOWN/DEBUG/MONITOR/SLOWLOG/LATENCY/CONFIG SET` 等返回标准错误；未实现的未知命令返回 `ERR unknown command '<cmd>'`。
- Sentinel/Cluster 不做真实网络拓扑：所有节点共享一个引擎；哨兵端口不是完整 Redis，只供发现与客户端握手；`replica` 可写、无复制延迟/只读副本语义。
- Lua：不支持 `cmsgpack`；`struct` 仅实现上述格式子集；`cjson` 采用 Jackson 3 实现（UTF-8 文本；空表编码 `{}`；整数/浮点格式可能与 Redis 嵌入式 cjson 存在细微差异；不支持 cjson 配置项）；无脚本终止/超时机制；Lua 在 Cluster 下不做槽位校验。
- SCAN 家族游标为快照下标，不是真实 Redis 哈希表游标；数据在两次 SCAN 之间变化时可能重复/遗漏（本地开发可接受）。
- 过期清理为惰性访问 + 每 100ms 后台扫描（近似主动过期），不发送 keyspace 通知；过期时间固定按服务端当前时间计算。
- 阻塞等待只由列表 push / 有序集合新增（`LPUSH/RPUSH/LPUSHX/RPUSHX/LMOVE/RPOPLPUSH/BLMOVE/BRPOPLPUSH`、`ZADD/ZINCRBY/ZUNIONSTORE/ZINTERSTORE`）唤醒；`RENAME` 到被阻塞 key 不唤醒；连接断开时取消该连接的等待项。
- 多 DB 下同时 `WATCH` 多个库的 flush 版本只跟踪最后一次 WATCH 所在库（常规单库用法无影响）。
- 事务 `MULTI` 中 `QUIT` 直接关闭连接（不入队）；`SUBSCRIBE` 等异步命令不允许入队。

## 已验证

- `RedisStandaloneClientsTest`（standalone）：
  - **Jedis 8.0.2**（RESP2）：PING、SET/GET、二进制值、TTL/PTTL、INCR/INCRBY、HSET/HGET/HGETALL/HLEN、LPUSH/RPUSH/LPOP/RPOP/LRANGE、SADD/SMEMBERS/SISMEMBER、ZADD/ZRANGEBYSCORE/ZRANK/ZSCORE、SCAN、MULTI/EXEC、EVAL（含 `struct.pack/unpack`、`cjson.decode/encode`）、`SCRIPT LOAD`/`EVALSHA`、错误脚本、OPTIONS（NX/XX）、MSET/MGET、GETRANGE/SETRANGE、SETBIT/GETBIT/BITCOUNT、过期、HSCAN/SSCAN/ZSCAN、ZRANGEBYSCORE 排除边界/LIMIT/REV、RESP2 Pub/Sub（JedisPubSub 线程）、BLPOP 异步唤醒与超时、KEYS/TYPE。
  - **Lettuce 7.8.0.RELEASE**（RESP3 协商）：PING、SET/GET、HSET/HGETALL（map）、SMEMBERS（set）、ZADD/ZRANGE WITHSCORES（嵌套 pairs）、EVAL、Pub/Sub push 推送。
  - **Redisson 4.9.0**：`StringCodec` 下 RBucket/RMap/RMapCache（触发 `struct` Lua 脚本）/RLock/List/Queue/AtomicLong/Set；另用默认 codec 验证 RBucket 二进制值往返。
- `RedisSentinelClientsTest`（sentinel）：
  - **Jedis** 原始哨兵命令：`SENTINEL GET-MASTER-ADDR-BY-NAME`、`SENTINEL MASTER`、`SENTINEL SLAVES`、`SENTINEL SENTINELS`、`INFO sentinel`；**JedisSentinelPool** 订阅 `__sentinel__:hello` 并完成 master 读写；直连 replica 验证共享状态与 `role:slave`。
  - **Redisson 4.9.0** sentinel 配置（masterName + 3 个 sentinel 地址）：RBucket/RLock（含 `WAIT` 命令）。
- `RedisClusterClientsTest`（cluster，3 节点）：
  - 原始节点：`CLUSTER INFO/NODES`、`CROSSSLOT`、`MOVED <slot> host:port`。
  - **JedisCluster**：跨槽读写、HASH、`{tag}` 同槽 MGET、跨槽命令报错。
  - **Lettuce RedisClusterClient**：跨节点 SET/GET、HGETALL（RESP3 map）、`{tag}` MGET。
  - **Redisson 4.9.0** cluster 配置（`CLUSTER NODES` 拓扑解析）：RBucket/RMap/RLock/RList。
- `RedisManagementApiTest`：索引端口 keys 查询（pattern/db/TTL/type/Base64）、非法 db 统一错误体、按 db 与全库 flush、OpenAPI `RedisKeyInfo`/`ErrorResponse` 与清单/llms 文档。
- 测试命令：`./gradlew --no-daemon :redis-8:cleanTest :redis-8:test`（全部自启模拟端，无需外部 Redis）。

## 客户端配置示例

**Standalone**

```yaml
spring:
  data:
    redis:
      host: localhost
      port: 6379
```

**Sentinel**

```yaml
spring:
  data:
    redis:
      sentinel:
        master: mymaster
        nodes: localhost:26379,localhost:26380,localhost:26381
```

**Cluster**

```yaml
spring:
  data:
    redis:
      cluster:
        nodes: localhost:7000,localhost:7001,localhost:7002
```

Redisson 示例：

```java
Config config = new Config();
// standalone
config.useSingleServer().setAddress("redis://localhost:6379");
// sentinel
// config.useSentinelServers().setMasterName("mymaster")
//       .addSentinelAddress("redis://localhost:26379", "redis://localhost:26380", "redis://localhost:26381");
// cluster
// config.useClusterServers().addNodeAddress("redis://localhost:7000", "redis://localhost:7001", "redis://localhost:7002");
RedissonClient client = Redisson.create(config);
```

模块配置示例：

```yaml
sim:
  plugins:
    redis-8:
      enabled: true
      mode: sentinel          # standalone | sentinel | cluster (default sentinel)
      port: 6379
      sentinel:
        master-port: 6379
        replica-port: 6380
        sentinel-ports: [26379, 26380, 26381]
        master-name: mymaster
        quorum: 2
      cluster:
        ports: [7000, 7001, 7002]
```

## 已知实现要点（后续迭代勿踩坑）

- RESP3 double 是 `,<value>\r\n`（**没有**长度前缀）；曾因复用 bulk 头部编码导致 Lettuce 解析出 `Invalid first byte: 49`。RESP3 的 set/map/push 前缀分别为 `~`/`%`/`>`，`Z* WITHSCORES` 与带 count 的 `ZPOPMIN/MAX` 在 RESP3 必须返回嵌套 pair 数组。
- 命令组处理器约定“返回 null 表示不处理该命令”；异步已直接写连接的应答（SUBSCRIBE/UNSUBSCRIBE、BLPOP/BRPOP/BZPOP*/BLMOVE）不能返回 null，否则分发器会继续落到 unknown command；统一返回 `RespValue.noReply()` 哨兵值，由 `RedisEngine.dispatch` 转成 null。
- 命令分发与事务入队/集群路由共用 `CommandRegistry.KNOWN` 与 `keysFor`：新增命令必须同时更新命令组、KNOWN、集群 key 提取（如需要）和测试。
- `RedisStore` 以 ISO-8859-1 字符串承载字节，所有 key/field/member 比较与排序实际按字节序；`RespValue` 输出 bulk 时再转回字节。新增命令保持该约定以维持二进制安全。
- Lua 侧 Redisson 依赖：`redis.call/pcall`、全局 `unpack`、`table.getn`、`struct.pack/unpack('dLc0', ...)`（`c0` 解包时消费前一个数字作为长度、打包时取整个字符串）、`cjson`；`struct` 默认为本机小端、64 位 `long`/`size_t` 为 8 字节。LuaJ 沙箱必须移除 `os/io/package/luajava/dofile/loadfile/require`。
- 官方客户端握手细节：Lettuce 会发送 `HELLO 3`、`CLIENT SETINFO`、`CLIENT MAINT_NOTIFICATIONS`；JedisSentinelPool 会订阅哨兵的 `__sentinel__:hello`；Redisson sentinel master 写后会发 `WAIT 1 1000`（本模块返回可用 replica 数 1）；Redisson cluster 用 `CLUSTER NODES` 文本解析拓扑（列顺序 8 个固定字段后接 slot 区间）。
- 测试里 `@DynamicPropertySource` 绑定 `List<Integer>` 必须用逗号分隔字符串（`"7000,7001,7002"`），不能写成 YAML 的 `"[7000,7001,7002]"`（后者会被当作单个元素绑定失败）。
- 在 Windows Bash 下使用 Gradle 重定向输出可能触发 wrapper 路径被改写（`C;...` 错误）；直接管道到 `tail/grep` 或不要设置 `MSYS_NO_PATHCONV=1` 时重定向。
- 调试协议可在 `RedisChannelHandler` 临时打印 `args` 与 `reply.encode(proto)`；注意 Gradle 测试任务默认可能判定 `UP-TO-DATE`，用 `cleanTest test` 强制重跑。
