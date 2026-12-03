# Kafdrop 只读监控增强版定制说明与 Git 操作指南

本文档记录当前分支（`feat/topic-jmx-metrics`）基于上游 `obsidiandynamics/kafdrop`（`4.3.2-SNAPSHOT`，基线提交 `77d016f`）所做的所有功能增强、跨版本性能优化、配置参数以及 Git 维护与发版操作规范。

> 设计目标：面向生产多集群（覆盖 Kafka 2.6.x–2.8.x ZooKeeper 与 Kafka 3.4–3.9+ KRaft 混合/分离架构）与 JDK 17 环境，作为**纯只读、零业务干扰**的 CMAK 替代监控界面，同时保持代码结构低侵入、便于后续同步上游更新。

---

## 一、新增功能与能力清单

### 1. 构建与运行时增强
- **JDK 17 兼容构建**：在 `pom.xml` 中将编译目标调整为 Java 17，可直接部署在 JDK 17 运行时环境。
- **单端口启动**：将 `application.yml` 中的 `management.server.port` 默认值由固定 `9000` 调整为 `${MANAGEMENT_SERVER_PORT:${server.port:9000}}`。启动时只需指定 `--server.port=<port>`，Actuator 与业务页面自动复用同一端口，避免同机部署多套 Kafdrop 时出现 `9000` 端口冲突（如需独立管理端口，仍可显式传入 `--management.server.port` 或 `MANAGEMENT_SERVER_PORT`）。

### 2. Kafka 集群版本精确识别
- **多来源自动探测**：
  1. 优先从 Broker JMX `kafka.server:type=app-info,*` 读取每个 Broker 的精确版本（如 `2.6.3`、`3.8.0`、`3.9.2`）；
  2. 结合 `DescribeFeatures` 展示 `metadata.version`（如 `3.9-IV0`）；
  3. 未开启 JMX 时自动回退到协议元数据（KRaft `metadata.version` 或 ZooKeeper `inter.broker.protocol.version`）。
- **滚动升级检测**：当集群内不同 Broker 版本不一致时，首页自动高亮提示多版本混部状态，并在 Broker 详情页显示单节点版本。

### 3. KRaft Quorum 状态与 Controller 展示
- **KRaft 元数据仲裁监控**：在首页 `Kafka Cluster Overview` 中新增 `KRaft quorum` 行，展示：
  - `Active controller`（当前活跃 Controller 节点 ID）
  - `Leader epoch`
  - `Voters` 列表及其 `host:port`（兼容 Kafka 3.9+ `QuorumInfo.nodes()` 与 Kafka 3.4–3.8 缓存 `controller.quorum.voters` 配置）
  - `Observers` 列表（Broker/Controller 分离架构清晰可见）
- **ZooKeeper 集群自动回退**：首次探测到 Broker 不支持 `DescribeMetadataQuorum` 时永久记住为 ZooKeeper 模式，自动隐藏 `KRaft quorum` 行并回退展示传统 ZooKeeper 活跃 Controller 标识，无重复探测与报错刷屏。

### 4. Broker JMX 吞吐、健康度与磁盘占用
- **Brokers 表格增强**：
  - 精简表头排版（`Partitions (%)`），活跃 Controller 展示为绿色 `Yes` 徽章，防止窄列换行；
  - 新增 `Messages In/Sec`、`Bytes In/Sec`、`Bytes Out/Sec` 吞吐列；
  - 新增 `Size` 磁盘占用列（通过 `DescribeLogDirs` 汇总各 Broker 日志目录大小，自动格式化为 MB / GB / TB）。
- **Broker 详情页（`/broker/{id}`）**：新增吞吐指标卡与 `Broker Health` JMX 健康度卡片（覆盖请求处理线程空闲率、网络线程空闲率、ISR 扩缩容、Purgatory 积压、日志刷盘等核心运行指标）。
- **JMX 网络穿透与健壮性**：
  - 默认开启 `jmx.override-rmi-host=true`，将 RMI 二次连接重定向回 Kafka 元数据中可达的 Broker 主机，解决 Broker 配置 `-Djava.rmi.server.hostname` 指向公网 EIP 或不可达地址导致的连接超时；
  - 独立配置连接超时、读取超时、单 Broker 采集上限与并发池，单个 Broker JMX 不可达不影响整体页面渲染。

### 5. Topics 列表与 Topic 详情增强
- **Topics 表格增强**：
  - 新增可排序的 `Replicas` 列，单副本（`Replicas = 1`）使用高对比度黄色粗体高亮告警；
  - 新增可排序的 `Size` 列（直接复用 `DescribeLogDirs` 数据，**零额外 Kafka RPC**），置于 `Producer Message/Sec` 之前；
  - 新增 `Producer Message/Sec`、`Bytes In/Sec`、`Bytes Out/Sec` 三列，开启 JMX 时默认按 `Producer Message/Sec` 降序排列；
  - 优化 1200px–1440px 屏幕宽度下的容器宽度、长 Topic 名称自动折行与表头紧凑间距，防止最右侧列被裁切。
- **Topic 详情页（`/topic/{name}`）**：
  - 新增单 Topic JMX 指标卡片（1m / 5m / 15m 吞吐速率与 `Log size`）；
  - 分区表新增每个分区的 `Log Size`；
  - 新增 `Partitions by Broker` 分区分布汇总表，便于快速检查分区倾斜。

### 6. Consumers 全集群总览与消费组详情增强
- **全集群消费组总览页（`/consumers`）**：
  - 顶部汇总集群总消费组数、活跃数、更新时间、存在堆积的消费组数及集群总 Lag；
  - 默认优先按异常状态（存在 `Consumer Offset < First Offset` 标红的消费组置顶）再按 `Total Lag` 降序排列，所有列支持点击排序；
  - 内置实时搜索框（支持空格分隔多条件 AND 匹配，支持 `!关键词` 排除语法，如 `!Empty`）以及 `Only lag > 0` 勾选筛选；
  - 每行展示消费组状态（`Stable` / `Empty` 等）、成员数、消费 Topic 数、总 Lag，以及每个 Topic 的分区覆盖率与分 Topic Lag；
  - **三色 Lag 状态分级与磁盘残余量对齐**：并发拉取每个已提交分区的 `EARLIEST`（`First Offset`）与 `LATEST`（`Last Offset`），当 `Consumer Offset < First Offset`（位点落后于日志保留期）时，Lag 与消费组详情页统一按磁盘残余量 `Last - First` 计算，并按三色高亮：**白色**（无延迟）、**土黄色**（正常延迟）、**红色加粗**（存在分区位点落后于 `First Offset` 并在顶部汇总与悬停提示越界分区数）。
- **消费组详情页（`/consumer/{id}`）**：
  - 展示消费组 `State`、`Coordinator`（节点 ID 与地址）、分区分配策略与 `Active Members` 列表；
  - 分区偏移量表格新增 `Consumer Instance Owner` 列，直接定位每个分区当前归属的消费者实例与主机 IP，并对 `Consumer Offset < First Offset` 的异常越界分区与 `Combined lag` 同步标红。

### 7. 大集群与老版本 Kafka（2.6.x–2.8.x）性能优化
- **Topic 详情页加速（`TopicConsumerGroupIndex`）**：
  - 启动 3 秒后后台构建 `topic -> consumerGroups` 内存倒排索引（默认 TTL 60 秒，过期后采用 Stale-While-Revalidate 无阻塞异步更新）；
  - 打开具体 Topic 详情页时仅向关联该 Topic 的消费组发起**按目标分区过滤**的 `ListConsumerGroupOffsetsSpec.topicPartitions(...)` 请求，不再全量扫描整个集群所有消费组。
- **`/consumers` 页面秒开与并发拉取**：
  - 启动 5 秒后后台预热一次快照，默认缓存 TTL 30 秒，支持 Stale-While-Revalidate（进入页面始终立即返回缓存快照，过期时后台异步刷新，不再阻塞浏览器转圈）；
  - `describeConsumerGroups` 与 `listConsumerGroupOffsets` 并发下发；`listOffsets` 仅查询已提交 offset 的分区；为各批 RPC 设置 15 秒上限超时；单次全量加载超过 2 秒自动打印 4 阶段耗时日志（`listGroups`、`describeAndOffsets`、`describeTopics`、`listOffsets`）；
  - `Refresh` 按钮点击后立即置灰并旋转图标，防止重复点击叠加请求。
- **彻底绕开 `kafka-clients 4.4.0` 在 `< 3.0` 集群上的 `OffsetFetch` 退避缺陷**：
  - Kafka `< 3.0` 不支持批量 `FindCoordinator v4`（KIP-699）和批量 `OffsetFetch v8`（KIP-709）。`kafka-clients 4.4.0` 的 `AdminApiDriver` 在多组批量请求回退为单组串行时，每成功 1 组仍会触发指数退避（最高 1 秒/组），导致几十个消费组拖延至 15–30 秒超时；
  - 在 `KafkaConsumerGroupAdminSource` 和 `KafkaHighLevelAdminClient` 中统一识别老版本集群，自动切换为**并发下发单组 `listConsumerGroupOffsets`**，完全绕开退避路径，并将批量扫描中的单组超时改为容错跳过。

| Kafka Broker 版本 | 协议支持情况 | 当前定制版执行策略 |
| --- | --- | --- |
| **< 3.0**（如 2.6.x / 2.7.x / 2.8.x） | 不支持 `FindCoordinator v4` / `OffsetFetch v8` / `ListGroups v5` | 缓存 `ListGroups` 降级，并发下发单组 `OffsetFetch`（无退避，百毫秒级完成） |
| **3.0 – 3.7**（如 3.4 / 3.6 / 3.7） | 支持批量 `OffsetFetch v8+`，不支持 `ListGroups v5` | 缓存 `ListGroups` 降级，并发下发单组 `OffsetFetch`（无退避，毫秒至百毫秒级） |
| **>= 3.8**（如 3.8 / 3.9 / 4.x） | 完整支持 `ListGroups v5` 与批量 `OffsetFetch v8+` | 直接走 `ListGroups v5` 与单次批量 `OffsetFetch` |

---

## 二、配置参数、启动命令与 JSON 接口

### 1. 推荐生产只读启动命令（JDK 17）
```bash
java -Xmx1024M -jar target/kafdrop-4.3.2-SNAPSHOT.jar \
  --server.port=9000 \
  --kafka.brokerConnect=<broker1>:9092,<broker2>:9092 \
  --topic.deleteEnabled=false \
  --topic.createEnabled=false \
  --jmx.port=9999
```

> 说明：
> - 若单台监控机同时运行多套集群的 Kafdrop，只需分别指定不同的 `--server.port`（如 `9001`、`9002`），管理端口会自动与 `--server.port` 保持一致；
> - 若某集群未开启 Broker JMX，省略 `--jmx.port` 即可，所有非 JMX 能力正常运行。

### 2. 新增配置项清单

| YAML 配置项 | 环境变量 | 默认值 | 说明 |
| --- | --- | --- | --- |
| `management.server.port` | `MANAGEMENT_SERVER_PORT` | 跟随 `server.port`（默认 `9000`） | Actuator 管理端口，默认复用 HTTP 服务端口 |
| `jmx.enabled` | `JMX_ENABLED` | 自动（配置了端口即启用） | 显式开启或关闭 Broker JMX 指标采集 |
| `jmx.port` | `JMX_PORT` | 空 | 集群统一的 Broker JMX 端口 |
| `jmx.broker-ports.<id>` | - | 空 | 可选，按 Broker ID 覆盖 JMX 端口 |
| `jmx.broker-hosts.<id>` | - | 空 | 可选，按 Broker ID 覆盖 JMX 连接地址 |
| `jmx.poll-interval-ms` | `JMX_POLL_INTERVAL_MS` | `15000` | JMX 后台轮询周期（毫秒，最小 `2000`） |
| `jmx.connect-timeout-ms` | `JMX_CONNECT_TIMEOUT_MS` | `5000` | JMX Socket 连接超时（毫秒） |
| `jmx.read-timeout-ms` | `JMX_READ_TIMEOUT_MS` | `5000` | JMX RMI 读取超时（毫秒） |
| `jmx.scrape-timeout-ms` | `JMX_SCRAPE_TIMEOUT_MS` | `20000` | 单 Broker 单轮采集总超时上限（毫秒） |
| `jmx.override-rmi-host` | `JMX_OVERRIDE_RMI_HOST` | `true` | 将 RMI Stub 地址重定向回 Broker 元数据主机 |
| `jmx.max-concurrency` | `JMX_MAX_CONCURRENCY` | `8` | 每轮 JMX 并发采集的最大 Broker 数 |
| `jmx.username` / `jmx.password` | `JMX_USERNAME` / `JMX_PASSWORD` | 空 | 可选，JMX 认证凭据 |
| `jmx.ssl` | `JMX_SSL` | `false` | 可选，开启 JMX SSL 连接 |
| `jmx.default-sort-by-message-rate` | `JMX_DEFAULT_SORT_BY_MESSAGE_RATE` | `true` | 开启 JMX 时首页 Topics 是否默认按 `Producer Message/Sec` 降序 |
| `consumers.cache-ttl-ms` | `CONSUMERS_CACHE_TTL_MS` | `30000` | `/consumers` 页面快照缓存有效期（毫秒） |
| `consumers.topic-index-ttl-ms` | `CONSUMERS_TOPIC_INDEX_TTL_MS` | `60000` | Topic 到消费组倒排索引缓存有效期（毫秒，`0` 为关闭索引） |
| `kraft.quorum-cache-ttl-ms` | `KRAFT_QUORUM_CACHE_TTL_MS` | `10000` | KRaft Quorum 状态缓存有效期（毫秒） |
| `cluster-version.cache-ttl-ms` | `CLUSTER_VERSION_CACHE_TTL_MS` | `60000` | Kafka 集群版本缓存有效期（毫秒） |

### 3. 新增 REST JSON 接口
- `GET /consumers`（请求头 `Accept: application/json`，支持 `?refresh=true`）：获取全集群消费组汇总快照（含状态、成员数、覆盖率与 Lag）。
- `GET /metrics/topics`：获取全集群及所有 Topic 的缓存 JMX 指标快照。
- `GET /metrics/topics/{name}`：获取指定 Topic 的 JMX 指标快照。
- `GET /metrics/brokers/{id}`：获取指定 Broker 的 JMX 指标快照。

---

## 三、代码结构与上游隔离说明

新增能力主要集中在独立包与独立静态资源中，最大程度降低同步上游时的冲突面：

- **新增独立功能包**：
  - `src/main/java/kafdrop/metrics/`：Broker/Topic JMX 采集、健康度指标、磁盘容量、分区分布辅助与 JSON Controller
  - `src/main/java/kafdrop/consumers/`：全集群消费组总览、并发 AdminClient 采集、缓存服务与消费组详情增强
  - `src/main/java/kafdrop/kraft/`：KRaft Quorum 采集、Voters 端点解析与 ZK 回退
  - `src/main/java/kafdrop/version/`：JMX + 元数据协议版本的集群版本识别
  - `src/main/java/kafdrop/service/TopicConsumerGroupIndex.java`：Topic 到消费组异步倒排索引
- **新增独立前端资源**：
  - `src/main/resources/templates/consumer-overview.ftlh`
  - `src/main/resources/templates/includes/*.ftlh`（6 个模块化局部模板）
  - `src/main/resources/static/css/cluster-overview.css`
  - `src/main/resources/static/js/topic-table-sort.js`、`consumer-table.js`
- **仅少量改动的上游文件**：
  - `pom.xml`、`src/main/resources/application.yml`
  - `KafkaHighLevelAdminClient.java`、`KafkaMonitorImpl.java`
  - `cluster-overview.ftlh`、`broker-detail.ftlh`、`topic-detail.ftlh`、`consumer-detail.ftlh`

---

## 四、构建与测试命令

运行全部自定义单元测试并打包可执行 Fat JAR（需 JDK 17）：
```bash
mvn -B package '-Dtest=kafdrop.version.*Test,kafdrop.kraft.*Test,kafdrop.consumers.*Test,kafdrop.metrics.*Test,kafdrop.model.*Test,kafdrop.service.*Test'
```

打包产物位于：`target/kafdrop-4.3.2-SNAPSHOT.jar`

> 提示：在 `zsh` 中 `-Dtest=...` 包含通配符 `*`，务必使用单引号包裹。

---

## 五、Git 分支规划与常用操作手册

### 1. 远程仓库与分支约定
- `origin`：个人 Fork 仓库（用于保存定制分支与发布 Tag）
- `upstream`：官方上游仓库（`https://github.com/obsidiandynamics/kafdrop.git`）
- `master`：始终与 `upstream/master` 保持严格同步，**不在 `master` 上直接提交定制代码**
- `feat/topic-jmx-metrics`：当前定制开发与发布分支

查看当前远程与分支状态：
```bash
git remote -v
git branch -vv
git log --oneline master..HEAD
```

### 2. 日常提交与推送定制分支
```bash
# 查看改动并确认不含任何敏感信息
git status
git diff

# 暂存并提交
git add <file1> <file2>
git commit -m "<type>: <concise summary>"

# 推送定制分支到个人 Fork
git push origin feat/topic-jmx-metrics
```

### 3. 发版打 Tag 与推送 Tag
推荐打附注标签（Annotated Tag），便于记录发布说明：
```bash
# 在当前 HEAD 打新 Tag
git tag -a v4.3.2-kraft-mon-2 -m "release: JDK 17 read-only monitoring build"

# 推送单个 Tag 到远端
git push origin v4.3.2-kraft-mon-2
```

如果需要将已有 Tag 移动到最新提交（例如修正最终发布点）：
```bash
# 移动本地 Tag 到当前 HEAD
git tag -fa v4.3.2-kraft-mon-1 -m "release: final v4.3.2-kraft-mon-1 build"

# 强制更新远端同名 Tag
git push -f origin v4.3.2-kraft-mon-1
```

删除误打的 Tag：
```bash
git tag -d <tag-name>
git push origin :refs/tags/<tag-name>
```

### 4. 同步官方上游更新（Rebase 方式）
当上游 `obsidiandynamics/kafdrop` 发布新版本时，按以下步骤保持定制分支干净地落在最新上游之上：
```bash
# 1. 拉取上游最新代码
git fetch upstream

# 2. 快进更新本地 master 并同步到个人 Fork
git checkout master
git merge --ff-only upstream/master
git push origin master

# 3. 将定制分支 rebase 到最新 master
git checkout feat/topic-jmx-metrics
git rebase master

# 若有少量模板或配置文件冲突，解决后执行：
# git add <resolved-files>
# git rebase --continue

# 4. 重跑全量单元测试并重新打包验证
mvn -B package '-Dtest=kafdrop.version.*Test,kafdrop.kraft.*Test,kafdrop.consumers.*Test,kafdrop.metrics.*Test,kafdrop.model.*Test,kafdrop.service.*Test'

# 5. 使用更安全的 --force-with-lease 推送 rebase 后的定制分支
git push --force-with-lease origin feat/topic-jmx-metrics
```

### 5. 公开仓库提交前隐私检查清单
因为 Fork 仓库为公开仓库，每次 `git commit` / `git push` 前请确认 `git diff` 不包含：
- 真实生产环境的 Broker IP、内网/云主机名、端口清单；
- 真实业务的 Topic 名称、Consumer Group 名称或业务日志片段；
- 任何账号密码、SASL 密钥、`kafka.properties`、truststore / keystore 证书文件；
- 本机绝对路径或个人环境专属配置。
