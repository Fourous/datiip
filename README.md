# datiip-rt

`datiip-rt` 是一个基于 Kotlin、Ktor、Apache Flink 的实时模型管理与流式计算工程。项目围绕“模型注册、任务提交、算子编排、Flink 作业运行、语音类场景任务管理”组织代码，采用 Gradle 多模块结构拆分公共能力、控制 API、模型调度、算子实现和语音服务接口。

当前仓库适合作为实时计算平台的服务端工程、Flink 任务编排工程、数据处理算子库或旧系统本地化改造参考使用。它不是一个开箱即用的纯前端/单体 Web 项目，完整生产运行通常依赖 Flink、Kafka、Redis、Oracle/MySQL、外部数据资源服务及若干业务引擎。

## 技术栈

- 语言：Kotlin 1.3.x、Java 8
- 构建：Gradle 5.x，多模块工程
- Web 框架：Ktor 1.2.x，Netty Server
- 实时计算：Apache Flink 1.7.2，Kafka Connector
- 数据访问：MyBatis、Druid、Oracle JDBC、MySQL JDBC
- 缓存/状态：Redis、Redisson、Jedis
- 序列化：Jackson、FastJSON
- 打包：ShadowJar、Gradle application plugin

## 目录结构

```text
.
├── bin/                         # 发布包启动脚本
├── build.gradle                 # 根 Gradle 构建脚本，统一插件、仓库、打包任务
├── dependencies.gradle          # 全局依赖版本与依赖坐标定义
├── settings.gradle              # Gradle 多模块声明
├── gradle.properties            # 本地 Gradle/JDK 配置
├── conf/                        # 本地/发布配置目录，已被 .gitignore 忽略
├── libs/                        # 本地私有依赖目录，已被 .gitignore 忽略
├── datiip-rt-common/            # 公共基础模块
├── datiip-rt-controller/        # 控制面 API 服务，模型/任务/算子管理入口
├── datiip-rt-functor/           # Flink 算子、输入输出适配、规则与业务算子库
├── datiip-rt-model/             # 模型解析、Flink 作业调度、任务生命周期管理
└── datiip-rt-service/           # 语音类业务服务接口封装
```

说明：

- `build/`、`.gradle/`、`logs/`、`dokka-cache/` 等构建产物和缓存目录不应提交。
- `conf/` 存放运行配置，可能包含环境地址、数据库账号等信息，默认不纳入版本管理。
- `libs/` 用于放置无法从 Maven 仓库获取的本地 jar，默认不纳入版本管理；优先使用 Maven 依赖。

## 模块构成

### datiip-rt-common

公共基础模块，提供多个子模块共享的基础对象和工具能力。

主要内容：

- `common/config`：应用配置读取与运行参数封装。
- `common/netty`：内部注册、模型信息、任务通信相关 Netty 协议与处理器。
- `common/vo`：模型、任务、语音业务相关 VO。
- `common/row`、`common/rowtypeinfo`：Flink Row 数据结构辅助。
- `common/function`：通用 Flink Function、指标抽取、分流相关基础实现。
- `common/geo`：地理位置、GeoHash、坐标转换相关工具。
- `mybatis`、`util`：数据库与通用工具类。

该模块是其他模块的公共依赖，通常不独立启动。

### datiip-rt-controller

控制面 API 服务，也是项目主要 Web 入口。它基于 Ktor 暴露模型、任务、算子、Flink SQL 等管理接口，并在非本地开发模式下启动后台调度与同步服务。

主要职责：

- 模型注册、查询、启动、停止、删除。
- 任务提交、任务状态查询和任务管理。
- 算子管理接口。
- Flink 作业相关控制入口。
- 本地开发健康检查接口：`GET /health`。

入口配置：

- Ktor 模块：`com.datiip.rt.ctl.ApplicationKt.main`
- 默认端口：`8083`
- 主入口：`datiip-rt-controller/src/main/kotlin/com/datiip/rt/ctl/Application.kt`

### datiip-rt-functor

算子库模块，包含数据流算子、输入/输出适配、规则判断、异步函数、语音类算子等 Flink 运行时组件。

主要内容：

- `dataflow`：数据流业务算子，如过滤、分流、关联、聚合、统计、截取、合并、语音类处理等。
- `inlet`：输入适配，目前包含 Kafka 输入相关能力。
- `outlet`：输出适配，包含 Kafka、JDBC、Ice 等输出相关能力。
- `rule`：规则匹配与条件判断。
- `scalar`：标量函数与日期处理能力。
- `datafactory`：数据资源解析与数据工厂适配。
- `mapper`、`dao`、`entity`：算子元数据持久化相关代码。

该模块主要被 `controller` 和 `model` 调用，并作为 Flink 作业运行时依赖使用。

### datiip-rt-model

模型管理与 Flink 作业调度核心模块。它负责把模型 JSON/任务定义解析成可运行的 Flink 作业，并管理任务生命周期。

主要内容：

- `core`：任务调度、作业管理、Flink/Yarn/Standalone 模式适配。
- `core/parser`：模型、输入、输出、runlet 解析。
- `schema`：模型 JSON Schema 与任务 Schema。
- `service`：模型、任务、算子、Flink 指标服务。
- `sync`：模型状态同步。
- `dao`、`mapper`、`entity`：模型、任务、Yarn Session 等持久化对象。
- `async`：异步消息消费与模型消息处理。

该模块依赖 Flink、Kafka、数据库和项目公共/算子模块，是实时任务运行控制的核心。

### datiip-rt-service

语音类业务服务模块，基于 Ktor 暴露语音中台相关接口。

主要内容：

- 声纹布控。
- 目标号码语音订阅。
- 关键词、语种、声纹比对、音频指纹等语音类任务管理。
- 对 `datiip-rt-model` 和 `datiip-rt-functor` 的业务编排封装。

入口配置：

- Ktor 模块：`com.datiip.rt.svr.ApplicationKt.main`
- 主入口：`datiip-rt-service/src/main/kotlin/com/datiip/rt/svr/Application.kt`

## 运行环境

推荐基础环境：

- JDK 8
- Gradle 5.6.x 或使用本地已安装 Gradle
- 可访问 Maven Central
- Redis，本地开发默认：`127.0.0.1:6379`
- Oracle，本地开发默认：`jdbc:oracle:thin:@127.0.0.1:1521/XEPDB1`
- Flink 1.7.2 运行环境，生产或联调需要配置 JobManager、Yarn Session 或 Standalone
- Kafka，运行涉及 Kafka 输入/输出的模型时需要

本地开发配置中已加入 `model.localDev = true`。该模式下 `controller` 启动后不会自动拉起后台模型调度、状态同步等生产运行服务，便于先验证 Web 服务和接口是否可用。

## 常用命令

构建全部模块：

```bash
./gradlew build -x test
```

如果仓库没有提交 Gradle Wrapper，可使用本机 Gradle：

```bash
gradle build -x test
```

启动 controller：

```bash
java -jar datiip-rt-controller/build/libs/datiip-rt-controller-1.0.0.jar
```

健康检查：

```bash
curl http://127.0.0.1:8083/health
```

打发布包：

```bash
gradle releaseTar
```

## 配置说明

主要配置文件位于：

- `datiip-rt-controller/src/main/resources/application.conf`
- `datiip-rt-controller/src/main/resources/service.conf`
- `conf/`

关键配置项：

- `ktor.deployment.port`：HTTP 服务端口，默认 `8083`。
- `model.localDev`：本地开发模式开关，`true` 时跳过生产后台服务启动。
- `model.registerServer`：模型注册中心/内部通信地址。
- `model.flink`：Flink JobManager、RPC、REST 等连接信息。
- `model.flinkDevelopMod`：Flink 运行模式，如 `yarn-session`、`per-job`、`standalone`。
- `model.redis.singleServerConfig.address`：Redis 地址。
- `datalake.druid.system`：系统数据库连接信息。
- `model.warehouseResourceQuery`、`model.normResourceQuery`：外部数据资源服务地址。

生产环境应根据部署拓扑修改这些配置，并避免把真实账号、内网地址、密钥等敏感信息提交到仓库。

## 适用范围

适合用于：

- 实时数据处理平台的模型管理后台。
- 基于 Flink 的流式任务编排、提交、启停和状态管理。
- Kafka/Flink/Redis/Oracle 等中间件组合下的数据处理服务。
- 规则算子、数据清洗、分流、聚合、关联、语音类监控等业务场景。
- 老项目迁移、本地化改造、运行环境梳理和二次开发。

不适合直接用于：

- 不依赖 Flink/Kafka/数据库的轻量级单体 Web 应用。
- 纯前端项目或移动端项目。
- 无外部中间件的独立离线工具。
- 未配置数据源、模型元数据和 Flink 集群的生产运行场景。

## 开发注意事项

- 不要提交 `libs/` 下的依赖包，缺失依赖应优先通过 Maven 坐标解决。
- 不要提交 `conf/` 中的环境配置和敏感信息。
- 不要提交 `build/`、`.gradle/`、`logs/`、`dokka-cache/` 等生成文件。
- 涉及 Flink 版本升级时，需要同步检查 Kafka Connector、Scala 后缀、Flink shaded 依赖和运行集群版本。
- 涉及数据库配置变更时，需要同步检查 MyBatis mapper、Druid 配置和本地/生产配置隔离。
- 涉及算子新增时，建议同时补充模型 JSON 示例、输入输出字段说明和对应测试。

## 当前本地化改造说明

当前版本已做过本地运行适配：

- 将默认服务地址调整为 `127.0.0.1`。
- 增加 `GET /health` 健康检查接口。
- 增加 `model.localDev` 配置，避免本地启动时自动拉起生产后台任务。
- 将数据库、Redis、Flink 等配置改为本地可替换的默认值。
- 将部分无法直接解析的 Ice 运行依赖替换为本地 stub，以便本地构建通过。

如果需要恢复生产运行，需要重新确认外部服务地址、Flink 集群模式、数据库账号、Redis 地址、Kafka 集群地址和业务引擎地址。
