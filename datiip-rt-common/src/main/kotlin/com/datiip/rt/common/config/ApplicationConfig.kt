/*******************************************************************************
 * Copyright (c) 2020. DATIIP. All right reserved.
 ******************************************************************************/

package com.datiip.rt.common.config

import com.datiip.rt.metadata.model.Datalake
import com.typesafe.config.Config
import com.typesafe.config.ConfigFactory
import org.apache.flink.configuration.Configuration
import java.net.InetSocketAddress
import java.net.URI

/**
 * created by Xiao Zeng on 2020/4/2
 */
object ApplicationConfig {
    /* 读取application.conf，加载配置文件 start */
    private val config: Config = ConfigFactory.load()
    /* 读取application.conf，加载配置文件 end */

    val localDev: Boolean = config.hasPath("model.localDev") && config.getBoolean("model.localDev")

    /* 注册中心地址. start */
    val registerServer: InetSocketAddress = InetSocketAddress(
        config.getString("model.registerServer.address"), config.getInt("model.registerServer.port"))
    /* 注册中心地址. end */

    /* 注册中心地址. start */
    val bindRegisterServer: InetSocketAddress = InetSocketAddress(config.getInt("model.registerServer.bindport"))
    /* 注册中心地址. end */

    /* druid数据源. start */
    val modelDataSourceConfig = config.getConfig("model.druid").entrySet().asSequence().map {
        it.key to it.value.unwrapped().toString()
    }.toMap()
    /* druid数据源. end */

    /* flink 集群部署模式 */
    val flinkSecurityMod = config.getString("model.flinkSecurityMod")
    val flinkDevelopMod = config.getString("model.flinkDevelopMod")
    val flinkApplicationID = when (flinkDevelopMod) {
        "yarn-session" -> config.getString("model.flinkApplicationID")
        else -> ""
    }
    val flinkPrincipal = config.getString("model.flinkPrincipal")

    /* flink 配置目录 */
    val flinkConfPath = config.getString("model.flinkConfPath")

    /* flink jobmanager的连接地址. start */
    val flinkConfig: Configuration = Configuration().apply {
        config.getConfig("model.flink").entrySet().asSequence().forEach {
            this.setString(it.key, it.value.unwrapped().toString())
        }
    }
    /* flink jobmanager的连接地址. end */

    /* flink jobmanager taskmanager slot等资源. start */
//    val flinkConfigMemory: Configuration = Configuration().apply {
//        config.getConfig("model.flinkMemory").entrySet().asSequence().forEach {
//            this.setString(it.key, it.value.unwrapped().toString())
//        }
//    }
    /* flink jobmanager taskmanager slot等资源. end */

    /* flink job 依赖jar包目录 */
    var flinkJarPath: String = config.getString("model.flinkJarPath")

    //var flinkDistJarPath: String = config.getString("model.flinkDistJarPath")

    val flinkProvidedUserJarFiles: String = config.getString("model.flinkProvidedUserJarFiles")

    /* mapper接口扫描包配置*/
    var mapperInterfacePackage: String = config.getString("model.mapper.interface")

    /* mapper xml扫描包配置*/
    var mapperXmlPackage: String = config.getString("model.mapper.xml")

    /* 模型失去心跳临界值，超出临界值模型将被重启 */
    const val JOB_IDLE_COUNT_LIMIT = 3

    /* 入库模型ID */
    const val loaderModelID = "loader"

    /* 分流模型ID */
    const val diversionModelID = "diversion"

    /* 数据工厂数据仓库连接信息查询url */
    val warehouseResourceQuery: String = config.getString("model.warehouseResourceQuery")

    /* 数据目录信息查询 */
    val normResourceQuery: String = config.getString("model.normResourceQuery")

    val isDataFromShujiang: Boolean = config.getBoolean("model.isDataFromShujiang")
    /* 分流模型默认的kafka datalake */
    val diversionKafkaDatalakeResourceID: String = if (isDataFromShujiang) config.getString("model.diversionKafkaDatalakeResourceID") else "diversion_result"

    /* 数据入库与异步通知模型默认的kafka datalake */
    var loaderKafkaDatalakeResourceID: String = if (isDataFromShujiang) config.getString("model.loaderKafkaDatalakeResourceID") else "rtw_result"

    /* 数据入库与异步通知模型默认的oracle结果库datalake */
    var oracleResultDatalakeResourceID: String = if (isDataFromShujiang) config.getString("model.oracleResultDatalakeResourceID") else "rtw_result_table"

    /* redis配置与解析 start*/
    val redisConfig: org.redisson.config.Config = org.redisson.config.Config().apply {
        when {
            config.hasPath("model.redis.sentinelServersConfig") -> {
                val useSentinelServers = this.useSentinelServers()
                config.getString("model.redis.sentinelServersConfig.sentinelAddresses").split(",").forEach {
                    useSentinelServers.addSentinelAddress(it)
                }
            }
            config.hasPath("model.redis.masterSlaveServersConfig") -> {
                val useMasterSlaveServers = this.useMasterSlaveServers()
                useMasterSlaveServers.masterAddress = URI.create(config.getString("model.redis.masterSlaveServersConfig.masterAddress"))
                config.getString("model.redis.masterSlaveServersConfig.slaveAddresses").split(",").forEach {
                    useMasterSlaveServers.addSlaveAddress(it)
                }
            }
            config.hasPath("model.redis.singleServerConfig") -> {
                val useSingleServer = this.useSingleServer()
                useSingleServer.setAddress(config.getString("model.redis.singleServerConfig.address"))
                useSingleServer.setTimeout(300000)
            }
            config.hasPath("model.redis.clusterServersConfig") -> {
                val useClusterServers = this.useClusterServers()
                config.getString("model.redis.clusterServersConfig.nodeAddresses").split(",").forEach {
                    useClusterServers.addNodeAddress(it)
                }
            }
            config.hasPath("model.redis.elasticacheServersConfig") -> {
                val useElasticacheServers = this.useElasticacheServers()
                config.getString("model.redis.elasticacheServersConfig.nodeAddresses").split(",").forEach {
                    useElasticacheServers.addNodeAddress(it)
                }
            }
            config.hasPath("model.redis.replicatedServersConfig") -> {
                val useReplicatedServers = this.useReplicatedServers()
                config.getString("model.redis.replicatedServersConfig.nodeAddresses").split(",").forEach {
                    useReplicatedServers.addNodeAddress(it)
                }
            }
            else -> {
                throw IllegalArgumentException("unknown redis configuration, " +
                    "only [sentinelServersConfig|masterSlaveServersConfig|singleServerConfig|clusterServersConfig|elasticacheServersConfig|replicatedServersConfig] is allowed.")
            }
        }
    }

    /* redis配置与解析 end*/
    const val redisMetricKeyPrefix = "Flink_Metric"

    /* 输出算子存储持久化,设置批量入库,时间和数据量 */
    val loaderTime: Long = config.getLong("model.loaderTime")
    val loaderSize: Int = config.getInt("model.loaderSize")

    val cacheExpire: Long = config.getLong("model.cacheExpire")
    val failCacheExpire: Int = config.getInt("model.failCacheExpire")
    val capacity: Int = config.getInt("model.capacity")
    val preCacheNum: Int = config.getInt("model.preCacheNum")

    /* 带窗口的声纹比对 voiceKeyA字段 voiceKeyB 字段 引擎地址*/
    val voiceKeyA: String = config.getString("model.voiceKeyA")
    val voiceKeyB: String = config.getString("model.voiceKeyB")
    val engineUrl: String = config.getString("model.engineUrl")
    /*数据工场指标接口*/
    val pickMetricCompletionUrl: String = config.getString("model.pickMetricCompletionUrl")
    /*table_url表字典接口*/
    val tableUrl: String = config.getString("model.tableUrl")


    var diversionAndLoaderKafka= if(!isDataFromShujiang) config.getConfig("model.diversionAndLoaderKafka").entrySet().asSequence().map {
        it.key to it.value.unwrapped()
    }.toMap() else mapOf()

    var resKafka = if(!isDataFromShujiang) config.getConfig("model.resKafka").entrySet().asSequence().map {
        it.key to it.value.unwrapped()
    }.toMap() else mapOf()

    var resultOracle = if(!isDataFromShujiang) config.getConfig("model.resultOracle").entrySet().asSequence().map {
        it.key to it.value.unwrapped()
    }.toMap() else mapOf()

    var RES_MONITOR_DATIIP = if(!isDataFromShujiang) config.getObjectList("model.RES_MONITOR_DATIIP").map {
        it.entries.asSequence().map { it.key to it.value.unwrapped() }.toMap()
    } else listOf()


}
