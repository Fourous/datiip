/*******************************************************************************
 * Copyright (c) 2020. DATIIP. All rights reserved.
 ******************************************************************************/

package com.datiip.rt.functor.datafactory

import avro.shaded.com.google.common.cache.Cache
import avro.shaded.com.google.common.cache.CacheBuilder
import com.datiip.rt.common.config.ApplicationConfig
import com.datiip.rt.functor.datafactory.df.HuaweiKafkaDatalakeParser
import com.datiip.rt.functor.datafactory.df.KafkaResourceParser
import com.datiip.rt.functor.datafactory.df.OracleDatalakeParser
import com.datiip.rt.functor.datafactory.df.OracleResourceParser
import com.datiip.rt.functor.datafactory.df.TeligenKafkaDatalakeParser
import com.datiip.rt.functor.datafactory.entity.Resource
import com.datiip.rt.metadata.Column
import com.datiip.rt.metadata.model.Datalake
import com.datiip.rt.util.HttpClient
import com.fasterxml.jackson.databind.DeserializationFeature
import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.databind.node.ArrayNode
import com.fasterxml.jackson.databind.node.ObjectNode
import com.fasterxml.jackson.module.kotlin.registerKotlinModule
import org.slf4j.LoggerFactory
import java.util.concurrent.CompletableFuture
import java.util.concurrent.TimeUnit

/**
 * 数据工厂查询服务实现
 *
 * created by ZhiHui Liu on 2020/5/18
 */
class DataFactoryServiceImpl : DataFactoryService {

    private val logger = LoggerFactory.getLogger(DataFactoryServiceImpl::class.java)

    /**
     * 数据库查询信息地址
     */
    private val warehouseResourceQuery = ApplicationConfig.warehouseResourceQuery

    /**
     * 表结构信息查询地址
     */
    private val normResourceQuery = ApplicationConfig.normResourceQuery

    /**
     * 表结构信息缓存，过期时间30分钟
     */
    private val resourceCache: Cache<String, Resource> =
        CacheBuilder.newBuilder().expireAfterWrite(30, TimeUnit.MINUTES).build()

    /**
     * 数据库信息缓存，过期时间30分钟
     */
    private val datalakeCache: Cache<String, Datalake> =
        CacheBuilder.newBuilder().expireAfterWrite(30, TimeUnit.MINUTES).build()

    /**
     * 数据库信息解析责任链，查询到的数据库配置信息沿着责任链依次进行解析
     * 若能解析则返回解析结果，不能解析将传递给写一个节点进行解析，直到链尾
     * ps：如果整个链都无法解析，则会抛出异常，需要添加新的链节点
     */
    private val datalakeChain = OracleDatalakeParser().apply {
        this.add(this, HuaweiKafkaDatalakeParser(), TeligenKafkaDatalakeParser())
    }

    /**
     * 表结构信息解析责任链，查询到的数据库配置信息沿着责任链依次进行解析
     * 若能解析则返回解析结果，不能解析将传递给写一个节点进行解析，直到链尾
     * ps：如果整个链都无法解析，则会抛出异常，需要添加新的链节点
     */
    private val resourceChain = OracleResourceParser(this).apply {
        this.add(this, KafkaResourceParser(this@DataFactoryServiceImpl))
    }

    private val objectMapper: ObjectMapper = ObjectMapper().registerKotlinModule()
        .disable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)

    /**
     * 多线程查询资源信息列表
     *
     * @param resourceIDs 资源id列表
     */
    override fun getResources(resourceIDs: List<String>): List<Resource> {
        logger.info("batch query resource from data factory interface, $resourceIDs.")
        val futureList: MutableList<CompletableFuture<Resource>> = mutableListOf()
        for (resourceID in resourceIDs) {
            val completableFuture = CompletableFuture.supplyAsync { getResource(resourceID) }
            completableFuture.join()
            futureList.add(completableFuture)
        }
        val result = futureList.map { it.get(10, TimeUnit.SECONDS) }
        logger.info("batch query resource from data factory interface successfully.")
        return result
    }

    /**
     * 查询资源信息
     *
     * @param resourceID 资源id
     */
    override fun getResource(resourceID: String): Resource {
        return if (ApplicationConfig.isDataFromShujiang) {
            resourceCache.get(resourceID) {
                logger.info("resource $resourceID does not exist or expired.")
                logger.info("query resource from data factory interface, $resourceID.")
                val norm = HttpClient.get("$normResourceQuery?sjzybsf=$resourceID&isGetMeta=true")
                    ?: throw RuntimeException("get norm information from data factory exceptionally.")
                val objectNode = objectMapper.readValue(norm, ObjectNode::class.java)
                val status = objectNode["status"].intValue()
                if (status == 0) {
                    val result = objectNode["result"]
                    val dataResourceInfo = result["dataResourceInfo"]
                    val tableType = dataResourceInfo["sjzylx"].textValue()
                    val dbResourceID = dataResourceInfo["sjzydyk"].textValue()
                    val dbResourceType = dataResourceInfo["sjzydylx"].textValue()
                    val tableName = dataResourceInfo["sjzydybm"].textValue()
                    val dataResourceInfoMetaList = result["dataResourceInfoMetaList"] as ArrayNode
                    val resource = (resourceChain.parse(
                        dataResourceInfoMetaList,
                        dbResourceID,
                        dbResourceType,
                        resourceID,
                        tableType,
                        tableName
                    )
                        ?: throw RuntimeException("parse resource information exceptionally, $resourceID"))
                    logger.info("query resource from data factory interface successfully.")
                    resource
                } else {
                    logger.error("query resource from data factory interface exceptionally, $resourceID.")
                    throw RuntimeException("$resourceID does not exists.")
                }
            }
        } else {
            return getResourceFromConfig(resourceID)
        }
    }

    fun getResourceFromConfig(resourceID: String): Resource {
        logger.info("resource $resourceID gets data struct")
        var ls: MutableList<Column> = mutableListOf()
        ApplicationConfig.RES_MONITOR_DATIIP.forEach {
            var name = it["name"] as String
            var type = it["type"] as String
            ls.add(Column(name, type))
        }
        return Resource(
            resourceID, ls, resourceID, getDatalake(resourceID)
        )
    }


    /**
     * 查询数据库信息
     *
     * @param datalakeID 数据库资源id
     */
    override fun getDatalake(datalakeID: String): Datalake {
        return if (ApplicationConfig.isDataFromShujiang) {
            datalakeCache.get(datalakeID) {
                logger.info("datalake $datalakeID does not exist or expired.")
                logger.info("query datalake from data factory interface, $datalakeID.")
                val datalakeJsonString = HttpClient.get("$warehouseResourceQuery?resourceId=$datalakeID")
                    ?: throw RuntimeException("get datalake information from data factory exceptionally.")
                val objectNode = objectMapper.readValue(datalakeJsonString, ObjectNode::class.java)
                val status = objectNode["status"].intValue()
                if (status == 0) {
                    val datalake = (datalakeChain.parse(objectNode)
                        ?: throw RuntimeException("parse datalake information exceptionally, $datalakeID"))
                    logger.info("query datalake from data factory interface successfully.")
                    datalake
                } else {
                    logger.error("query resource from data factory interface exceptionally, $datalakeID.")
                    throw RuntimeException("$datalakeID does not exists.")
                }
            }
        } else {
            when (datalakeID) {
                ApplicationConfig.diversionKafkaDatalakeResourceID,
                ApplicationConfig.loaderKafkaDatalakeResourceID -> {
                    val properties: MutableMap<String, Any> = mutableMapOf()
                    var diversionAndLoaderKafka = ApplicationConfig.diversionAndLoaderKafka
                    properties["bootstrap.servers"] = diversionAndLoaderKafka["url"] ?: ""
                    var isSecurity: Boolean = ApplicationConfig.diversionAndLoaderKafka.get("isSecurity") as Boolean
                    if (isSecurity) {
                        properties["kerberos.domain.name"] = diversionAndLoaderKafka["domainName"] ?: ""
                        properties["sasl.kerberos.service.name"] = diversionAndLoaderKafka["serviceName"] ?: ""
                        properties["security.protocol"] = diversionAndLoaderKafka["securityProtocol"] ?: ""
                    }
                    Datalake(datalakeID, "kafka", properties)
                }
                ApplicationConfig.oracleResultDatalakeResourceID -> {
                    val properties: MutableMap<String, Any> = mutableMapOf()
                    var resultOracle = ApplicationConfig.resultOracle
                    properties["url"] = resultOracle["url"] ?: ""
                    properties["username"] = resultOracle["user"] ?: ""
                    properties["password"] = resultOracle["password"] ?: ""
                    properties["driverClassName"] = resultOracle["driverClassName"] ?: ""
                    Datalake(datalakeID, "oracle", properties)
                }
                else -> {
                    val properties: MutableMap<String, Any> = mutableMapOf()
                    var resultKafka = ApplicationConfig.resKafka
                    properties["bootstrap.servers"] = resultKafka["url"] ?: ""
                    var isSecurity: Boolean = ApplicationConfig.resKafka.get("isSecurity") as Boolean
                    if (isSecurity) {
                        properties["kerberos.domain.name"] = resultKafka["domainName"] ?: ""
                        properties["sasl.kerberos.service.name"] = resultKafka["serviceName"] ?: ""
                        properties["security.protocol"] = resultKafka["securityProtocol"] ?: ""
                    }
                    Datalake(datalakeID, "kafka", properties)
                }

            }
        }
    }
}
