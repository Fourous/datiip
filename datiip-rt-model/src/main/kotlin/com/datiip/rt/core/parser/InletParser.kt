/*******************************************************************************
 * Copyright (c) 2020. DATIIP. All rights reserved.
 ******************************************************************************/

package com.datiip.rt.core.parser

import com.datiip.rt.common.config.ApplicationConfig
import com.datiip.rt.functor.datafactory.entity.Resource
import com.datiip.rt.metadata.MetaData
import com.datiip.rt.metadata.Table
import com.datiip.rt.metadata.model.Inlet
import com.datiip.rt.metadata.model.InletGroup
import com.datiip.rt.metadata.model.InletTypeEnum
import com.datiip.rt.functor.datafactory.DataFactoryService
import com.datiip.rt.functor.datafactory.DataFactoryServiceImpl
import com.datiip.rt.metadata.model.Deserializer
import com.datiip.rt.vo.request.InletVo
import kotlin.math.max

/**
 * 输入算子转换器
 *
 * created by Xiao Zeng on 2020/5/19
 */
class InletParser(private val modelID: String, val resources: List<Resource>) : Parser<List<InletVo>, List<InletGroup>> {

    private val dataFactoryService: DataFactoryService = DataFactoryServiceImpl()

    /**
     * 转换inlet输入算子，此处主要是关联kafka的连接信息，inlet读取算子分为三种类型：DIVERSION、ORIGIN、RESULT
     * ORIGIN:
     *     历程上的一个ORIGIN资源将会转换成一个kafka inlet
     *     原始数据的读取没有特殊处理，仅关联了kafka连接信息
     * DIVERSION:
     *     历程上的多个分流算子会合并为一个kafka inlet进行读取，后续再根据合并规则进行拆分
     *     经过分流模型过滤的数据可能是多种资源的混合数据，后续会将inlet读取出来的数据流进行拆分，拆分为多个单一数据的流，
     *     此处会保存inlet与资源之间的对应关系，后续会根据此信息对流进行拆分
     *     ps：此处需要两个保证前提：
     *                          1、每个inlet只有一种资源
     *                          2、任意两个资源的id都不相同
     * RESULT:
     *     历程上无RESULT类型数据的读取，当历程的输出算子输出类型为ORACLE时，其数据会输出到rtw_result topic中，其格式为RESULT类型
     *     目前仅分流入库模型用到了此类型的kafka inlet
     *
     * @param bean 输入算子列表
     */
    @Suppress("UNCHECKED_CAST")
    override fun parse(bean: List<InletVo>): List<InletGroup> {
        val inlets = mutableListOf<InletGroup>()
        // 根据输入算子的类型进行分组
        bean.groupBy { it.type }.forEach { (t, u) ->
            val groups = when (val inletType = InletTypeEnum.parse(t)) {
                // 对于所有分流类型的inlet，会将其资源合并构建成一个inletGroup，通过一个kafka inlet去读取
                InletTypeEnum.DIVERSION -> {
                    // 用于后续流的分拆，将单个的多资源混合流拆分为多个单资源的流
                    val inletStreamM = mutableMapOf<String, String>()
                    var parallelism = 1
                    u.forEach { inlet ->
                        // 资源输入检查，每个inlet只能接入一种资源
                        if (inlet.resources.size != 1) throw IllegalArgumentException("there can only be one resource in inlet.")
                        // 获取算子的最大并行度
                        parallelism = max(parallelism, inlet.parallelism)
                        // inlet名称-资源id映射，用于后续流的拆分
                        inletStreamM[inlet.name] = inlet.resources[0]
                    }
                    // 获取diversion_result的kafka连接信息
                    val datalake = dataFactoryService.getDatalake(ApplicationConfig.diversionKafkaDatalakeResourceID)
                    // 保存所有的原始资源表结构
                    val metaData = MetaData(resources.map { resource ->
                        Table(resource.resourceID, resource.columns)
                    })
                    // kafka消费id，需要每个模型都不相同，否则会导致同一个消费者组只有一个消费者能拿到数据，即其它模型拿不到属于自己的数据
                    val groupId = "${modelID}@diversion"

                    val properties = mutableMapOf<String, Any>()
                    // 添加kafka连接嘻嘻
                    properties.putAll(datalake.properties)
                    // 设置inlet读取的topic
                    properties["topics"] = "diversion_result"
                    // 设置inlet消费的组id
                    properties["groupID"] = groupId
                    // 设置inlet消费的位置
                    properties["autoOffsetReset"] = "latest"
                    val singleInlet = Inlet("", datalake.type, parallelism, properties, inletType.deserializer, datalake, metaData)
                    listOf(InletGroup("", singleInlet, inletType, MetaData(singleInlet.metadata.tables), inletStreamM))
                }
                // 如果是原始数据，则将每个inlet转换成一个kafka inlet
                InletTypeEnum.ORIGIN -> {
                    u.map { inlet ->
                        // 资源输入检查
                        if (inlet.resources.size != 1) throw IllegalArgumentException("there can only be one resource in inlet.")
                        val resourceID = inlet.resources[0]
                        // 找到当前资源的信息
                        val resource = resources.firstOrNull { it.resourceID == resourceID }
                            ?: throw IllegalArgumentException("resource [$resourceID] not found.")

                        // 目前只支持kafka，为了consumer的组唯一，通过拼接的方式避免重复
                        val groupId = "${modelID}@${inlet.name}"

                        val datalake = resource.datalake
                        val singleInlet = when (datalake.type) {
                            "kafka" -> {
                                // 具有相同结构的资源，直接合并topic、metadata即可
                                val topics: Set<String> = setOf(resource.tableName)
                                // inlet需要资源的表结构信息
                                val metaData = MetaData(listOf(Table(resource.resourceID, resource.columns)))
                                val properties = mutableMapOf<String, Any>()
                                properties.putAll(datalake.properties)
                                properties["topics"] = topics.joinToString(",")
                                properties["groupID"] = groupId
                                properties["autoOffsetReset"] = "latest"
                                properties["resourceID"] = resourceID
                                val splitter = inlet.splitter
                                val newSplit = if (splitter.isNullOrBlank()) "|++|" else splitter
                                InletTypeEnum.ORIGIN.deserializer = Deserializer("line", mapOf("csplit" to newSplit))
                                Inlet(inlet.name, datalake.type, inlet.parallelism, properties,
                                    Deserializer("line", mapOf("csplit" to newSplit)), datalake, metaData)
                            }
                            "oracle" -> {
                                throw IllegalArgumentException("oracle inlet is not supported now.")
                            }
                            else -> throw IllegalArgumentException("unknown datalake type: ${datalake.type}")
                        }

                        InletGroup(resourceID, singleInlet, inletType, MetaData(singleInlet.metadata.tables))
                    }
                }
                // 如果是rtw_result，直接使用单独的inlet读取
                InletTypeEnum.RESULT -> {
                    u.map { inlet ->
                        // 资源输入检查
                        if (inlet.resources.size != 1) throw IllegalArgumentException("there can only be one resource in inlet.")
                        val resourceID = inlet.resources[0]

                        // 所以两者需要查询数据工厂接口，获取资源的相关信息
                        val resource = resources.firstOrNull { it.resourceID == resourceID }
                            ?: throw IllegalArgumentException("resource [$resourceID] not found.")
                        val datalake = dataFactoryService.getDatalake(ApplicationConfig.loaderKafkaDatalakeResourceID)
                        val metaData = MetaData(listOf(Table(resource.resourceID, resource.columns)))

                        // 目前只支持kafka，为了consumer的组唯一，通过拼接的方式避免重复
                        val groupId = "${modelID}@${inlet.name}"

                        val properties = mutableMapOf<String, Any>()
                        properties.putAll(datalake.properties)
                        properties["topics"] = "rtw_result"
                        properties["groupID"] = groupId
                        properties["autoOffsetReset"] = "latest"
                        val singleInlet = Inlet(inlet.name, datalake.type, inlet.parallelism, properties, inletType.deserializer, datalake, metaData)
                        InletGroup(resourceID, singleInlet, inletType, MetaData(singleInlet.metadata.tables))
                    }
                }
            }
            inlets.addAll(groups)
        }
        return inlets
    }

}
