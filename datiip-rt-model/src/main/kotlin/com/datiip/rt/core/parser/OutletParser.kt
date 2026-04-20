/*******************************************************************************
 * Copyright (c) 2020. DATIIP. All rights reserved.
 ******************************************************************************/

package com.datiip.rt.core.parser

import com.datiip.rt.common.config.ApplicationConfig
import com.datiip.rt.common.config.ApplicationConfig.diversionModelID
import com.datiip.rt.common.config.ApplicationConfig.loaderModelID
import com.datiip.rt.metadata.model.Outlet
import com.datiip.rt.metadata.model.Serializer
import com.datiip.rt.functor.datafactory.DataFactoryService
import com.datiip.rt.functor.datafactory.DataFactoryServiceImpl
import com.datiip.rt.vo.request.OutletVo

/**
 * outlet算子解析器
 *
 * created by Xiao Zeng on 2020/5/19
 */
class OutletParser(val modelID: String) : Parser<List<OutletVo>, List<Outlet>> {

    private val dataFactoryService: DataFactoryService = DataFactoryServiceImpl()

    /**
     * 转换outlet输出算子
     * 根据传入的数据存储资源id确定数据的写入位置
     * 如果是分流模型，则写入位置为配置的kafka的diversion_result topic。分流模型的数据只能写入到kafka中
     * 如果是入库模型，写入位置为配置的默认oracle。入库模型的数据只能写到oracle中，提供ice SideOutput。
     * 如果是外部提交的模型，如果传入的存储资源id为空、globalOracle、默认的oracle，则将数据写入到配置的kafka的rtw_result topic
     *
     * 如果外部提交的模型需要写入到kafka中时，配置对应的kafka资源存储id，tableName指定为对应的topic名称即可。
     * 如果外部提交的模型需要写入到oracle中时，配置默认的oracle资源存储id即可，tableName指定为需要写入的数据库表名即可。
     *
     * @param bean 输入算子列表
     */
    @Suppress("UNCHECKED_CAST")
    override fun parse(bean: List<OutletVo>): List<Outlet> {
        return bean.map { outlet ->
            val sinkParallelism = outlet.parallelism
            val sinkDepends = outlet.depends

            val datalakeID = when (modelID) {
                diversionModelID -> {
                    // 如果未设置datalakeID，使用默认的Kafka
                    ApplicationConfig.diversionKafkaDatalakeResourceID
                }
                loaderModelID -> {
                    // 如果未设置datalakeID，使用默认的Oracle
                    ApplicationConfig.oracleResultDatalakeResourceID
                }
                else -> {
                    // 如果datalake配置为globalOracle， 则修改为globalKafka，先入到Kafka后再由loader model入到globalOracle
                    if (outlet.datalakeID.isEmpty() || outlet.datalakeID == "globalOracle" || outlet.datalakeID == ApplicationConfig.oracleResultDatalakeResourceID) ApplicationConfig.loaderKafkaDatalakeResourceID else outlet.datalakeID
                }
            }

            val datalake = dataFactoryService.getDatalake(datalakeID)
            when(modelID) {
                diversionModelID -> {
                    if (datalake.type != "kafka") {
                        throw IllegalArgumentException("diversion model outlet datalake can only be kafka type.")
                    }
                }
                loaderModelID -> {
                    if (datalake.type != "oracle") {
                        throw IllegalArgumentException("loader model outlet datalake can only be kafka type.")
                    }
                }
                else -> {
                    if (datalake.type != "kafka") {
                        throw IllegalArgumentException("user defined model outlet datalake can only be kafka type.")
                    }
                }
            }

            val resourceID = when (modelID) {
                diversionModelID -> {
                    // 如果没有配置tableName，使用默认的tableName
                    if (outlet.tableName.isEmpty()) "diversion_result"  else outlet.tableName
                }
                loaderModelID -> {
                    if (outlet.tableName.isEmpty()) {
                        throw IllegalArgumentException("tablename of loader model outlet must be specify")
                    }

                    outlet.tableName
                }
                else -> {
                    // 如果datalake配置为globalOracle， 先数据先入到rtw_result后再由loader model入到指定的表
                    if (outlet.datalakeID == "globalOracle" || outlet.datalakeID == ApplicationConfig.oracleResultDatalakeResourceID) "rtw_result" else outlet.tableName
                }
            }
            // 目前不存在需要向原始数据中写入数据的需求
            val serializer = when (resourceID) {
                "diversion_result" -> {
                    Serializer("diversionLine", mutableMapOf())
                }
                else -> {
                    Serializer("rtResultLine", mutableMapOf())
                }
            }

            val sinkProperties = mutableMapOf<String, Any>()
            sinkProperties.putAll(datalake.properties)
            // 配置写入的kafka topic
            sinkProperties["topic"] = resourceID
            // 如果数据需要写到oracle中，那么模型数据输出的位置为默认kafka的rtw_result topic
            // 此处需要向kafka序列化器中设置tableName属性，这会影响到Jobhandler.createResultTables中创建结果表，如果未设置则不会创建结果表
            if (resourceID == "rtw_result") {
                // 数据入到rtw_result时，数据将走数据入库流程，bean.tableName代表要入库的表名
                serializer.properties["tableName"] = outlet.tableName
            }
            Outlet(
                outlet.name,
                datalake.type,
                sinkParallelism,
                sinkProperties,
                serializer,
                datalake,
                listOf(sinkDepends)
            )
        }
    }
}
