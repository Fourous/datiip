package com.datiip.rt.core

import com.datiip.rt.common.FlinkStream
import com.datiip.rt.common.config.ApplicationConfig
import com.datiip.rt.common.function.diversion.SplitFunction
import com.datiip.rt.common.function.netty.RegisterMonitorSourceFunction
import com.datiip.rt.core.parser.InletParser
import com.datiip.rt.core.parser.RunletParser
import com.datiip.rt.functor.FunctorFactory
import com.datiip.rt.functor.datafactory.DataFactoryServiceImpl
import com.datiip.rt.functor.dataflow.DataFlowType
import com.datiip.rt.metadata.MetaData
import com.datiip.rt.metadata.model.InletTypeEnum
import com.datiip.rt.metadata.model.Runlet
import com.datiip.rt.vo.request.MiddleModelVo
import com.fasterxml.jackson.databind.DeserializationFeature
import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.module.kotlin.registerKotlinModule
import org.apache.flink.api.java.typeutils.RowTypeInfo
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment
import org.apache.flink.types.Row
import java.util.UUID

/**
 * 对于指定的模型json，查询指定计算节点的输出结果信息
 *
 * created by Xiao Zeng on 2020/10/23
 */
class MiddleModelJobHandler(
    val middleModelVo: MiddleModelVo
) {

    private val dataFactoryService = DataFactoryServiceImpl()

    /**
     * 根据传入的模型json，以及指定的runlet、stream名称，查询该算子的输出数据结构
     * 此处的执行逻辑与普通模型的构建逻辑类似，只是不会对outlet算子进行处理，
     * 在依次构建runlet的过程中，会比对目标runlet名称，如果一致则获取该runlet前置计算算子输出RowTypeInfo的resultData属性的RowTypeInfo信息
     * 将二级RowTypeInfo的属性名称返回出去
     */
    fun getMiddleResultColumns(): List<String> {
        val modelID = UUID.randomUUID().toString()
        // 获取所有的资源信息
        val resourceIDs = middleModelVo.inlets.map { it.resources[0] }.toList()
        val resources = dataFactoryService.getResources(resourceIDs)
        // 对inlet进行转换
        val inlets = InletParser(modelID, resources).parse(middleModelVo.inlets)
        // 对runlet进行转换
        val runlets = RunletParser().parse(middleModelVo.runlets)
        // 获取本地flink执行环境
        val environment = StreamExecutionEnvironment.getExecutionEnvironment()
        // 添加netty通信算子
        val missionDataStream = environment.addSource(RegisterMonitorSourceFunction(modelID, ApplicationConfig.registerServer))
        // 待查询的runlet名称
        val targetRunletName = middleModelVo.targetRunletName
        // 待查询的stream名称
        val targetStreamName = middleModelVo.targetStreamName
        // key ---> runlet name
        // value ---> key ---> stream name
        //            value ---> FlinkStream<Row>
        val streams: MutableMap<String, Map<String, FlinkStream<Row>>> = mutableMapOf()
        // 指定的runlet的输出结果字段
        val columns: MutableList<String> = mutableListOf()
        inlets.forEach {
            val inlet = it.inlet
            val stream = FunctorFactory.getInletFunctor(inlet.type, "", inlet)!!.invoke(environment, missionDataStream).iterator().next().value.dataStream
            when (it.inletType) {
                InletTypeEnum.DIVERSION -> {
                    // key ---> resourceID
                    // value ---> inletName
                    val inletStreamM = it.inletStreamM
                    // 获取tableName即resourceID所在的下标
                    val rowTypeInfo = stream.type as RowTypeInfo
                    // split已被废弃，但由于side output之后进行union操作会导致获取不到数据，暂时使用split
                    val tableNameIndex = rowTypeInfo.getFieldIndex("tableName")
                    // 将流进行拆分
                    val singleOutputStreamOperator = stream.split(SplitFunction(tableNameIndex))
                    val tableM = it.metadata.tables.map { table ->
                        table.name to table
                    }.toMap()
                    // 遍历所有的output tag，逐个获取对应的流，并获取该流对应的inletName，然后存入streams集合中，用于后续任务的构建
                    inletStreamM.forEach { (t, u) ->
                        // 获取单个资源的流
                        val singleResourceStream = singleOutputStreamOperator.select(u)
                        // 获取该流对应的metadata即表结构信息
                        val table = tableM[u] ?: throw IllegalArgumentException("table [$u] not found.")
                        // 根据对应关系将上述信息存入streams集合中
                        streams[t] = mapOf(u to FlinkStream(MetaData(listOf(table)), singleResourceStream))
                    }
                }
                else -> {
                    streams[inlet.name] = mapOf(it.resourceID to FlinkStream(it.metadata, stream))
                }
            }
        }
        // 所有的inlets的节点id
        val inletNames = streams.keys
        // 过滤出与inlet直接相连的runlet，并将其grade设置为1
        val topGrade = runlets.filter { runlet ->
            runlet.depends.filter { inletNames.contains(it.name) }.count() >= 1
        }
        val runletMap = runlets.map { it.name to it }.toMap()
        // 每个节点对应的后续节点集合
        val nextNodeListMap = mutableMapOf<String, MutableSet<Runlet>>()
        runletMap.keys.forEach { runletName ->
            val nextNodeList = nextNodeListMap.computeIfAbsent(runletName) { mutableSetOf() }
            val nextNodes = runlets.filter { runlet ->
                runlet.depends.map { it.name }.contains(runletName)
            }
            nextNodeList.addAll(nextNodes)
        }
        // 遍历topGrade，根据depends关系计算grade，后置节点的grade等于前置节点的grade的最大值+1
        topGrade.forEach {
            it.grade = 1
            recursiveCountGrade(it, nextNodeListMap, runletMap)
        }
        val sortedRunlets = runlets.sortedBy { it.grade }

        val objectMapper = ObjectMapper().registerKotlinModule()
            .disable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)
        sortedRunlets.forEach {
            val functor = when (it.type) {
                DataFlowType.MAP_LAMBDA.value -> FunctorFactory.getDataflowFunctor("mapLambda", modelID, it)
                    ?: throw IllegalArgumentException("mapLambda functor is not found")
                DataFlowType.DATA_FLOW.value -> {
                    val dataFlowFunctor = objectMapper.convertValue(it.functors[0], com.datiip.rt.metadata.model.DataflowFunctor::class.java)
                    FunctorFactory.getDataflowFunctor(dataFlowFunctor.functor, modelID, it)
                        ?: throw IllegalArgumentException("can not find dataflow functor: [${dataFlowFunctor.functor}].")
                }
                else -> throw IllegalArgumentException("unknown functor type: ${it.type}, only [mapLambda、dataflow] is allowed.")
            }
            val res = functor.invoke(streams, missionDataStream)
            streams[it.name] = res
            if (it.name == targetRunletName) {
                val stream = res[targetStreamName]
                    ?: throw IllegalArgumentException("runlet [$targetRunletName] does not have a stream named [$targetStreamName].")
                val rowTypeInfo = stream.dataStream.type as RowTypeInfo
                if (rowTypeInfo.arity == 7) {
                    // rtSourceTypeInfo、rtResultTypeInfo公有的属性
                    val resultDataIndex = rowTypeInfo.getFieldIndex("resultData")
                    // 当数据为rtSourceTypeInfo时，rowTypeInfo中不存在resultData
                    if (resultDataIndex != -1) {
                        // resultData为二级RowTypeInfo，读取其fields
                        val resultDataTypeInfo = rowTypeInfo.getTypeAt<Row>(resultDataIndex) as RowTypeInfo
                        val fieldNames = resultDataTypeInfo.fieldNames
                        columns.addAll(fieldNames.toList())
                    }
                }
                return columns
            }
        }
        return columns
    }


    /**
     * 根据节点的连接关系，计算节点的初始化顺序
     *
     * @param runlet 待确定初始化顺序的runlet算子
     * @param nextNodeListMap 所有的runlet算子与其后置算子的集合
     *                        R1 -> R2 -> R3 -> R7
     *                        R4 -> R2 -> R5 -> R7
     *                        R4 -> R6 -> R7
     *                        那么将会得到如下的nextNodeListMap
     *                        R1 --->  [R2]
     *                        R2 --->  [R3、R5]
     *                        R3 --->  [R7]
     *                        R4 --->  [R2、R6]
     *                        R5 --->  [R7]
     *                        R6 --->  [R7]
     *                        R7 --->  []
     * @param runletMap 所有runlet算子的集合
     */
    private fun recursiveCountGrade(runlet: Runlet, nextNodeListMap: MutableMap<String, MutableSet<Runlet>>, runletMap: Map<String, Runlet>) {
        val nextNodes = nextNodeListMap[runlet.name]
        // 如果无后置runlet，则跳过
        if (nextNodes.isNullOrEmpty()) return
        // 遍历后置的runlet
        nextNodes.forEach { node ->
            // 计算该runlet的构建顺序
            // inlet必然是最先执行的，其执行顺序grade为0
            node.grade = node.depends.filter {
                // 找到前置节点为runlet类型的算子
                runletMap.containsKey(it.name)
            }.map {
                // 该runlet的执行顺序要比前置算子靠后一个步骤，将其执行顺序grade+1
                runletMap.getValue(it.name).grade + 1
            }
                // 该算子可能有多个前置runlet算子，取前置runlet执行顺序最大的一个，确保所有的前置runlet执行完成之后再执行该runlet
                .maxBy { it }!!
            // 对后置的runlet进行执行顺序的递归计算
            recursiveCountGrade(node, nextNodeListMap, runletMap)
        }
    }
}
