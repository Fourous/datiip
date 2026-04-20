/*******************************************************************************
 * Copyright (c) 2020. DATIIP. All rights reserved.
 ******************************************************************************/

package com.datiip.rt.core

import com.alibaba.druid.pool.DruidDataSourceFactory
import com.datiip.rt.common.FlinkStream
import com.datiip.rt.common.config.ApplicationConfig
import com.datiip.rt.common.env.Container.JOB_CHANNEL_CONTAINER
import com.datiip.rt.common.function.diversion.SplitFunction
import com.datiip.rt.common.function.metric.BatchSinkFunction
import com.datiip.rt.common.function.metric.MetricCounter
import com.datiip.rt.common.function.metric.MetricExtractFunction
import com.datiip.rt.common.function.metric.RedisSinkFunction
import com.datiip.rt.common.function.netty.RegisterMonitorSourceFunction
import com.datiip.rt.core.parser.ModelParser
import com.datiip.rt.dao.ModelDao
import com.datiip.rt.dao.YarnSessionDao
import com.datiip.rt.functor.FunctorFactory
import com.datiip.rt.functor.datafactory.DataFactoryService
import com.datiip.rt.functor.datafactory.DataFactoryServiceImpl
import com.datiip.rt.functor.dataflow.DataFlowType
import com.datiip.rt.metadata.Column
import com.datiip.rt.metadata.MetaData
import com.datiip.rt.metadata.Table
import com.datiip.rt.metadata.model.DataflowFunctor
import com.datiip.rt.metadata.model.Depends
import com.datiip.rt.metadata.model.InletGroup
import com.datiip.rt.metadata.model.InletTypeEnum
import com.datiip.rt.metadata.model.Outlet
import com.datiip.rt.metadata.model.Runlet
import com.datiip.rt.metadata.model.Serializer
import com.datiip.rt.util.JdbcUtil
import com.datiip.rt.util.Netty
import com.datiip.rt.vo.request.ModelVo
import com.datiip.rt.vo.request.PerJobParamVo
import com.datiip.rt.vo.response.ModelStatus
import com.datiip.rt.vo.response.Response
import com.fasterxml.jackson.databind.DeserializationFeature
import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.databind.node.ObjectNode
import com.fasterxml.jackson.module.kotlin.registerKotlinModule
import org.apache.flink.api.java.typeutils.RowTypeInfo
import org.apache.flink.core.fs.Path
import org.apache.flink.runtime.jobgraph.JobGraph
import org.apache.flink.streaming.api.datastream.DataStream
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment
import org.apache.flink.types.Row
import org.slf4j.LoggerFactory
import java.io.File
import java.util.*
import java.util.concurrent.TimeUnit

/**
 * 模型构建父类
 *
 * created by Xiao Zeng on 2020/5/19
 */
@Suppress("IMPLICIT_CAST_TO_ANY")
abstract class JobHandler(
    val model: ModelVo
) {

    private val logger = LoggerFactory.getLogger(JobHandler::class.java)

    // 模型id
    val modelID: String

    // 模型名称
    val name: String

    //per-job的params
    val yarnSessionParams: String

    // 并行度
    val parallelism: Int

    // 输入算子集合
    val inlets: MutableList<InletGroup> = mutableListOf()

    // 计算算子集合
    val runlets: MutableList<Runlet> = mutableListOf()

    // 输出算子集合
    val outlets: MutableList<Outlet> = mutableListOf()

    // 原有的输出算子集合
    private val originOutlets: MutableList<Outlet> = mutableListOf()

    // 广播流
    val missionDataStream: DataStream<ObjectNode>

    // 本地flink mini执行环境，用于构建JobGraph
    val environment: StreamExecutionEnvironment = StreamExecutionEnvironment.getExecutionEnvironment()

    // 资源列表，包括原始资源、结果表、临时表的结构信息
    val metadataTableList = mutableListOf<Table>()

    // 生成的flink JobGraph
    open var jobGraph: JobGraph? = null

    // 暂存所有的runlet的entry信息
    val runletReturnedMapEntry = mutableMapOf<String, Map.Entry<String, FlinkStream<Row>>>()

    // runlet映射表
    // key ---> runlet.name
    // value --->  runlet
    val runletMap = mutableMapOf<String, Runlet>()

    // 存储每个算子的输出流
    val streams: MutableMap<String, Map<String, FlinkStream<Row>>> = mutableMapOf()

    /**
     * 数据工厂服务，查询资源信息
     */
    val dataFactoryService: DataFactoryService = DataFactoryServiceImpl()

    init {
        // 初始化数据
        val modelID = model.id
        // 将模型json信息转换为内部可识别的模型信息
        val model = ModelParser().parse(model)
        logger.info("model=$model")

        this.modelID = model.id
        this.name = model.name
        this.parallelism = model.parallelism
        this.inlets.addAll(model.inlets)
        this.runlets.addAll(model.runlets)
        this.outlets.addAll(model.outlets)
        this.originOutlets.addAll(model.outlets)
        this.yarnSessionParams = model.perParams
        this.runletMap.putAll(runlets.map { it.name to it }.toMap())
        // 添加netty监听算子
        this.missionDataStream = environment.addSource(RegisterMonitorSourceFunction(modelID, ApplicationConfig.registerServer))
        // 提取出所有资源的metadata信息，任务提交完成后发送给loader
        inlets.forEach {
            this.metadataTableList.addAll(it.metadata.tables)
        }
    }


    /**
     * 原始数据，数据入库结果表的字段与类型
     *
     * @see com.datiip.rt.util.JdbcUtil.columnTypeForOracle
     * @see com.datiip.rt.util.JdbcUtil.columnTypeForMysql
     */
    private val originFixedResultDataColumns = listOf(
        Column("tableName", "string"),
        Column("tableData", "clob")
    )

    /**
     * 分流结果数据，数据入库结果表的字段与类型
     *
     * @see com.datiip.rt.util.JdbcUtil.columnTypeForOracle
     * @see com.datiip.rt.util.JdbcUtil.columnTypeForMysql
     */
    private val diversionFixedResultDataColumns = listOf(
        Column("tableName", "string"),
        Column("modelID", "string"),
        Column("missionID", "string"),
        Column("tableData", "clob")
    )

    /**
     * 入库结果数据，数据入库结果表的字段与类型
     *
     * @see com.datiip.rt.util.JdbcUtil.columnTypeForOracle
     * @see com.datiip.rt.util.JdbcUtil.columnTypeForMysql
     */
    private val resultFixedResultDataColumns = listOf(
        Column("tableName", "string"),
        Column("modelID", "string"),
        Column("missionID", "string"),
        Column("tableData", "clob"),
        Column("resultTableName", "string")
    )

    /**
     * 初始化inlet输入
     */
    open fun invokeInlets() {
        inlets.forEach {
            val inlet = it.inlet
            // 获取inlet实例，并执行inlet的初始化
            val stream = FunctorFactory.getInletFunctor(inlet.type, modelID, inlet)!!.invoke(environment, missionDataStream).iterator().next().value.dataStream
            when (it.inletType) {
                // 如果是inlet接入的是分流资源，由于分流资源可能是多种数据的混合流
                // 根据混合流资源的资源种类，将混合流拆分为多个单一资源的流
                InletTypeEnum.DIVERSION -> {
                    // key ---> inletName
                    // value ---> resourceID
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
                        val table = tableM[u] ?: return
                        // 根据对应关系将上述信息存入streams集合中
                        streams[t] = mapOf(u to FlinkStream(MetaData(listOf(table)), singleResourceStream))
                    }
                }
                else -> {
                    // 如果接入的是原始数据、模型结果数据，直接读取即可，不需要对流进行拆分
                    streams[inlet.name] = mapOf(it.resourceID to FlinkStream(it.metadata, stream))
                }
            }
        }
    }

    /**
     * 构建runlet计算算子
     */
    open fun invokeRunlets() {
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
        // 按照算子节点的连接顺序排序，确保依次执行runlet算子的初始化时不会出现前置算子未初始化的情况
        val sortedRunlets = runlets.sortedBy { it.grade }
        val objectMapper = ObjectMapper().registerKotlinModule()
            .disable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)
        // 对排序号的runlet算子执行初始化，前面已经根据算子连接顺序对算子的初始化顺序进行了排序，此处直接依次初始化即可
        sortedRunlets.forEach {
            // 获取算子实例
            val functor = when (it.type) {
                DataFlowType.MAP_LAMBDA.value -> FunctorFactory.getDataflowFunctor("mapLambda", modelID, it)
                    ?: throw IllegalArgumentException("mapLambda functor is not found")
                DataFlowType.DATA_FLOW.value -> {
                    val dataFlowFunctor = objectMapper.convertValue(it.functors[0], DataflowFunctor::class.java)
                    FunctorFactory.getDataflowFunctor(dataFlowFunctor.functor, modelID, it)
                        ?: throw IllegalArgumentException("can not find dataflow functor: [${dataFlowFunctor.functor}].")
                }
                else -> throw IllegalArgumentException("unknown functor type: ${it.type}, only [mapLambda、dataflow] is allowed.")
            }
            // 执行算子初始化逻辑
            val functorInvoke = functor.invoke(streams, missionDataStream)
            val res = if (it.metricEnable) {
                // 如果runlet配置了metricEnable输出，则在其后面添加指标过滤算子MetricExtractFunction
                // 指标过滤算子不对数据进行任何操作，仅通过side output输出数据增量条数
                metric(functorInvoke, functor.metricID())
            } else {
                // 未配置metric输出，直接返回算子初始化后的结果
                functorInvoke
            }
            // 保存算子执行的流，用于后续创建结果表、获取中间输出数据的结构信息
            runletReturnedMapEntry[it.name] = res.iterator().next()
            // 保存算子返回的流
            // key --> runlet名称
            // value -->  key --> 流的名称
            //            value --> DataStream<Row>
            streams[it.name] = res
        }
    }

    /*open fun invokeSQL() {

    }*/
    /**
     * 添加metric提取算子、redis输出算子
     *
     * @param origin 算子初始化的结果
     * @param metricID metric数据唯一标识
     */
    private fun metric(origin: Map<String, FlinkStream<Row>>, metricID: String): Map<String, FlinkStream<Row>> {
        // 拿到runlet输出的流，目前runlet只会返回一条流，取第一个即可
        val next = origin.iterator().next()
        // 流的名称
        val key = next.key
        // 表结构数据
        val metadata = next.value.metadata
        // flink DataStream<Row>
        val dataStream = next.value.dataStream
        // 初始化metric提取算子
        val extractFunction = MetricExtractFunction(metricID)
        // 在原有的数据流后面添加metric提取算子，截取数据统计条数。此操作不会更改原来的逻辑与返回的数据结构
        val newDataStream = dataStream.process(extractFunction).returns(dataStream.type)
        // 通过SideOutput的方式获取metric统计信息
        val sideOutput = newDataStream.getSideOutput(extractFunction.getOutputTag())
        // 将统计信息连接到redis输出算子上，通过redis写入统计数据
        // 此处添加了额外的批量写入功能，此功能类似于BufferedOutputStream
        // 使用装饰器模式提供批量写入功能，也可去除批量写入，那么每有数据到来则更新redis统计信息
        sideOutput.addSink(BatchSinkFunction(
            // 实际的redis写入执行者
            RedisSinkFunction(modelID, ApplicationConfig.redisConfig.toJSON()),
            // 批量写入统计器
            MetricCounter()
        ))
            .name(metricID)
            // 此处并行度应为1，避免创建过多的redis连接，同时保证数据统计的正确性
            // 如果使用并行处理，那么需要考虑计数器的正确性以及写入redis时并发问题
            .setParallelism(1)
        val flinkStream = FlinkStream(metadata, newDataStream)
        // 返回添加了metric提取算子后的流
        return mapOf(key to flinkStream)
    }

    /**
     * 添加中间结果数据输出算子
     */
    fun addTempResultSink() {
        /*
        * 添加中间结果输出，在此处会为每个runlet添加一个kafka sink，sink的位置为rtw_result，然后数据会由入库程序入库到指定的临时表
        * 模型启动完成会为每个runlet创建临时结果表
        **/
        runlets.forEach {
            val outletName = "outlet" + UUID.randomUUID().toString().replace("-", "")
            // 写入到默认的kafka rtw_result中
            val datalake = dataFactoryService.getDatalake(ApplicationConfig.loaderKafkaDatalakeResourceID)
            val serializer = Serializer("rtResultLine", mutableMapOf())
            // 数据入到rtw_result时，数据将走数据入库流程，bean.tableName代表要入库的表名
            serializer.properties["tableName"] = getTempTableName(it)
            // 配置kafka连接信息
            val sinkProperties = mutableMapOf<String, Any>()
            sinkProperties.putAll(datalake.properties)
            // 配置写入的kafka topic
            sinkProperties["topic"] = "rtw_result"
            // 额外添加一个kafka输出算子，并将其与该runlet建立联系，保证该runlet输出的数据会有一份流向新添加的kafka outlet
            val depends = listOf(Depends(it.name, runletReturnedMapEntry[it.name]!!.key))
            outlets.add(Outlet(outletName, "kafka", 2, sinkProperties, serializer, datalake, depends))
        }
    }

    /**
     * 构建outlet输出算子
     */
    open fun invokeOutlets() {
        outlets.forEach {
            val functor = FunctorFactory.getOutletFunctor(it.type, modelID, it)
                ?: throw IllegalArgumentException("outlet functor is not found")

            val functorInvoke2 = functor.invoke2(streams, missionDataStream)
            // 指标过滤算子不对数据进行任何操作，仅通过side output输出数据增量条数
            val res = metric(functorInvoke2, functor.metricID())
            // 保存算子执行的流，用于后续创建结果表、获取中间输出数据的结构信息
            //runletReturnedMapEntry[it.name] = res.iterator().next()
            // 保存算子返回的流
            // key --> runlet名称
            // value -->  key --> 流的名称
            //            value --> DataStream<Row>
            streams[it.name] = res
            // 初始化输出算子
            functor.invoke(streams, missionDataStream)
        }
    }

    /**
     * 生成flink JobGraph
     */
    open fun generateJobGraph() {
        this.jobGraph = this.environment.streamGraph.jobGraph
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

    /**
     * 添加依赖的jar文件，确保JobGraph在flink集群上正常的初始化
     */
    fun attachJarFiles() {
        // 添加flink-runtime下的所有算子，这些算子是JogGraph执行时可能需要的外部依赖
        File(ApplicationConfig.flinkJarPath).listFiles()!!.filter {
            !it.isDirectory && it.name.endsWith(".jar", false)
        }.map {
            Path(it.toURI())
        }.toTypedArray().forEach {
            this.jobGraph!!.addJar(it)
        }
    }

    /**
     * 几条flink JobGraph
     */
    fun submitJobGraph() {
        var jobMgr: JobMgr? = null

        val objectMapper = ObjectMapper().registerKotlinModule()
            .disable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)
        val modelParams = objectMapper.readValue(yarnSessionParams, PerJobParamVo::class.java)
        logger.info("modelParams:${modelParams.toString()}")
        //val yarnSessionParams = CreateYarnSessionParams(modelID)
        val applicationId: String
        val address: String
        val jmPort: String
        val restPort: String
        val containerNum: Int
        val jm: Int
        val tm: Int
        val slot: Int
        val queueName: String
        val appName: String
        // 根据配置获取集群对应的客户端，通过客户端进行身份认证、JobGraph提交
        val jobSubmissionResult = try {
            logger.info("===================== create rest cluster client begin=====================")
            jobMgr = when (ApplicationConfig.flinkDevelopMod) {
                "yarn-session" -> YarnSessionJobMgr()
                "per-job" -> PerJobClusterJobMgr(modelParams)
                else -> StandaloneJobMgr()
            }
            applicationId = jobMgr.getApplicationId()
            address = jobMgr.getAddress()
            jmPort = jobMgr.getJMPort()
            restPort = jobMgr.getRestPort()
            containerNum = jobMgr.getNumberTaskManagers()
            jm = jobMgr.getJobManagerMemoryMB()
            tm = jobMgr.getTaskManagerMemoryMB()
            slot = jobMgr.getSlotsPerTaskManager()
            queueName = jobMgr.getQueue()
            appName = jobMgr.getAppName()
            logger.info("===================== submit flink job begin==============================")
            jobMgr.submitJob(jobGraph!!).also {
                logger.info("===================== submit flink job finish==============================")
            }
        } catch (ex: Exception) {
            logger.error("===================== submit flink job failed=================================", ex)
            throw ex
        } finally {
            // 执行完成，关闭客户端，释放资源
            jobMgr?.shutdown()
        }

        // 模型提交成功，保存模型的job id
        ModelDao.updateJobID(modelID, jobSubmissionResult.jobID.toString())
        // 保存flink引擎服务与模型之间的netty通道，用于后续的任务提交、模型异常重启、metadata发送
        var channel = JOB_CHANNEL_CONTAINER[modelID]
        // 计时，如果超过一定时间，模型仍然没有提交成功或者运行成功，则抛出异常，执行失败
        val startTime = System.currentTimeMillis()
        val timeout = TimeUnit.MINUTES.toMillis(1)
        while (Objects.isNull(channel) && System.currentTimeMillis() - startTime < timeout) {
            // 休眠短暂的时间，避免cpu过高
            Thread.sleep(50)
            // while循环出口之一
            channel = JOB_CHANNEL_CONTAINER[modelID]
        }
        if (channel != null) {
            // 在超时时间之内，flink模型能够正常运行，则更新模型的状态
            // 更新任务状态
            ModelDao.updateStatus(modelID, applicationId, ModelStatus.RUNNING.name)
            YarnSessionDao.insertOrUpdate(modelID, applicationId, containerNum, jm,
                tm, slot, queueName, appName, address, jmPort, restPort)
        } else {
            // 任务提交超时，抛出异常
            throw RuntimeException("netty communication with $modelID failure!")
        }
    }

    /**
     * 创建结果表，仅在数据需要入库的时候执行
     */
    fun createResultTables() {
        // 获取默认的oracle连接信息
        val datalake = dataFactoryService.getDatalake(ApplicationConfig.oracleResultDatalakeResourceID)
        val datalakeConfig: Map<String, Any> = datalake.properties
        // 对于模型协议中添加的oracle输出算子，为其创建oracle结果表，便于后续loader模型的数据入库
        originOutlets.forEach {
            // 只有oracle输出算子的序列化器中才会有tableName属性
            val tableName = it.serializer.properties["tableName"] as String?
            if (!tableName.isNullOrBlank()) {
                // 获取前置的第一个runlet，获取其输出的数据结构
                val runletName = it.depends[0].name
                val prevRunletName = runlets.find { runlet -> runlet.name == runletName }!!.name
                // 拿到当前的oracle输出算子的前置runlet
                val entry = runletReturnedMapEntry[prevRunletName]
                    ?: throw RuntimeException("can not find RowTypeInfo of $prevRunletName")
                // 获取前置runlet的RowTypeInfo
                val rowTypeInfo = entry.value.dataStream.type as RowTypeInfo
                val columns: MutableList<Column> = mutableListOf()
                when (rowTypeInfo.arity) {
                    2 -> {
                        // 如果数据直接来源于原始数据，只有tableName、tableData
                        columns.addAll(originFixedResultDataColumns)
                    }
                    4 -> {
                        // 如果数据直接来源于分流数据，只有tableName、modelID、missionID、tableData
                        columns.addAll(diversionFixedResultDataColumns)
                    }
                    7 -> {
                        // 如果数据直接来源于其它runlet的计算结果，将会有tableName、modelID、missionID、tableData、resultTableName、resultColumn1、resultColumn2....resultColumnsN
                        // 添加tableName、modelID、missionID、tableData、resultTableName等字段
                        columns.addAll(resultFixedResultDataColumns)
                        val resultDataIndex = rowTypeInfo.getFieldIndex("resultData")
                        // 当数据为rtSourceTypeInfo时，rowTypeInfo中不存在resultData
                        if (resultDataIndex != -1) {
                            // resultData为二级RowTypeInfo，读取其fields，添加resultColumn1、resultColumn2....resultColumnsN
                            val resultDataTypeInfo = rowTypeInfo.getTypeAt<Row>(resultDataIndex) as RowTypeInfo
                            val fieldNames = resultDataTypeInfo.fieldNames
                            val resultDataColumns = fieldNames.map { fieldName ->
                                Column(fieldName, "string")
                            }
                            columns.addAll(resultDataColumns)
                        }
                        val recallDescribeColumn = Column("recallDescribe", "string")
                        columns.add(recallDescribeColumn)
                    }
                }
                if (!createTableIfNotExists(datalakeConfig, tableName, columns))
                    throw RuntimeException("create table exceptionally, target table is already exist and metadata does not match.")
                // 添加结果表结构，用于loader数据入库与异步通知模型写入数据
                metadataTableList.add(Table(tableName, columns))
            }
        }
    }

    /**
     * 根据runlet创建对应的临时结果表名
     *
     * @param runlet runlet信息
     */
    fun getTempTableName(runlet: Runlet): String {
        return runlet.functors[0].get("properties").get("tableName").textValue()
    }

    /**
     * 创建临时表，用于调试模型查看中间算子的输出结果
     */
    fun createTempTables() {
        // 获取默认oracle的连接信息
        val datalake = DataFactoryServiceImpl().getDatalake(ApplicationConfig.oracleResultDatalakeResourceID)
        val datalakeConfig: Map<String, Any> = datalake.properties
        // 为每一个runlet创建临时结果表，用于查询中间结果
        runletReturnedMapEntry.forEach { (t, u) ->
            val runlet = runletMap[t] ?: throw RuntimeException("unexpected exception, runlet $t not found.")
            val tableName = getTempTableName(runlet)
            // 获取每个runlet的输出数据结构
            val rowTypeInfo = u.value.dataStream.type as RowTypeInfo
            if (rowTypeInfo.arity != 7) {
                throw IllegalArgumentException("create temp table of runlet $t exceptionally, cause runlet is not standard.")
            }
            val resultDataIndex = rowTypeInfo.getFieldIndex("resultData")
            // 当数据为rtSourceTypeInfo时，rowTypeInfo中不存在resultData
            if (resultDataIndex != -1) {
                val columns: MutableList<Column> = mutableListOf()
                columns.addAll(resultFixedResultDataColumns)
                // resultData为二级RowTypeInfo，读取其fields
                val resultDataTypeInfo = rowTypeInfo.getTypeAt<Row>(resultDataIndex) as RowTypeInfo
                val fieldNames = resultDataTypeInfo.fieldNames
                val resultDataColumns = fieldNames.map { fieldName ->
                    Column(fieldName, "string")
                }
                columns.addAll(resultDataColumns)
                if (!createTableIfNotExists(datalakeConfig, tableName, columns))
                    throw RuntimeException("create table exceptionally, target table is already exist and metadata does not match.")
                // 添加临时表的表结构信息，用于发送到loader数据入库与异步通知模型，便于后续的数据关联与入库
                metadataTableList.add(Table(tableName, columns))
            }
        }
    }

    /**
     * 创建表，如果存在则校验表结构的一致性，不存在则创建
     *
     * @param datalakeConfig 数据库连接信息
     * @param tableName 待创建的表的名称
     * @param columns 待创建的表的字段集合
     */
    private fun createTableIfNotExists(datalakeConfig: Map<String, Any>, tableName: String, columns: List<Column>): Boolean {
        DruidDataSourceFactory.createDataSource(datalakeConfig).connection.use {
            val tableNameResult = tableName.toUpperCase()
            if (!JdbcUtil.checkTableExists(it, tableNameResult)) {
                logger.info("$tableNameResult does not exist, start creating it.")
                JdbcUtil.createTable(it, tableNameResult, columns)
            } else if (!JdbcUtil.checkColumns(it, tableNameResult, columns)) {
                logger.info("$tableNameResult does exists but does not match, ignored.")
                return false
            }
            return true
        }
    }

    /**
     * 发送所有的表结构信息到loader数据入库与异步通知模型，用于后续的数据入库
     */
    fun sendMetadataToLoader() {
        val objectMapper = ObjectMapper().registerKotlinModule()
            .disable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)
        val loaderMap: MutableMap<String, Any> = mutableMapOf()
        loaderMap["modelID"] = modelID
        loaderMap["option"] = "register"
        loaderMap["metadata"] = MetaData(metadataTableList)
        Netty.sendMessage(ApplicationConfig.loaderModelID, objectMapper.writeValueAsString(loaderMap))
    }

    /**
     * 模板方法，子类可根据需求制定flink任务的执行逻辑与顺序
     */
    abstract fun invoke(): Response

    /**
     * flink任务提交失败的清理工作
     */
    abstract fun clean()
}
