package com.datiip.rt.functor.dataflow.voice_merge

import com.datiip.rt.common.FlinkStream
import com.datiip.rt.common.netty.protocol.ModelMessageOfMission
import com.datiip.rt.common.row.RowUtil
import com.datiip.rt.common.row.TsData
import com.datiip.rt.common.rowtypeinfo.RowTypeInfos
import com.datiip.rt.common.vo.voice.AudioFingerPrint
import com.datiip.rt.functor.dataflow.DataflowFunctor
import com.datiip.rt.functor.dataflow.async.AsyncFunctionFactory
import com.datiip.rt.functor.dataflow.voice_v3.afp.AudioFingerPrintVoiceRule
import com.datiip.rt.metadata.model.Runlet
import com.fasterxml.jackson.core.type.TypeReference
import com.fasterxml.jackson.databind.DeserializationFeature
import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.databind.node.ArrayNode
import com.fasterxml.jackson.databind.node.ObjectNode
import com.fasterxml.jackson.databind.node.TextNode
import com.fasterxml.jackson.module.kotlin.registerKotlinModule
import org.apache.flink.api.common.functions.RichFilterFunction
import org.apache.flink.api.common.functions.RichMapFunction
import org.apache.flink.api.common.state.*
import org.apache.flink.api.common.time.Time
import org.apache.flink.api.common.typeinfo.BasicTypeInfo
import org.apache.flink.api.common.typeinfo.TypeHint
import org.apache.flink.api.common.typeinfo.TypeInformation
import org.apache.flink.api.common.typeinfo.Types
import org.apache.flink.api.java.functions.KeySelector
import org.apache.flink.api.java.tuple.Tuple2
import org.apache.flink.api.java.typeutils.RowTypeInfo
import org.apache.flink.configuration.Configuration
import org.apache.flink.streaming.api.datastream.AsyncDataStream
import org.apache.flink.streaming.api.datastream.DataStream
import org.apache.flink.streaming.api.functions.KeyedProcessFunction
import org.apache.flink.streaming.api.functions.co.BroadcastProcessFunction
import org.apache.flink.types.Either
import org.apache.flink.types.Row
import org.apache.flink.util.Collector
import org.slf4j.LoggerFactory
import java.io.Serializable
import java.text.SimpleDateFormat
import java.util.*
import java.util.concurrent.TimeUnit

/**
 * @ClassName VoiceMerge
 * @Description
 * @Author ruangc
 * @Date 2022/06/10  9:23
 **/
class VoiceMerge(val modelID: String, val runlet: Runlet) : DataflowFunctor, Serializable {
    /**
     * 由子类初始化，根据实际需求定义
     */
    //lateinit var columns: List<String>

    lateinit var ruleDescriptor: MapStateDescriptor<String, Long>

    init {
        this.ruleDescriptor = MapStateDescriptor<String, Long>("voiceMergeRule", BasicTypeInfo.STRING_TYPE_INFO, BasicTypeInfo.LONG_TYPE_INFO)
    }

    override fun invoke(inputStreams: Map<String, Map<String, FlinkStream<Row>>>, missionStream: DataStream<ObjectNode>): Map<String, FlinkStream<Row>> {
        // 只能接收一个输入流
        val depends = runlet.depends
        if (depends.size != 1) {
            throw IllegalArgumentException("async functor can only have one depend.")
        }
        val (dataflowName, streamName) = depends[0]
        val inFlinkStream = inputStreams[dataflowName]?.get(streamName)
            ?: throw IllegalArgumentException("Input stream not found")

        val broadcastDataStream = inFlinkStream.dataStream.connect(missionStream.broadcast(ruleDescriptor))
            .process(object : BroadcastProcessFunction<Row, ObjectNode, Row>() {
                val ruleDescriptor = MapStateDescriptor<String, Long>("voiceMergeRule", BasicTypeInfo.STRING_TYPE_INFO, BasicTypeInfo.LONG_TYPE_INFO)
                val logger = LoggerFactory.getLogger(VoiceMerge::class.java)
                val simpleFormatter = SimpleDateFormat("yyyy-MM-dd hh:mm:ss")
                /**
                 * 处理实时流数据，并读取广播流状态数据（mission配置数据）
                 */
                override fun processElement(value: Row, ctx: ReadOnlyContext, out: Collector<Row>) {
                    //logger.info("processElement value=$value")
                    val streamData = RowTypeInfos.parse(value)
                    val tableName = streamData.tableName
                    val rowModelID = streamData.modelID
                    val missionIDs = streamData.missionID
                    val tableDataString = streamData.tableData
                    val resultTableName = streamData.resultTableName
                    //val resultData = streamData.resultData
                    val tableData = RowUtil.fromTableData(tableDataString)
                    val row = Row(tableData.arity + 1)
                    for (index in 0..(tableData.arity - 1)) {
                        row.setField(index, tableData.getField(index))
                    }
                    row.setField(tableData.arity, simpleFormatter.format(Date(System.currentTimeMillis())))
                    //row.setField(tableData.arity + 1, "")
                    val resRow = Row(7)
                    resRow.setField(0, tableName)
                    resRow.setField(1, rowModelID)
                    resRow.setField(2, missionIDs)
                    resRow.setField(3, tableDataString)
                    resRow.setField(4, resultTableName)
                    resRow.setField(5, row)
                    resRow.setField(6, "")

                    out.collect(resRow)
                }

                /**
                 * 处理广播流，主要是处理mission数据，将mission配置信息解析，存入广播状态
                 */
                override fun processBroadcastElement(value: ObjectNode, ctx: Context, out: Collector<Row>) {
                    logger.info("processBroadcastElement value=$value")
                    try {
                        val objectMapper = ObjectMapper().registerKotlinModule()
                            .disable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)
                        val modelMission = objectMapper.convertValue(value, ModelMessageOfMission::class.java)
                        when (modelMission.option) {
                            "add" -> {
                                modelMission.runlets.find {
                                    it.name == "vm-runlet"
                                }?.apply {
                                    functors.firstOrNull {
                                        it.functor == "voiceMerge"
                                    }?.apply {
                                        val timeAggInt: Int = this.properties["time_agg"] as Int
                                        val timeAgg = timeAggInt.toLong()
                                        addVoiceMergeRule(modelMission.id, timeAgg, ctx)
                                    }
                                }
                            }
                            "delete" -> {
                                deleteVoiceMergeRule(modelMission.id, ctx)
                            }
                        }
                    } catch (e: Exception) {
                        logger.error(org.apache.commons.lang.exception.ExceptionUtils.getStackTrace(e))
                    }
                }

                private fun deleteVoiceMergeRule(missionID: String, ctx: Context) {
                    val broadcastState = ctx.getBroadcastState(this.ruleDescriptor)
                    broadcastState.remove(missionID)
                }

                private fun addVoiceMergeRule(missionID: String, timeAgg: Long?, ctx: Context) {
                    val addAudioFingerRule = ctx.getBroadcastState(this.ruleDescriptor)
                    addAudioFingerRule.put(missionID, timeAgg)
                    logger.info("addVoiceMergeRule missionID=" + missionID + " addVoiceMergeRule timeAgg=" + timeAgg)
                }
            }, RowTypeInfo(
                arrayOf(
                    Types.STRING,
                    Types.STRING,
                    Types.STRING,
                    Types.STRING,
                    Types.STRING,
                    getResultDataRowTypeInfo(),
                    Types.STRING
                ),
                arrayOf(
                    "tableName",
                    "modelID",
                    "missionID",
                    "tableData",
                    "resultTableName",
                    "resultData",
                    "recallDescribe"
                )
            ))
            .name("voiceMerge")
        //使用sid进行keyBy
        val keyedStream = broadcastDataStream.keyBy(KeySelector<Row, String> { it ->
            val row = it.getField(5) as Row
            //使用sid进行keyBy
            row.getField(0) as String
        })
        val resultStream = keyedStream.process(
            object : KeyedProcessFunction<String, Row, Row>() {
                //存储语音的状态
                var valueState: ValueState<Tuple2<MutableList<Row>, MutableList<Row>>>? = null
                //timer空闲次数统计，超过3次退出timer
                var timerState: ValueState<Long>? = null
                //是否已经end状态
                var timerEndState: ValueState<Boolean>? = null
                //语音融合的时间，默认为5分钟
                val aggTime = 5 * 60 * 1000L
                //val aggTime = 5 * 1000L
                //voice_keya对应的列位置
                val keyaIndex = 7
                //voice_keyb对应列序号
                val keybIndex = 8
                //voice_end_flag对应列序号
                val endFlagIndex = 10
                //日志实例类
                val logger = LoggerFactory.getLogger(VoiceMerge::class.java)
                //timer空闲次数，超过该次数则取消掉timer
                val timerCount = 5L
                //时间格式化输出
                //val simpleFormatter = SimpleDateFormat("yyyy-MM-dd hh:mm:ss")

                override fun open(parameters: Configuration?) {
                    //配置状态的TTL，使用状态的TTL机制，Flink自行清理过期的State状态
                    val ttlConfig = StateTtlConfig
                        // 状态有效时间
                        .newBuilder(Time.hours(6))
                        //设置状态更新类型
                        .setUpdateType(StateTtlConfig.UpdateType.OnCreateAndWrite)
                        // 已过期但还未被清理掉的状态如何处理
                        .setStateVisibility(StateTtlConfig.StateVisibility.NeverReturnExpired)
                        // 过期对象的清理策略
                        .cleanupFullSnapshot()
                        .build()

                    //语音状态描述信息
                    val valueStateDescriptor =
                        ValueStateDescriptor("voice_state", TypeInformation.of(object : TypeHint<Tuple2<MutableList<Row>, MutableList<Row>>>() {}))
                    //主要是对timer进行计数，在规定次数内没有数据进入则取消定时器（主要是防止可能一直没有end标识过来，导致定时器一直在跑）
                    val timerStateDescriptor = ValueStateDescriptor("timer_count", Long::class.java)
                    //主要是判断是否已经有end标识了（碰到end标识直接退出，不再走处理）
                    val timerEndedDescriptor = ValueStateDescriptor("end_flag", Boolean::class.java)

                    valueStateDescriptor.enableTimeToLive(ttlConfig)
                    timerStateDescriptor.enableTimeToLive(ttlConfig)
                    timerEndedDescriptor.enableTimeToLive(ttlConfig)

                    valueState = runtimeContext.getState(valueStateDescriptor) as ValueState<Tuple2<MutableList<Row>, MutableList<Row>>>
                    timerState = runtimeContext.getState(timerStateDescriptor) as ValueState<Long>
                    timerEndState = runtimeContext.getState(timerEndedDescriptor) as ValueState<Boolean>

                }

                /**
                 * 数据处理逻辑，只要检测到语音结束标识（voice_end_flag=1）直接丢弃数据，并将valueState置空
                 * 如果是非语音结束标识（voice_end_flag=0）则直接将数据存入valueState，并设置定时器，利用定时器触发数据逻辑操作
                 */
                override fun processElement(data: Row?, context: Context?, out: Collector<Row>?) {
                    //val resRow = RowUtil.fromRowString(data?.getField(5) as String)
                    val resRow: Row? = data?.getField(5) as Row?
                    val stateValue = valueState?.value()
                    //判断语音是否已经结束，"0"表示语音还未结束
                    if (data != null && "0".equals(resRow?.getField(endFlagIndex))) {
                        if (stateValue == null) {
                            //本端列表
                            val aList = mutableListOf<Row>()
                            //对端列表
                            val bList = mutableListOf<Row>()
                            //获取keya，如果keya不为空则表示为本端
                            val keyA = resRow?.getField(keyaIndex) as String?
                            //获取keyb，如果keyb不为空则表示为对端
                            val keyB = resRow?.getField(keybIndex) as String?
                            if (keyA != null && keyA.isNotEmpty() ) { //判断是否为keyA
                                aList.add(data)
                            } else if (keyB != null && keyB.isNotEmpty()) {//判断是否为keyB
                                bList.add(data)
                            }
                            valueState?.update(Tuple2<MutableList<Row>, MutableList<Row>>(aList, bList))
                            context?.timerService()?.registerProcessingTimeTimer(System.currentTimeMillis() + aggTime)
                        } else {
                            //本端列表
                            val aList = stateValue?.f0
                            //对端列表
                            val bList = stateValue?.f1
                            //获取keya，如果keya不为空则表示为本端
                            val keyA = resRow?.getField(keyaIndex) as String?
                            //获取keyb，如果keyb不为空则表示为对端
                            val keyB = resRow?.getField(keybIndex) as String?
                            if (keyA != null && keyA.isNotEmpty() ) { //判断是否为keyA
                                aList.add(data)
                            } else if (keyB != null && keyB.isNotEmpty()) {//判断是否为keyB
                                bList.add(data)
                            }
                            valueState?.update(Tuple2<MutableList<Row>, MutableList<Row>>(aList, bList))
                        }
                        //语音已经结束的话直接丢弃，不用管了，“1”标识最后一个分片
                    } else if ("1".equals(resRow?.getField(endFlagIndex))) {
                        if (stateValue != null) {
                            //清空列表A
                            stateValue?.f0.clear()
                            //清空列表B
                            stateValue?.f1.clear()
                            valueState?.update(stateValue)
                        }
                        timerEndState?.update(true)
                    }
                }

                /**
                 * 定时器实现方法，实现逻辑为
                 * 判断状态数据里面是否有值，如果有则取列表里面的第一条数据，如果keya和kyeb都齐全则补齐数据否则只取keya或者keyb
                 * 如果状态里面没有值，则取timer状态，主要是判断定时器执行几次之后进行取消，不再设置定时器
                 */
                override fun onTimer(timestamp: Long, ctx: OnTimerContext?, out: Collector<Row>?) {
                    val stateValue = valueState?.value()
                    if (stateValue != null && (stateValue.f0.size > 0 || stateValue.f1.size > 0)) {
                        val listA = stateValue.f0 as MutableList<Row>
                        val listB = stateValue.f1 as MutableList<Row>
                        var outRow: Row? = null
                        //取出起始分片，如果本端对端都有数据，则将本端的数据的keyB补齐
                        if (listA.size > 0 && listB.size > 0) {
                            outRow = listA.get(0)
                            val rowA = outRow?.getField(5) as Row?
                            val rowB = listB.get(0)?.getField(5) as Row?
                            rowA?.setField(keybIndex, rowB?.getField(keybIndex))
                            outRow?.setField(5, rowA)
                        } else if (listA.size > 0 && listB.size == 0) { //如果只有keyA则直接传keyA
                            outRow = listA.get(0)
                        } else if (listA.size == 0 && listB.size > 0) { //如果只有keyB则直接传keyB
                            outRow = listB.get(0)
                        }
                        val outLine = outRow?.getField(5) as Row?
                        //outLine?.setField(outLine.arity - 1, simpleFormatter.format(Date(System.currentTimeMillis())))
                        out?.collect(outRow)
                        listA.clear()
                        listB.clear()
                        valueState?.update(Tuple2<MutableList<Row>, MutableList<Row>>(listA, listB))
                        ctx?.timerService()?.registerProcessingTimeTimer(System.currentTimeMillis() + aggTime)
                        //logger.info("onTimer registerProcessingTimeTimer outRow=" + outRow)
                        timerState?.update(0)
                    } else {
                        val endFlag = timerEndState?.value()
                        // 如果已经检测到了末尾结束标识，则结束timer，不再注册timer
                        if(endFlag != null && endFlag) {
                            return
                        }
                        val timerValue = timerState?.value()
                        //timer空闲规定次数，将退出，不再注册timer
                        if (timerValue != null && timerValue.compareTo(timerCount) < 0) {
                            ctx?.timerService()?.registerProcessingTimeTimer(System.currentTimeMillis() + aggTime)
                            //logger.info("onTimer registerProcessingTimeTimer key=" + ctx?.currentKey)
                        }
                    }
                }
            },
            RowTypeInfo(
                arrayOf(
                    Types.STRING,
                    Types.STRING,
                    Types.STRING,
                    Types.STRING,
                    Types.STRING,
                    getResultDataRowTypeInfo(),
                    Types.STRING
                ),
                arrayOf(
                    "tableName",
                    "modelID",
                    "missionID",
                    "tableData",
                    "resultTableName",
                    "resultData",
                    "recallDescribe"
                )
            )
        ).name("KeyedProcessFunction")

//        val mutableMap = mutableMapOf<String, FlinkStream<Row>>()
//        mutableMap.put(getOutStreamName(), FlinkStream(inFlinkStream.metadata, resultStream))
//        mutableMap.put(getSlideStreamName(), FlinkStream(inFlinkStream.metadata, broadcastDataStream))
//        return mutableMap
        return mapOf(getOutStreamName() to FlinkStream(inFlinkStream.metadata, resultStream))
    }

    fun getOutStreamName(): String {
        return "voiceMerge"
    }

    fun getSlideStreamName(): String {
        return "slideStream"
    }

    /**
     * 获取输出结果的字段和类型
     */
    fun getResultDataRowTypeInfo(): RowTypeInfo {
        return RowTypeInfo(
            arrayOf(Types.STRING,
                Types.STRING,
                Types.STRING,
                Types.STRING,
                Types.STRING,
                Types.STRING,
                Types.STRING,
                Types.STRING,
                Types.STRING,
                Types.STRING,
                Types.STRING,
                Types.STRING,
                Types.STRING,
                Types.STRING
            ),
            arrayOf("sid",
                "begintime",
                "usernum",
                "relatenum",
                "callduration",
                "haflag",
                "calltype",
                "voice_keya",
                "voice_keyb",
                "voice_seq",
                "voice_end_flag",
                "homearea",
                "relatearea",
                "processTime"
            )
        )
    }
}
