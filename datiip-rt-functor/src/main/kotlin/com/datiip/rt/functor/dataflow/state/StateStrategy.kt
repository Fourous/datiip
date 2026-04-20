package com.datiip.rt.functor.dataflow.state

import org.apache.flink.api.common.functions.RuntimeContext
import org.apache.flink.api.common.state.MapState
import org.apache.flink.api.common.state.MapStateDescriptor
import org.apache.flink.api.java.tuple.Tuple
import org.apache.flink.streaming.api.functions.KeyedProcessFunction
import org.apache.flink.types.Row
import org.apache.flink.util.Collector

/**
 * created by Xiao Zeng on 2020/11/16
 *
 * 状态计算接口定义，定义了数据处理、超时处理的接口
 */
abstract class StateStrategy {

    val properties: Map<String, Any>

    /**
     * 是否超时
     */
    val timeOut: Boolean

    constructor() {
        this.properties = mapOf()
        this.timeOut = true
    }

    constructor(properties: Map<String, Any>) {
        this.properties = properties
        this.timeOut = (this.properties["timeOut"] as Boolean?) ?: false
    }

    // 记录上次数据到来时间
    lateinit var lastTimestampM: MapState<String, Long>

    // 记录时间段内特定列的所有数据值
    lateinit var rowM: MapState<String, Row>

    /**
     * 用于初始化flink的状态存储器
     *
     * @param runtimeContext flink执行环境
     */
    open fun init(runtimeContext: RuntimeContext) {
        val lastTimestampDescriptor: MapStateDescriptor<String, Long> = MapStateDescriptor("lastTimestamp", String::class.java, Long::class.java)
        val rowDescriptor: MapStateDescriptor<String, Row> = MapStateDescriptor("row", String::class.java, Row::class.java)
        lastTimestampM = runtimeContext.getMapState(lastTimestampDescriptor)
        rowM = runtimeContext.getMapState(rowDescriptor)
    }

    /**
     * 数据处理接口
     * @param value 数据
     * @param ctx 数据处理上下文
     * @param out 数据收集器
     */
    abstract fun handle(
        value: Row,
        ctx: KeyedProcessFunction<Tuple, Row, Row>.Context,
        out: Collector<Row>
    )

    /**
     * 数据超时接口
     *
     * @param timestamp 当前时间戳
     * @param ctx 数据处理上下文
     * @param out 数据收集器
     */
    abstract fun timeOut(
        timestamp: Long,
        ctx: KeyedProcessFunction<Tuple, Row, Row>.OnTimerContext,
        out: Collector<Row>
    )
}
