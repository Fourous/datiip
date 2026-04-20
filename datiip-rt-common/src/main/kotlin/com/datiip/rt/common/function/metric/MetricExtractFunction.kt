package com.datiip.rt.common.function.metric

import org.apache.flink.api.common.typeinfo.TypeInformation
import org.apache.flink.configuration.Configuration
import org.apache.flink.types.Row
import org.apache.flink.util.Collector
import org.apache.flink.util.OutputTag

/**
 * metric数据提取算子
 *
 * created by Xiao Zeng on 2021/1/6
 */
class MetricExtractFunction(private val metricID: String) : AbstractMetricExtractFunction<Metric>() {

    private lateinit var countTag: OutputTag<Metric>

    /**
     * 初始化OutputTag
     *
     * @param parameters flink配置
     */
    override fun open(parameters: Configuration) {
        countTag = getOutputTag()
    }

    /**
     * 提取metric信息
     * 使用[Collector.collect]传递流数据
     * 使用[org.apache.flink.streaming.api.functions.ProcessFunction.Context.output]截取metric统计信息
     * 每一条数据流过将会产生一条metric统计数据
     *
     * @param value 流经的数据
     * @param ctx flink runtime context
     * @param out flink数据收集器
     */
    override fun processElement(value: Row, ctx: Context, out: Collector<Row>) {
        // 发送一条计数信息，统计条数+1
        ctx.output(countTag, Metric(metricID, 1))
        // 传递计算数据，用于后续的数据计算
        out.collect(value)
    }

    /**
     * 生成metric唯一标识，metricID作为唯一的识别符
     * 实现[AbstractMetricExtractFunction.getOutputTag]，用于每个metric提取算子生成唯一的识别符
     * metricID在构建flink JobGraph时注入，使用的是[com.datiip.rt.metadata.model.Runlet.name]
     * 由于[com.datiip.rt.metadata.model.Runlet.name]的唯一性，可以保证metric的唯一性，统计信息将不会重复计算
     */
    override fun getOutputTag(): OutputTag<Metric> {
        return OutputTag(metricID, TypeInformation.of(Metric::class.java))
    }
}
