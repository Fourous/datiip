package com.datiip.rt.common.function.metric

import org.apache.flink.streaming.api.functions.ProcessFunction
import org.apache.flink.types.Row
import org.apache.flink.util.OutputTag

/**
 * metric数据提取算子接口
 * 限定使用SideOutput的方式输出metric统计数据，需要确保返回的OutputTag的唯一性，否则统计将出现重复统计的问题
 * 目前使用[com.datiip.rt.metadata.model.Runlet.name]作为唯一标识
 *
 * created by Xiao Zeng on 2021/1/8
 */
abstract class AbstractMetricExtractFunction<T> : ProcessFunction<Row, Row>() {

    abstract fun getOutputTag(): OutputTag<T>
}
