package com.datiip.rt.functor.inlet

import com.datiip.rt.common.FlinkStream
import com.datiip.rt.common.rowtypeinfo.RowTypeInfos.originTypeInfo
import com.datiip.rt.common.rowtypeinfo.RowTypeInfos.rtResultTypeInfo
import com.datiip.rt.common.rowtypeinfo.RowTypeInfos.rtSourceTypeInfo
import com.datiip.rt.functor.inlet.kafka.AbstractDeserializer
import com.datiip.rt.functor.inlet.kafka.DiversionDeserializer
import com.datiip.rt.functor.inlet.kafka.LineDeserializer
import com.datiip.rt.functor.inlet.kafka.RTResultDeserializer
import com.datiip.rt.metadata.model.Inlet
import com.fasterxml.jackson.databind.node.ObjectNode
import org.apache.flink.api.common.functions.FlatMapFunction
import org.apache.flink.streaming.api.datastream.DataStream
import org.apache.flink.streaming.api.datastream.DataStreamSource
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment
import org.apache.flink.streaming.connectors.kafka.FlinkKafkaConsumer011
import org.apache.flink.types.Row
import org.apache.flink.util.Collector
import org.slf4j.LoggerFactory
import java.util.Properties

/**
 * kafka输入算子
 *
 * Created by YouWei Zhang on 2020/4/12.
 */
class KafkaInlet(val modelID: String, val inlet: Inlet) : InletFunctor {

    companion object {

        private fun defaultConsumerProperties(): Properties {
            val properties = Properties()
            properties["session.timeout.ms"] = 150000
            properties["request.timeout.ms"] = 155000
            properties["heartbeat.interval.ms"] = 3000
            properties["max.partition.fetch.bytes"] = 1048576
            properties["enable.auto.commit"] = "true"
            properties["auto.commit.interval.ms"] = 5000

            return properties
        }
    }

    override fun invoke(
        env: StreamExecutionEnvironment,
        missionStream: DataStream<ObjectNode>
    ): Map<String, FlinkStream<Row>> {
        val logger = LoggerFactory.getLogger(KafkaInlet::class.java)

        val deserializer: AbstractDeserializer = when (inlet.deserializer.name) {
            "diversionLine" -> DiversionDeserializer()
            "line" -> LineDeserializer()
            "rtResultLine" -> RTResultDeserializer()
            else -> throw IllegalArgumentException("Not support deserializer ${inlet.deserializer.name}")
        }

        // 此处的resourceID为数据工厂中注册到数据目录的资源编号，每个kafka inlet只会读取一种原始数据
        // 读取之后的数据的tableName即为传入的resourceID，此resourceID在InletParser ORIGIN类型时设置
        // 在之前的时候tableName为kafka topic，会存在后续的资源id与topic无法对应的问题，因此从源头上将数据与资源对应起来即可解决后续的诸多问题
        // 只有ORIGIN类型的kafka inlet才会用到此属性，传递到了LineDeserializer中，每次读取数据的时候会将tableName设置为传入的resourceID
        val resourceID = (inlet.properties["resourceID"] as String?) ?: ""
        deserializer.configure(modelID, resourceID, inlet.metadata, inlet.deserializer)

        val datalakeProperties = inlet.datalake.properties
        val bootstrapServers = datalakeProperties["bootstrap.servers"] as String?
        if (bootstrapServers.isNullOrEmpty()) {
            throw IllegalArgumentException("bootstrap.servers for kafka datalake is empty..")
        }
        val topics = inlet.properties["topics"] as String?
        logger.info("bootstrapServers=$bootstrapServers topics=$topics resourceID=$resourceID modelID=$modelID")
        if (topics.isNullOrEmpty()) {
            throw IllegalArgumentException("topics for kafka inlet is empty..")
        }
        val groupId = inlet.properties["groupID"] as String?
        if (groupId.isNullOrEmpty()) {
            throw IllegalArgumentException("groupId for kafka inlet is empty..")
        }
        val autoOffsetReset = inlet.properties["autoOffsetReset"] as String? ?: "latest"

        val properties = defaultConsumerProperties()
        properties.putAll(datalakeProperties)
        properties["group.id"] = groupId
        properties["auto.offset.reset"] = autoOffsetReset
        val dataStreamSource: DataStreamSource<Row> =
            env.addSource(FlinkKafkaConsumer011(topics.split(","), deserializer, properties))
        dataStreamSource.parallelism = inlet.parallelism


        logger.info("KafkaInlet------dataStreamSource---------$dataStreamSource")
        // 过滤掉null记录
        val dataStream = dataStreamSource.filter { value ->
            logger.info("value=$value")
            value != null
        }
        dataStream.parallelism = inlet.parallelism

        val outDataStream = when (inlet.deserializer.name) {
            "line" -> dataStream.returns(originTypeInfo)
            "rtResultLine" -> dataStream.returns(rtResultTypeInfo)
            "diversionLine" -> {
                // 过滤分流结果按任务打平记录，一个任务一条记录。
                val lateralDataStream = dataStream.flatMap(object : FlatMapFunction<Row, Row> {
                    @Suppress("UNCHECKED_CAST")
                    override fun flatMap(value: Row?, out: Collector<Row>) {
                        logger.info("KafkaInlet------value---------$value")
                        if (value == null) return

                        val tableName = value.getField(0) as String
                        val modelID = value.getField(1) as String
                        val tableData = value.getField(3) as String
                        val missionIDList = (value.getField(2) as String).split(",")
                        missionIDList.forEach { missionID ->
                            out.collect(Row.of(tableName, modelID, missionID, tableData))
                        }
                    }
                }).returns(rtSourceTypeInfo)

                lateralDataStream.parallelism = inlet.parallelism
                lateralDataStream
            }
            else -> throw IllegalArgumentException("Not support deserializer ${inlet.deserializer.name}")
        }

        return mapOf("source" to FlinkStream(inlet.metadata, outDataStream))
    }
}
