/*******************************************************************************
 * Copyright (c) 2020. DATIIP. All rights reserved.
 ******************************************************************************/

package com.datiip.rt.functor.outlet

import com.datiip.rt.common.FlinkStream
import com.datiip.rt.functor.outlet.kafka.AbstractSerializer
import com.datiip.rt.functor.outlet.kafka.DiversionSerializer
import com.datiip.rt.functor.outlet.kafka.LineSerializer
import com.datiip.rt.functor.outlet.kafka.RTResultSerializer
import com.datiip.rt.metadata.model.Outlet
import com.fasterxml.jackson.databind.node.ObjectNode
import org.apache.flink.streaming.api.datastream.DataStream
import org.apache.flink.streaming.connectors.kafka.FlinkKafkaProducer011
import org.apache.flink.types.Row
import org.slf4j.LoggerFactory
import java.util.Properties

/**
 * kafka数据写入算子
 *
 * Created by YouWei Zhang on 2020/4/12.
 */
class KafkaOutlet(val modelID: String, val outlet: Outlet) : OutletFunctor {

    private val logger = LoggerFactory.getLogger(KafkaOutlet::class.java)
    companion object {
        private fun defaultProducerProperties(): Properties {
            val properties = Properties()
            properties["acks"] = "1"
            properties["max.request.size"] = 1048576
            properties["compression.type"] = "gzip"

            return properties
        }
    }

    override fun invoke(
            inputStreams: Map<String, Map<String, FlinkStream<Row>>>,
            missionStream: DataStream<ObjectNode>
    ) {
        logger.info("KafkaOutlet.invoke")
        val (dataflowName, streamName) = outlet.depends[0]
        val inFlinkStream = inputStreams[dataflowName]?.get(streamName)
                ?: throw IllegalArgumentException("Input stream not found")

        val serializer: AbstractSerializer = when (outlet.serializer.name) {
            "diversionLine" -> DiversionSerializer()
            "line" -> LineSerializer()
            "rtResultLine" -> RTResultSerializer()
            else -> throw IllegalArgumentException("Not support serializer ${outlet.serializer.name}")
        }
        serializer.configure(modelID, inFlinkStream.metadata, outlet.serializer)

        val datalakeProperties = outlet.datalake.properties
        val bootstrapServers = datalakeProperties["bootstrap.servers"] as String?
        if (bootstrapServers.isNullOrEmpty()) {
            throw IllegalArgumentException("bootstrap.servers for kafka datalake is empty..")
        }
        val topic = outlet.properties["topic"] as String? ?: "default-topic"

        val properties = defaultProducerProperties()
        properties.putAll(datalakeProperties)

        val flinkKafkaProducer = FlinkKafkaProducer011(topic, serializer, properties)
        val dataStreamSink = inFlinkStream.dataStream.addSink(flinkKafkaProducer)
        dataStreamSink.setParallelism(outlet.parallelism)
    }

    override fun invoke2(inputStreams: Map<String, Map<String, FlinkStream<Row>>>, missionStream: DataStream<ObjectNode>): Map<String, FlinkStream<Row>> {
        val (dataflowName, streamName) = outlet.depends[0]
        val inFlinkStream = inputStreams[dataflowName]?.get(streamName)
            ?: throw IllegalArgumentException("Input stream not found")
        return mapOf(dataflowName to inFlinkStream)
    }
}
