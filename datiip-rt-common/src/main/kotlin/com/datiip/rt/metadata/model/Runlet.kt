/*******************************************************************************
 * Copyright (c) 2020. DATIIP. All rights reserved.
 ******************************************************************************/

package com.datiip.rt.metadata.model

import com.datiip.rt.metadata.RunletType
import com.fasterxml.jackson.databind.DeserializationFeature
import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.databind.node.ObjectNode
import com.fasterxml.jackson.module.kotlin.readValue
import com.fasterxml.jackson.module.kotlin.registerKotlinModule
import java.io.Serializable

/**
 * Created by YouWei Zhang on 2020/4/9.
 */
data class Runlet(
    val name: String,
    val type: String,
    val parallelism: Int,
    val depends: List<Depends>,
    val functors: List<ObjectNode>,
    val metricEnable: Boolean = true,
    // 内部使用的值，用于对runlet进行层级的排序，保证job graph构建的顺序性
    var grade: Int = 0
) : Serializable {

    fun getType(): RunletType {
        return RunletType.valueOf(type.toUpperCase())
    }

    fun getDataFlowFunctor(): DataflowFunctor {
        if (getType() != RunletType.DATAFLOW) {
            throw IllegalArgumentException("Not a dataflow runlet")
        }

        val objectMapper = ObjectMapper().registerKotlinModule()
            .disable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)
        val functors: List<DataflowFunctor> =
            objectMapper.readValue(objectMapper.writeValueAsString(functors))
        return functors[0]
    }

    fun getScalarFunctors(): List<ScalarFunctor> {
        if (getType() != RunletType.MAPLAMBDA) {
            throw IllegalArgumentException("Not a mapLambda runlet")
        }

        val objectMapper = ObjectMapper().registerKotlinModule()
            .disable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)
        return objectMapper.readValue(objectMapper.writeValueAsString(this.functors))
    }

    override fun toString(): String {
        return "Runlet{name=$name type=$type parallelism=$parallelism depends=$depends functors=$functors metricEnable=$metricEnable grade=$grade}"
    }
}
