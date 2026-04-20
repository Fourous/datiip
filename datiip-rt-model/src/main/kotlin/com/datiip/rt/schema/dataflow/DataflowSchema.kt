/*******************************************************************************
 * Copyright (c) 2020. DATIIP. All rights reserved.
 ******************************************************************************/

package com.datiip.rt.schema.dataflow

import com.fasterxml.jackson.annotation.JsonProperty

/**
 * dataflow类型的算子schema校验类、schema必须符合此格式要求
 *
 * created by Xiao Zeng on 2020/7/24
 */
class DataflowSchema(
    val name: String,
    val outputStreams: List<String>,
    val requiredResources: List<String>,
    @JsonProperty("model-json-schema")
    val modelJsonSchema: ModelJsonSchema,
    @JsonProperty("mission-json-schema")
    val missionJsonSchema: MissionJsonSchema,
    val prefixFunctor: List<String>,
    val title: String,
    val description: String
)
