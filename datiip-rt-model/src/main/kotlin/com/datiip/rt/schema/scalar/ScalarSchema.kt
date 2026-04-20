/*******************************************************************************
 * Copyright (c) 2020. DATIIP. All rights reserved.
 ******************************************************************************/

package com.datiip.rt.schema.scalar

import com.fasterxml.jackson.annotation.JsonProperty

/**
 * scalar类型的算子schema校验类、schema必须符合此格式要求
 *
 * created by Xiao Zeng on 2020/7/24
 */
class ScalarSchema(
    val name:String,
    val description: String,
    @JsonProperty("model-json-schema")
    val modelJsonSchema: ModelJsonSchema
)
