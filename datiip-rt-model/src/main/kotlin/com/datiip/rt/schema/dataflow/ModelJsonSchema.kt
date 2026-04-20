/*******************************************************************************
 * Copyright (c) 2020. DATIIP. All rights reserved.
 ******************************************************************************/

package com.datiip.rt.schema.dataflow

/**
 * created by Xiao Zeng on 2020/7/24
 */
class ModelJsonSchema(
    val properties: ModelProperties,
    val type: String,
    val required: List<String>,
    val title: String
)
