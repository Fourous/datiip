/*******************************************************************************
 * Copyright (c) 2020. DATIIP. All rights reserved.
 ******************************************************************************/

package com.datiip.rt.schema.scalar

/**
 * created by Xiao Zeng on 2020/7/24
 */
class ModelJsonSchema(
    val properties: ModelProperties,
    val type: String,
    val description: String,
    val title: String,
    val required: List<String>
)

