/*******************************************************************************
 * Copyright (c) 2020. DATIIP. All rights reserved.
 ******************************************************************************/

package com.datiip.rt.schema.dataflow

/**
 * created by Xiao Zeng on 2020/7/24
 */
class Items(
    val properties: Map<String, Any>,
    val type: String,
    val description: String,
    val required: List<String>
)
