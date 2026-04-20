/*******************************************************************************
 * Copyright (c) 2020. DATIIP. All rights reserved.
 ******************************************************************************/

package com.datiip.rt.schema.dataflow

/**
 * created by Xiao Zeng on 2020/7/24
 */
class Depends(
    val items: Items,
    val type: String,
    val minItems: Int = 1,
    val maxItems: Int = 1,
    val description: String
)
