/*******************************************************************************
 * Copyright (c) 2020. DATIIP. All rights reserved.
 ******************************************************************************/

package com.datiip.rt.metadata

import java.io.Serializable

/**
 * Created by YouWei Zhang on 2020/4/7.
 */
data class Column(
    val name: String,
    val type: String,
    val alias: String = "",
    val format: String = "",
    val properties: Map<String, Any> = mapOf()
) : Serializable
