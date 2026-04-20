/*******************************************************************************
 * Copyright (c) 2020. DATIIP. All rights reserved.
 ******************************************************************************/

package com.datiip.rt.metadata

import java.io.Serializable

/**
 * Created by YouWei Zhang on 2020/4/7.
 */
data class Table(
    val name: String,
    val columns: List<Column>,
    val alias: String = "",
    val properties: Map<String, Any> = mapOf()
) : Serializable
