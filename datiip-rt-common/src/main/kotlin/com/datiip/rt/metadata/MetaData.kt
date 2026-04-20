/*******************************************************************************
 * Copyright (c) 2020. DATIIP. All rights reserved.
 ******************************************************************************/

package com.datiip.rt.metadata

import java.io.Serializable

/**
 * Created by YouWei Zhang on 2020/4/7.
 */
data class MetaData(
    val tables: List<Table>,
    val properties: Map<String, Any> = mapOf()
) : Serializable {
    override fun toString(): String {
        return "MetaData{tables=$tables properties=$properties}"
    }
}
