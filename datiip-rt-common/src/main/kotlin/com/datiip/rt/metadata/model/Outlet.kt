/*******************************************************************************
 * Copyright (c) 2020. DATIIP. All rights reserved.
 ******************************************************************************/

package com.datiip.rt.metadata.model

import java.io.Serializable

/**
 * Created by YouWei Zhang on 2020/4/10.
 */
data class Outlet(
    val name: String,
    val type: String,
    val parallelism: Int,
    val properties: Map<String, Any>,
    val serializer: Serializer,
    val datalake: Datalake,
    val depends: List<Depends>
) : Serializable {
    override fun toString(): String {
        return "Outlet{name=$name type=$type parallelism=$parallelism properties=$properties serializer=$serializer datalake=$datalake depends=$depends}"
    }
}
