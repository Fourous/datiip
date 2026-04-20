/*******************************************************************************
 * Copyright (c) 2020. DATIIP. All rights reserved.
 ******************************************************************************/

package com.datiip.rt.metadata.model

import com.datiip.rt.metadata.MetaData
import java.io.Serializable

/**
 * Created by YouWei Zhang on 2020/4/10.
 */
data class Inlet(
    val name: String,
    val type: String,
    var parallelism: Int,
    val properties: MutableMap<String, Any>,
    val deserializer: Deserializer,
    val datalake: Datalake,
    val metadata: MetaData = MetaData(listOf())
) : Serializable
