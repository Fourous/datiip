/*******************************************************************************
 * Copyright (c) 2020. DATIIP. All rights reserved.
 ******************************************************************************/

package com.datiip.rt.metadata.model

import java.io.Serializable

/**
 * Created by YouWei Zhang on 2020/4/9.
 */
data class ScalarFunctor(
    val name: String,
    val functor: String,
    val resource: String,
    val inColumns: List<String>,
    val outColumns: List<String>,
    val properties: Map<String, Any>
) : Serializable
