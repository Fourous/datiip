/*******************************************************************************
 * Copyright (c) 2020. DATIIP. All rights reserved.
 ******************************************************************************/

package com.datiip.rt.metadata.model

import java.io.Serializable

/**
 * Created by YouWei Zhang on 2020/4/10.
 */
data class Model(
    val id: String,
    val name: String,
    val parallelism: Int,
    val inlets: List<InletGroup>,
    val runlets: List<Runlet>,
    val outlets: List<Outlet>,
    val perParams: String
) : Serializable {
    override fun toString(): String {
        return "Model{id=$id name=$name parallelism=$parallelism inlets=$inlets runlets=$runlets ourlets=$outlets perParams=$perParams}"
    }
}
