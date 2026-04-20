/*******************************************************************************
 * Copyright (c) 2020. DATIIP. All rights reserved.
 ******************************************************************************/

package com.datiip.rt.functor.dataflow.silent

import java.io.Serializable

/**
 * created by Xiao Zeng on 2020/6/8
 */
class SilentRule(
    val silentInterval: Long,
    val resources: List<ResourceDescriptor>
) : Serializable {
    override fun toString(): String {
        return "SilentRule(silentInterval=$silentInterval, resources=$resources)"
    }
}
