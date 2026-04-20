/*******************************************************************************
 * Copyright (c) 2020. DATIIP. All rights reserved.
 ******************************************************************************/

package com.datiip.rt.metadata.model

import com.datiip.rt.metadata.MetaData

/**
 * created by Xiao Zeng on 2020/6/17
 */
class InletGroup(
    val resourceID: String,
    val inlet: Inlet,
    val inletType: InletTypeEnum,
    val metadata: MetaData,
    val inletStreamM: Map<String, String> = mapOf()
) {
    override fun toString(): String {
        return "InletGroup{resourceID=$resourceID inlet=$inlet inletType=$inletType metadata=$metadata inletStreamM=$inletStreamM}"
    }
}
