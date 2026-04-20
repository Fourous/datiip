/*******************************************************************************
 * Copyright (c) 2020. DATIIP. All rights reserved.
 ******************************************************************************/

package com.datiip.rt.vo.request

import com.datiip.rt.metadata.model.Depends
import java.io.Serializable

/**
 * created by Xiao Zeng on 2020/5/14
 */
class OutletVo (
    val name: String,
    val parallelism: Int,
    val datalakeID: String = "",
    val tableName: String = "",
    val depends: Depends
): Serializable
