/*******************************************************************************
 * Copyright (c) 2020. DATIIP. All rights reserved.
 ******************************************************************************/

package com.datiip.rt.schema.dataflow

import com.datiip.rt.schema.Functor
import com.datiip.rt.schema.Name

/**
 * created by Xiao Zeng on 2020/7/24
 */
class MissionProperties(
    val name: Name,
    val functor: Functor,
    val properties: Map<String, Any>
)
