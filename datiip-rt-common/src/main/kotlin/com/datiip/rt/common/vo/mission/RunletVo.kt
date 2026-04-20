/*******************************************************************************
 * Copyright (c) 2020. DATIIP. All rights reserved.
 ******************************************************************************/

package com.datiip.rt.common.vo.mission


/**
 * Created by lengwh on 2020-4-17.
 */
class RunletVo(val name: String = "", val functors: List<FunctorVo> = listOf()) {

    override fun toString(): String {
        return "RunletVo{name=$name, functors=$functors}"
    }
}
