/*******************************************************************************
 * Copyright (c) 2020. DATIIP. All rights reserved.
 ******************************************************************************/

package com.datiip.rt.functor.dataflow.inout

/**
 * created by Xiao Zeng on 2020/6/5
 */
enum class InOutAreaWarningResult(val status: String) {
    ENTER_CORE("10"),
    ENTER_BUFFER("20"),
    LEAVE_CORE("30"),
    LEAVE_BUFFER("40"),
    NONE("00");
}
