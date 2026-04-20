/*******************************************************************************
 * Copyright (c) 2020. DATIIP. All right reserved.
 ******************************************************************************/

package com.datiip.rt.vo.response

/**
 * created by Xiao Zeng on 2020/7/14
 */
enum class ErrorCase(val case: String) {
    ERROR("500"),
    BAD_REQUEST("400"),
    NOT_RUNNING("1000"),
    IS_RUNNING("1001")
}
