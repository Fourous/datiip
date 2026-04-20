package com.datiip.rt.vo.request

import java.io.Serializable

/**
 * @ClassName PerJobParamVo
 * @Description
 * @Author huyukang
 * @Date 2021/7/27  11:10
 **/
data class PerJobParamVo(
    val modelID: String,
    val jm: Int? = 4096,
    val tm: Int? = 4096,
    val containerNum: Int? = 1,
    val slot: Int? = 4,
    val queue: String? = "default",
    val appName: String? = "yarn_session_$modelID"
): Serializable
