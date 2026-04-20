package com.datiip.rt.vo.request

import java.io.Serializable

/**
 * @ClassName CreateYarnSessionParams
 * @Description
 * @Author huyukang
 * @Date 2021/6/22  15:30
 **/
data class CreateYarnSessionParams (
    val modelID: String,
    val jm: Int? = 4096,
    val tm: Int? = 4096,
    val containerNum: Int? = 1,
    val slot: Int? = 4,
    val queue: String? = "default",
    val appName: String? = "yarn_session_$modelID"
) : Serializable
