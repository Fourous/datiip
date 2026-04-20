package com.datiip.rt.entity

/**
 * created by YuKang Hu on 2021/1/22
 */
class FlinkBackpressure {
    var backpressureLevel: String = ""
    var endTimestamp: Long = -1L
    var status: String = ""
    var subtasks: List<Subtask> = emptyList()


}
