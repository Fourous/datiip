package com.datiip.rt.entity

/**
 * created by YuKang Hu on 2021/1/28
 */
class DagNode {
    var description: String = ""
    var magnitudeId: String = ""
    var inputNodes: List<Map<String,Any>>? = listOf()
    var operator: String = ""
    var operatorStrategy: String = ""
    var optimizerProperties: String = ""
    var parallelism: Int = 0
}
