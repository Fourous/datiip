package com.datiip.rt.functor.dataflow.union

import com.fasterxml.jackson.databind.node.ArrayNode
import com.fasterxml.jackson.databind.node.ObjectNode
import com.fasterxml.jackson.databind.node.TextNode

/**
 * created by YuKang Hu on 2021/5/25
 */
class UnionRule(
    val distinct: Boolean? = true,
    val windowSize: Long,
    val merge: Boolean,
    val correlationColumns: ArrayNode?,
    private val columns1: List<String>,
    private val columns2: List<String>,
    private val streamName1: String,
    private val streamName2: String
) {
    val indices1: MutableList<Int> = mutableListOf()
    val indices2: MutableList<Int> = mutableListOf()
    val mergeOutColumns: MutableList<String> = mutableListOf()
    val merge1 = merge
    init {
    	if (merge){
            if (correlationColumns!!.size() != 2) {
                throw IllegalArgumentException("conditionColumns should have two elements.")
            }
            val streamConfig1 = correlationColumns[0] as ObjectNode
            val streamConfig2 = correlationColumns[1] as ObjectNode
            val stream1 = (streamConfig1["stream"] as TextNode?)?.textValue() ?: streamName1
            val stream2 = (streamConfig2["stream"] as TextNode?)?.textValue() ?: streamName2
            if (stream1 == stream2) {
                val targetColumns1 = (streamConfig1["columns"] as ArrayNode).map { (it as TextNode).textValue() }
                val targetColumns2 = (streamConfig2["columns"] as ArrayNode).map { (it as TextNode).textValue() }
                indices1.addAll(targetColumns1.map { columns1.indexOf(it) })
                indices2.addAll(targetColumns2.map { columns2.indexOf(it) })
                if (indices1.contains(-1) || indices2.contains(-1)) {
                    throw IllegalArgumentException("$stream1 does not exists fields $targetColumns1.")
                }
                mergeOutColumns.addAll(targetColumns1)
            } else {
                if (stream1 == streamName1) {
                    val targetColumns1 = (streamConfig1["columns"] as ArrayNode).map { (it as TextNode).textValue() }
                    indices1.addAll(targetColumns1.map { columns1.indexOf(it) })
                    val targetColumns2 = (streamConfig2["columns"] as ArrayNode).map { (it as TextNode).textValue() }
                    indices2.addAll(targetColumns2.map { columns2.indexOf(it) })
                    if (indices1.contains(-1) || indices2.contains(-1)) {
                        throw IllegalArgumentException("$stream1 does not exists fields $targetColumns1.")
                    }
                    mergeOutColumns.addAll(targetColumns1)
                } else {
                    val targetColumns1 = (streamConfig1["columns"] as ArrayNode).map { (it as TextNode).textValue() }
                    indices1.addAll(targetColumns1.map { columns2.indexOf(it) })
                    val targetColumns2 = (streamConfig2["columns"] as ArrayNode).map { (it as TextNode).textValue() }
                    indices2.addAll(targetColumns2.map { columns1.indexOf(it) })
                    if (indices1.contains(-1) || indices2.contains(-1)) {
                        throw IllegalArgumentException("$stream1 does not exists fields $targetColumns1.")
                    }
                    mergeOutColumns.addAll(targetColumns1)
                }
            }
            if (indices1.size != indices2.size || indices1.size <= 0 || indices2.size <= 0) {
                throw IllegalArgumentException("conditionColumns columns is not matched.")
            }
            if (indices1.contains(-1) || indices2.contains(-1)) {
                throw IllegalArgumentException("correlation columns does not exists.")
            }
        }
    }
}
