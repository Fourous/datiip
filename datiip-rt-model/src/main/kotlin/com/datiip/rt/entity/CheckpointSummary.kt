package com.datiip.rt.entity

/**
 * created by YuKang Hu on 2021/1/28
 */
class CheckpointSummary {
    var alignmentBuffered: MutableMap<String,Int> = mutableMapOf()
    var endToEndDuration: MutableMap<String,Int> = mutableMapOf()
    var stateSize: MutableMap<String,Int> = mutableMapOf()
}
