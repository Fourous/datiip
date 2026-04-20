package com.datiip.rt.entity

/**
 * created by YuKang Hu on 2021/1/22
 */
class FlinkCheckpoint {
    var counts: CheckpointCount? = null
    var history: List<String>? = null
    var latest: CheckpointLatest? = null
    var summary: CheckpointSummary? = null

}
