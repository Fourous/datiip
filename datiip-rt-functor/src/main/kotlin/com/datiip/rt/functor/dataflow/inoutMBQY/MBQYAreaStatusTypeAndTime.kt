package com.datiip.rt.functor.dataflow.inoutMBQY

import com.datiip.rt.functor.dataflow.inout.AreaStatus

/**
 * created by YuKang Hu on 2020/7/24
 */
class MBQYAreaStatusTypeAndTime(
    var updateTime: Long,
    var hasBeenInArea: Boolean,
    var statusType: AreaStatus.StatusType,
    var entertime: Long
)
