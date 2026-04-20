package com.datiip.rt.functor.dataflow.targetAppear

import org.apache.commons.lang3.StringUtils
import org.apache.commons.lang3.math.NumberUtils

/**
 * created by YuKang Hu on 2020/8/4
 */
class TargetAppearCondition(
    val leavetimeStr: String
) {
    var leavetime: Int = 0

    init {
        if (StringUtils.isNotEmpty(leavetimeStr) && StringUtils.isNumeric(leavetimeStr)) {
            this.leavetime = NumberUtils.toInt(leavetimeStr)
        }
    }
}
