package com.datiip.rt.common.row

/**
 * created by YuKang Hu on 2021/5/17
 */
data class TsData(
    /* 算子编号 */
    val functorID: String,
    /* 算子名称 */
    val functorName: String,
    /* 操作方式,规则ID */
    var ruleId: String,
    /* 规则名称 */
    val ruleName: String? = "",
    /* 备注 */
    val comment: String? = ""
){
    override fun toString(): String {
        return "$functorID|##|$functorName|##|$ruleId|##|$ruleName|##|$comment"
    }
}
