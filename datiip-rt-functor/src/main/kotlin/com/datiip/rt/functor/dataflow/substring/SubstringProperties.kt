package com.datiip.rt.functor.dataflow.substring

/**
 * created by Xiao Zeng on 2020/9/25
 */
class SubstringProperties(
    val column: String,
    val keepOrigin: Boolean = true,
    val targetColumn: String,
    val type: String? = SubstringTypeEnum.POSITION.name,
    val start: Int? = -1,
    val end: Int? = -1,
    val substringRule: String = ReplaceRuleEnum.ALL.name,
    val targetString: String? = "",
    val year: Boolean = false,
    val month: Boolean = false,
    val day: Boolean = false,
    val hour: Boolean = false,
    val minute: Boolean = false,
    val second: Boolean = false
)
