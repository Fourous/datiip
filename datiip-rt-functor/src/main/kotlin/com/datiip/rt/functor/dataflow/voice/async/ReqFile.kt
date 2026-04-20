package com.datiip.rt.functor.dataflow.voice.async

/**
 * created by Xiao Zeng on 2020/12/15
 */
data class ReqFile(
    /* 文件标识，必填 */
    val id: String,
    /* 文件地址，必填 */
    val url: String,
    /* 存储方式，非必填 */
    val store: Int? = 0, //
    val table: String? = ""// 存储表名，非必填
) {
    override fun toString(): String {
        return "ReqFile(id='$id', url='$url', store=$store, table=$table)"
    }
}
