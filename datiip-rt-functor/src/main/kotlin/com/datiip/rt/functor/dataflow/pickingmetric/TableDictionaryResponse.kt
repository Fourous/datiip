package com.datiip.rt.functor.dataflow.pickingmetric

/**
 * @ClassName TableDictionaryResponse
 * @Description
 * @Author huyukang
 * @Date 2021/10/25  10:37
 **/

data class TableDictionaryResponse(
    val dataSource: String,
    val sourceName: String
) {
    override fun toString(): String {
        return "TableDictionaryResponse(dataSource='$dataSource', sourceName='$sourceName')"
    }
}
