package com.datiip.rt.functor.datafactory.entity

import com.datiip.rt.metadata.Column
import com.datiip.rt.metadata.model.Datalake
import java.io.Serializable

/**
 * created by Xiao Zeng on 2020/8/10
 */
class Resource(
    val resourceID: String,
    val columns: List<Column>,
    val tableName: String,
    val datalake: Datalake
) : Serializable {
    override fun toString(): String {
        return "Resource{resourceID=$resourceID columns=$columns tableName=$tableName datalake=$datalake}"
    }
}
