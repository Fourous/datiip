package com.datiip.rt.functor.dataflow.math

/**
 * created by Xiao Zeng on 2020/12/31
 */
object ResultTransformerFactory {

    fun get(outTypeEnum: OutTypeEnum, format: String): ResultTransformer {
        return when (outTypeEnum) {
            OutTypeEnum.DATE -> DateResultTransformer()
            OutTypeEnum.NUMBER -> NumberResultTransformer()
            OutTypeEnum.SDF -> SDFResultTransformer(format)
        }
    }
}
