package com.datiip.rt.functor.dataflow.silent

/**
 * created by Xiao Zeng on 2020/9/9
 */
class ResourceDescriptor(
    val resourceID: String,
    val column: String
) {
    override fun toString(): String {
        return "ResourceDescriptor(resourceID='$resourceID', column='$column')"
    }
}
