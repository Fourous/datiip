package com.datiip.rt.functor.datafactory.df

import com.datiip.rt.metadata.model.Datalake
import com.fasterxml.jackson.databind.JsonNode

/**
 * 数据库信息解析父类，主要用于构建责任链
 *
 * created by Xiao Zeng on 2020/8/10
 */
abstract class AbstractDatalakeParser {
    /**
     * 责任链的下一个节点
     */
    var next: AbstractDatalakeParser? = null

    /**
     * 添加多个节点，构成责任链
     *
     * @param parser 数据库信息解析类
     */
    fun add(vararg parser: AbstractDatalakeParser) {
        for (i in 0 until parser.size - 1) {
            parser[i].next = parser[i + 1]
        }
    }

    /**
     * 数据库解析方法
     *
     * @param json 数据工厂接口返回的资源信息
     */
    abstract fun parse(json: JsonNode): Datalake?
}
