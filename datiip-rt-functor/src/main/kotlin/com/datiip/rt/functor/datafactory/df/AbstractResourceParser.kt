package com.datiip.rt.functor.datafactory.df

import com.datiip.rt.functor.datafactory.entity.Resource
import com.fasterxml.jackson.databind.node.ArrayNode

/**
 * 表结构信息解析父类
 *
 * created by Xiao Zeng on 2020/8/10
 */
abstract class AbstractResourceParser {
    /**
     * 责任链的下一个节点
     */
    var next: AbstractResourceParser? = null

    /**
     * 添加多个节点，构成责任链
     *
     * @param parser 数据库信息解析类
     */
    fun add(vararg parser: AbstractResourceParser) {
        for (i in 0 until parser.size - 1) {
            parser[i].next = parser[i + 1]
        }
    }

    /**
     * 解析表结构信息
     *
     * @param columnJsonArray 数据工厂返回的表结构信息
     * @param dbResourceID 表所属的数据库id
     * @param dbResourceType 表所属的数据库类型
     * @param tableResourceID 表资源id
     * @param tableType 表的类型
     * @param tableName 表名称
     */
    abstract fun parse(columnJsonArray: ArrayNode, dbResourceID: String, dbResourceType: String, tableResourceID: String, tableType: String, tableName: String): Resource?
}
