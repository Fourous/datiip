/*******************************************************************************
 * Copyright (c) 2020. DATIIP. All rights reserved.
 ******************************************************************************/

package com.datiip.rt.functor.outlet.jdbc

import com.datiip.rt.metadata.Column
import com.datiip.rt.util.JdbcUtil.checkColumns
import com.datiip.rt.util.JdbcUtil.checkTableExists
import com.datiip.rt.util.JdbcUtil.execute
import org.slf4j.LoggerFactory
import java.sql.Connection

/**
 * 数据库客户端
 *
 * created by Xiao Zeng on 2020/4/15
 */
class JdbcClient(private val connection: Connection) {

    private val logger = LoggerFactory.getLogger(JdbcClient::class.java)

    /**
     * 新增一条数据库记录（原来）
     * 修改为批量insert
     *
     * @param tableName 表名称
     * @param columns 字段列表
     * @param datas 数据库记录
     */
    fun insert(tableName: String, columns: List<Column>, datas: List<List<Any>>): Boolean {
        val tableNameResult = tableName.toUpperCase()
        if (!checkTableExists(connection, tableNameResult)){
            logger.info("$tableNameResult does not exist.")
            return false
        }
        if (!checkColumns(connection, tableNameResult, columns)) {
            logger.info("$tableNameResult does exists but does not match, ignored.")
            return false
        }
        val sb = StringBuilder("INSERT INTO ${tableName.toUpperCase()} (")
        val values = StringBuilder(" VALUES(")
        for (index in columns.indices) {
            sb.append(columns[index].name.toUpperCase())
            values.append("?")
            if (index != columns.size - 1) {
                sb.append(",")
                values.append(",")
            }
        }
        sb.append(")")
        values.append(")")
        val sql = sb.append(values.toString()).toString()
        logger.info("tableNameResult----------------${tableNameResult}")
        logger.info("datas----------------${datas}")
        logger.info("sql----------------${sql}")
        return execute(connection, sql, datas)
    }
}
