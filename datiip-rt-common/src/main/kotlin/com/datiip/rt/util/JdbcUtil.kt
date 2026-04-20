package com.datiip.rt.util

import com.datiip.rt.metadata.Column
import org.slf4j.LoggerFactory
import java.sql.Clob
import java.sql.Connection
import java.sql.Date
import java.sql.PreparedStatement
import java.sql.ResultSet

/**
 * 数据库工具类
 *
 * created by Xiao Zeng on 2020/7/29
 */
object JdbcUtil {

    /**
     * 数据库类型枚举
     * 不同的数据库类型将影响生成的创建表sql
     */
    enum class DbTypeEnum {
        MYSQL,
        ORACLE
    }

    /**
     * 根据数据库connection的metadata信息判定指定表是否存在
     */
    fun checkTableExists(connection: Connection, tableName: String): Boolean {
        val metaData = connection.metaData
        return metaData.getTables(null, metaData.userName.toUpperCase(), tableName, arrayOf("TABLE")).use(ResultSet::next)
    }

    /**
     * 创建表
     * 根据指定的表名、数据库字段创建对应的表
     * [clob|boolean|datetime|numeric|timestamp|string]类型会根据数据库类型映射成指定的数据库类型
     */
    fun createTable(connection: Connection, tableName: String, columns: List<Column>, dbType: DbTypeEnum = DbTypeEnum.ORACLE): Boolean {
        val sb = StringBuilder("CREATE TABLE $tableName (")
        when (dbType) {
            DbTypeEnum.ORACLE -> {
                for (index in columns.indices) {
                    sb.append("${columns[index].name.toUpperCase()} ${columnTypeForOracle(columns[index].type)}")
                    if (index != columns.size - 1) {
                        sb.append(",")
                    }
                }
            }
            DbTypeEnum.MYSQL -> {
                for (index in columns.indices) {
                    sb.append("${columns[index].name.toUpperCase()} ${columnTypeForMysql(columns[index].type)}")
                    if (index != columns.size - 1) {
                        sb.append(",")
                    }
                }
            }
        }
        sb.append(")")
        return connection.prepareStatement(sb.toString()).use(PreparedStatement::execute)
    }

    /**
     * 预编译指定的sql，并根据传入的参数集合设置sql参数
     * 不返回执行数据，适用于非查询类sql
     */
    fun execute(connection: Connection, sql: String, datas: List<List<Any>>): Boolean {
        val logger = LoggerFactory.getLogger(JdbcUtil::class.java)
        //设置不自动提交
        connection.autoCommit = false
        val statement = connection.prepareStatement(sql)
        for (data in datas) {
            for (index in data.indices) {
                when (val columnData = data[index]) {
                    is Date -> statement.setDate(index + 1, columnData)
                    is Clob -> statement.setClob(index + 1, columnData)
                    is Int -> statement.setInt(index + 1, columnData)
                    is Long -> statement.setLong(index + 1, columnData)
                    else -> statement.setString(index + 1, columnData.toString())
                }
            }
            statement.addBatch()
        }
        val counts = statement.use(PreparedStatement::executeBatch)
        connection.commit()
        return datas.size == counts.size
    }

    /**
     * 检查指定的表字段与指定的字段集合是否吻合，即判断是否是同一张表
     */
    fun checkColumns(connection: Connection, tableName: String, insertColumns: List<Column>): Boolean {
        val metaData = connection.metaData
        val columns = metaData.getColumns(null, metaData.userName.toUpperCase(), tableName, null)
        val dbColumns: MutableList<String> = mutableListOf()
        while (columns.next()) {
            dbColumns.add(columns.getString("COLUMN_NAME"))
        }
        if (dbColumns.size < insertColumns.size) {
            return false
        } else {
            for (index in insertColumns.indices) {
                if (!dbColumns.contains(insertColumns[index].name.toUpperCase()))
                    return false
            }
            return true
        }
    }

    /**
     * 外部数据类型转换为oracle数据类型
     */
    private fun columnTypeForOracle(type: String): String {
        return when (type) {
            "clob" -> "CLOB"
            "datetime" -> "DATE"
            "boolean" -> "VARCHAR2(6)"
            "numeric" -> "LONG"
            "timestamp" -> "TIMESTAMP"
            "string" -> "VARCHAR2(600)"
            else -> "VARCHAR2(128)"
        }
    }

    /**
     * 外部数据类型转换为mysql数据类型
     */
    private fun columnTypeForMysql(type: String): String {
        return when (type) {
            "clob" -> "TEXT"
            "boolean" -> "VARCHAR(6)"
            "datetime" -> "DATETIME"
            "numeric" -> "INT"
            "timestamp" -> "TIMESTAMP"
            "string" -> "VARCHAR(600)"
            else -> "VARCHAR(128)"
        }
    }

    /**
     * 预编译指定的sql，设置sql参数，并返回sql执行结果
     * 适用于查询类sql
     * 查询完成的sql将被包装秤List<Map<String, Any>>格式
     */
    fun executeQuery(connection: Connection, sql: String, parameter: List<Any>): List<Map<String, Any>> {
        val statement = connection.prepareStatement(sql)
        for (index in parameter.indices) {
            when (val columnData = parameter[index]) {
                is Date -> statement.setDate(index + 1, columnData)
                is Clob -> statement.setClob(index + 1, columnData)
                is Int -> statement.setInt(index + 1, columnData)
                is Long -> statement.setLong(index + 1, columnData)
                else -> statement.setString(index + 1, columnData.toString())
            }
        }
        val dataList = mutableListOf<Map<String, Any>>()
        statement.use {
            val resultSet = it.executeQuery()
            while (resultSet.next()) {
                val metaData = resultSet.metaData
                val row = mutableMapOf<String, Any>()
                for (i in 1..metaData.columnCount) {
                    val columnName = metaData.getColumnName(i)
                    row[columnName] = resultSet.getObject(columnName)
                }
                dataList.add(row)
            }
            resultSet
        }
        return dataList
    }

    /**
     * 预编译指定的sql，设置sql参数，并返回sql执行结果
     * 适用于查询类sql
     */
    fun executeQuery(connection: Connection, sql: String): List<Map<String, Any>> {
        val statement = connection.prepareStatement(sql)
        val dataList = mutableListOf<Map<String, Any>>()
        statement.use {
            val resultSet = it.executeQuery()
            while (resultSet.next()) {
                val metaData = resultSet.metaData
                val row = mutableMapOf<String, Any>()
                for (i in 1..metaData.columnCount) {
                    val columnName = metaData.getColumnName(i)
                    row[columnName] = resultSet.getObject(columnName)
                }
                dataList.add(row)
            }
            resultSet
        }
        return dataList
    }
}
