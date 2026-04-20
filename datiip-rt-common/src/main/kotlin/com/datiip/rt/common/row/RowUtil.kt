/*******************************************************************************
 * Copyright (c) 2020. DATIIP. All rights reserved.
 ******************************************************************************/

package com.datiip.rt.common.row

import org.apache.flink.types.Row
import java.text.SimpleDateFormat
import java.util.*
import kotlin.math.abs

/**
 * Row的工具类，模型中的数据统一使用Row存储，遵循指定的格式
 *
 * 引擎中的数据结构如下（以runlet中传递数据/rtw_result的数据示例）：
 * 属性：   tableName       modelID         missionID         tableData          resultTableName      resultData
 * 类型：     String         String          String             String              String               Row
 *             |              |               |                  |                   |                   |
 *
 *         ---------------------------------------------------------------------------------------------------------------------
 *         |              |               |                 |                       |         | ------------------------------  |
 * 数据：   | TB_DW_4G_CDR | TEST_MODEL_ID | TEST_MISSION_ID | 123|++|hubei|++|wuhan | tb_test | | 13522 | 027 | 1995 | hankou | |
 * Row类型 |              |               |                 |                       |         | ------------------------------  |
 *        ---------------------------------------------------------------------------------------------------------------------
 * 其在kafka中的结构如下：
 * TB_DW_4G_CDR@@@TEST_MODEL_ID@@@TEST_MISSION_ID@@@123|++|hubei|++|wuhan@@@tb_test@@@13522|++|027|++|1995|++|hankou
 *
 * 对于tableData，在整个传递过程中使用的|++|拼接的字符串，对于resultData，使用的是[Row]
 * table格式：|++|分隔，适用于表数据之间的分隔。一般用于在计算过程中对原始数据进行反序列化
 * RT格式：使用|++|进行分隔，使用与row的每个属性。一般只会在序列化反序列化时用到
 *
 * Created by YouWei Zhang on 2020/4/15.
 */
object RowUtil {

    /**
     * 通过指定的分隔符拼接数据
     *
     * @param row 模型中用于计算的数据
     * @param separator 拼接的分隔符
     * @param prefix 拼接前缀
     * @param postfix 拼接后缀
     */
    fun joinToString(row: Row, separator: String = ",", prefix: String = "", postfix: String = ""): String {
        val sb = StringBuilder()
        sb.append(prefix)
        for (i in 0 until row.arity) {
            if (i > 0) {
                sb.append(separator)
            }
            val value = row.getField(i)
            if (value != null) {
                sb.append(value)
            }
        }
        sb.append(postfix)

        return sb.toString()
    }

    /**
     * 对row进行大小调整
     * 复制原有的row的所有数据，并将row扩容至新的大小
     * 当新的row容量小于当前的row的容量时，部分数据会丢失
     *
     * @param row 模型中的数据
     * @param newSize 新的Row的大小
     */
    fun newSize(row: Row, newSize: Int): Row {
        val newRow = Row(newSize)
        for (i in 0 until (minOf(newSize, row.arity))) {
            newRow.setField(i, row.getField(i))
        }

        return newRow
    }

    /**
     * 将row转换成table格式的字符串
     *
     * @param row 模型中的数据
     */
    fun toTableData(row: Row): String {
        return joinToString(row, "|++|")
    }

    /**
     * 将table格式的字符串转换成row
     *
     * @param tableData table格式的数据
     */
    fun fromTableData(tableData: String): Row {
        val columns = tableData.split("|++|")
        val row = Row(columns.size)
        for (i in columns.indices) {
            row.setField(i, columns[i])
        }
        return row
    }

    /**
     * 将table格式的字符串转换成row
     *
     * @param tableData table格式的数据
     */
    fun fromRowString(tableData: String): Row {
        val columns = tableData.split(",")
        val row = Row(columns.size)
        for (i in columns.indices) {
            row.setField(i, columns[i])
        }
        return row
    }

    /**
     * 将模型中的数据转换成RT格式的字符串
     *
     * @param row 模型中的数据
     */
    fun toRTData(row: Row): String {
        return joinToString(row, "@@@")
    }

    /**
     * 将RT格式的字符串转换成row
     *
     * @param rtData RT格式的字符串
     */
    fun fromRTData(rtData: String): Row {
        val columns = rtData.split("@@@")
        val row = Row(columns.size)
        for (i in columns.indices) {
            row.setField(i, columns[i])
        }
        return row
    }

    fun fromRecallColumnData(rtData: String): TsData {
        val tsDatas = rtData.split("###")
        val tsData = if (tsDatas.size == 1) {
            tsDatas[0]
        } else {
            tsDatas[tsDatas.size - 1]
        }
        val split = tsData.split("|##|")
        return TsData(split[0], split[1], split[2], split[3], split[4])
    }

    fun hasMetricParam(jsonStr: String): Boolean {
        return jsonStr.contains("node_id") && jsonStr.contains("area_code") && jsonStr.contains("metric_id")
            && jsonStr.contains("metric_value") && jsonStr.contains("begin_time") && jsonStr.contains("end_time") && jsonStr.contains("tags")
    }

    //dataTime在时间段[startTime,endTime]中
    //startTime--> HH:mm:ss   endTime--> HH:mm:ss    dataTime-->yyyy-MM-dd HH:mm:ss
    fun isTimeInTimeScope(startTime: String, endTime: String, dataTime: String): Boolean {
        val dateFormat = SimpleDateFormat("HH:mm:ss")
        var hourMi = "00:00:00"
        if(dataTime.length == 19){
            hourMi = dataTime.substring(11)
        }
        val startDate = dateFormat.parse(startTime)
        val endDate = dateFormat.parse(endTime)
        val dataDate = dateFormat.parse(hourMi)
        val data = Calendar.getInstance()
        val begin = Calendar.getInstance()
        val end = Calendar.getInstance()
        data.time = dataDate
        begin.time = startDate
        end.time = endDate
        if(dataDate.time == startDate.time || dataDate.time == endDate.time){
            return true
        }
        return data.after(begin)&&data.before(end)
    }
    //startTime--> HH:mm:ss
    fun getCurrentDateFromTime(startTime: String): Date{
        val dateFormat = SimpleDateFormat("yyyy/MM/dd HH:mm:ss")
        val currentDateStr = dateFormat.format(Date())
        val yearMonthDay = currentDateStr.substring(0, 10)
        val startDate = "$yearMonthDay $startTime"
        val startTimestamp = Date.parse(startDate)
        return Date(startTimestamp)
    }
    //dataTime与某时间隔多少天 dataTime-->yyyy-MM-dd HH:mm:ss 某时间-->Date
    fun differentDays(dataTime: String,date: Date): Int{
        val time = Date.parse(dataTime.replace("-", "/"))
        val dataDate = Date(time)
        val data = Calendar.getInstance()
        val begin = Calendar.getInstance()
        data.time = date
        begin.time = dataDate
        val currentDays = data.get(Calendar.DAY_OF_YEAR)
        val dataDays = begin.get(Calendar.DAY_OF_YEAR)
        return if(data.get(Calendar.YEAR) == begin.get(Calendar.YEAR)){
            abs(currentDays - dataDays)
        }else{
            365
        }
    }

    fun differentDays(currentDate: Date,date: Date): Int{
        val data = Calendar.getInstance()
        val begin = Calendar.getInstance()
        data.time = date
        begin.time = currentDate
        val lastDays = data.get(Calendar.DAY_OF_YEAR)
        val currentDays = begin.get(Calendar.DAY_OF_YEAR)
        return if(data.get(Calendar.YEAR) == begin.get(Calendar.YEAR)){
            abs(currentDays - lastDays)
        }else{
            365
        }
    }
}
