package com.datiip.rt.functor.dataflow.pickingmetric

import org.slf4j.Logger
import org.slf4j.LoggerFactory
import java.text.ParseException
import java.text.SimpleDateFormat
import java.util.*

/**
 * @ClassName TimeStr2Format
 * @Description
 * @Author huyukang
 * @Date 2021/10/25  14:32
 **/
object TimeStr2Format {
    private val logger: Logger = LoggerFactory.getLogger(TimeStr2Format::class.java)

    //timeString:  yyyyMMddHHmmss   to  yyyy-MM-dd HH:mm:ss
    fun transTime(timeString: String): String {
        if(timeString.isBlank()){
            return ""
        }
        val dateFormat = SimpleDateFormat("yyyy-MM-dd HH:mm:ss")
        val inputTimeStr = timeString.substring(0, 4) + "/" + timeString.substring(4, 6) + "/" + timeString.substring(6, 8) +
            " " + timeString.substring(8, 10) + ":" + timeString.substring(10, 12) + ":" + timeString.substring(12, 14)
        val inputTimeStamp = Date.parse(inputTimeStr)
        return dateFormat.format(Date(inputTimeStamp))
    }

    //timeString:  yyyy-MM-dd HH:mm:ss  + 1hour     to  yyyy-MM-dd HH:mm:ss
    fun transTimePLUS(timeString: String): String {
        if(timeString.isBlank()){
            return ""
        }
        val dateFormat = SimpleDateFormat("yyyy-MM-dd HH:mm:ss")
        val s = timeString.substring(0, 13) + ":00:00"
        val l = dateFormat.parse(s).time + 60 * 60 * 1000L

        return dateFormat.format(Date(l))
    }



    //timeString:  yyyyMMddHHmmss  + interval:  ms     to  yyyy-MM-dd HH:mm:ss
    fun transTimePLUS(timeString: String, interval: Long): String {
        val dateFormat = SimpleDateFormat("yyyy-MM-dd HH:mm:ss")
        val inputTimeStr = timeString.substring(0, 4) + "/" + timeString.substring(4, 6) + "/" + timeString.substring(6, 8) +
            " " + timeString.substring(8, 10) + ":" + timeString.substring(10, 12) + ":" + timeString.substring(12, 14)
        val inputTimeStamp = Date.parse(inputTimeStr)
        return dateFormat.format(Date(inputTimeStamp + interval))
    }

    //timeString:  yyyy-MM-dd HH:mm:ss   转为整点时间   yyyy-MM-dd HH:00:00
    fun transTime2Hour(timeString: String): String {
        if(timeString.isBlank()){
            return ""
        }
        return timeString.substring(0, 13) + ":00:00"
    }

    //timeString:  yyyy-MM-dd HH:mm:ss  timeDimention: 分钟  转为整点时间   yyyy-MM-dd HH:00:00
    fun transTimeByTimeDimentionBegin(timeString: String, timeDimention: String): String {
        if(timeString.isBlank()){
            return ""
        }
        when (timeDimention) {
            "60" -> {
                return timeString.substring(0, 13) + ":00:00"
            }
            "30" -> {
                val minute = timeString.substring(14, 16)
                return if(minute.toInt() >= 30){
                    timeString.substring(0, 13) + ":30:00"
                }else{
                    timeString.substring(0, 13) + ":00:00"
                }

            }
            "20" -> {
                val minute = timeString.substring(14, 16)
                val minute2Int = minute.toInt()
                return when {
                    minute2Int < 20 -> {
                        timeString.substring(0, 13) + ":00:00"
                    }
                    minute2Int in 20..39 -> {
                        timeString.substring(0, 13) + ":20:00"
                    }
                    else -> {
                        timeString.substring(0, 13) + ":40:00"
                    }
                }

            }
            "10" -> {
                return timeString.substring(0, 15) + "0:00"
            }
            "5" -> {
                val secondMinute = timeString.substring(15, 16)
                return if(secondMinute.toInt() >= 5){
                    timeString.substring(0, 15) + "5:00"
                }else{
                    timeString.substring(0, 15) + "0:00"
                }
            }
            else -> return timeString.substring(0, 13) + ":00:00"
        }
    }

    //timeString:  yyyy-MM-dd HH:mm:ss  + 1hour timeDimention: 分钟    to  yyyy-MM-dd HH:mm:ss
    fun transTimeByTimeDimentionEnd(timeString: String, timeDimention: String): String {
        if(timeString.isBlank()){
            return ""
        }
        val dateFormat = SimpleDateFormat("yyyy-MM-dd HH:mm:ss")
        val s = timeString.substring(0, 13) + ":00:00"
        val l = dateFormat.parse(s).time + 60 * 60 * 1000L

        val format = dateFormat.format(Date(l))
        when (timeDimention) {
            "60" -> {
                return format
            }
            "30" -> {
                val minute = timeString.substring(14, 16)
                return if(minute.toInt() >= 30){
                    format
                }else{
                    timeString.substring(0, 13) + ":30:00"
                }
            }
            "20" -> {
                val minute = timeString.substring(14, 16)
                val minute2Int = minute.toInt()
                return when {
                    minute2Int < 20 -> {
                        timeString.substring(0, 13) + ":20:00"
                    }
                    minute2Int in 20..39 -> {
                        timeString.substring(0, 13) + ":40:00"
                    }
                    else -> {
                        format
                    }
                }

            }
            "10" -> {
                val firstMinute = timeString.substring(14, 15)
                val first2Int = firstMinute.toInt()
                return if(first2Int == 5){
                    format
                }else{
                    val i = first2Int + 1
                    val substring = timeString.substring(0, 14)
                    "$substring$i"+"0:00"
                }
            }
            "5" -> {
                val firstMinute = timeString.substring(14, 15)
                val first2Int = firstMinute.toInt()
                val secondMinute = timeString.substring(15, 16)
                val second2Int = secondMinute.toInt()
                return when (first2Int) {
                    5 -> {
                        if(second2Int >=5){
                            format
                        }else{
                            timeString.substring(0, 15) + "5:00"
                        }
                    }
                    else -> {
                        if(second2Int >=5){
                            val i = first2Int + 1
                            val substring = timeString.substring(0, 14)
                            "$substring$i"+"0:00"
                        }else{
                            timeString.substring(0, 15) + "5:00"
                        }
                    }
                }
            }
            else -> return format
        }

    }

    ////timeString:  yyyyMMddHHmmss
    fun secondsFromStartHour(timeString: String): Int {
        val dateFormat = SimpleDateFormat("yyyyMMddHHmmss")
        if (timeString.isNotEmpty()) {
            return try {
                val date = dateFormat.parse(timeString)
                val startHour = date.time / 1000 / 3600 * 3600
                ((date.time / 1000) - (startHour / 1000)).toInt()
            } catch (e: ParseException) {
                logger.error("format time failed, $timeString", e)
                -1
            }
        }
        return -1
    }

    ////timeString:  yyyyMMddHHmmss
    fun timeMillisFromTimeStr(timeString: String): Long {
        val dateFormat = SimpleDateFormat("yyyyMMddHHmmss")
        if (timeString.isNotEmpty()) {
            return try {
                val date = dateFormat.parse(timeString)
                date.time
            } catch (e: ParseException) {
                logger.error("format time failed, $timeString", e)
                -1L
            }
        }
        return -1L
    }

    fun afterWindow(time: String): Boolean {
        val dateFormat = SimpleDateFormat("yyyy-MM-dd HH:mm:ss")
        try {
            val endDate = dateFormat.parse(time)
            return Date().after(endDate)
        } catch (e: ParseException) {
            logger.warn("Format time $time failed", e)
        }
        return true
    }

    fun equalTime(time: String): Boolean {
        val dateFormat = SimpleDateFormat("yyyy-MM-dd HH:mm:ss")
        try {
            val endDate = dateFormat.parse(time)
            return Date() == endDate
        } catch (e: ParseException) {
            logger.warn("Format time $time failed", e)
        }
        return false
    }

    fun getAfterOneHourTime(): Long{
        val dateFormat = SimpleDateFormat("yyyy-MM-dd HH:mm:ss")
        val format = dateFormat.format(Date())
        val transTimePLUS = transTimePLUS(format)
        return dateFormat.parse(transTimePLUS).time
    }

    fun getTimeStamp(time: String): Long{
        val dateFormat = SimpleDateFormat("yyyy-MM-dd HH:mm:ss")
        val date = dateFormat.parse(time)
        return date.time
    }

    //time:  yyyy-MM-dd HH:mm:ss       timeDimention: 分钟
    fun getTimeStamp(time: String, timeDimention: String): Long{
        val dateFormat = SimpleDateFormat("yyyy-MM-dd HH:mm:ss")
        val date = dateFormat.parse(time)
        val minuteToLong = timeDimention.toInt() * 60 * 1000L
        return date.time + minuteToLong
    }

    //当前时间转 Str
    fun getCurrentTimeStr() : String{
        val dateFormat = SimpleDateFormat("yyyy-MM-dd HH:mm:ss")
        return dateFormat.format(Date())
    }

    //long 转 Str
    fun getTimeStr(timeStamp: Long): String{
        val dateFormat = SimpleDateFormat("yyyy-MM-dd HH:mm:ss")
        return dateFormat.format(Date(timeStamp))
    }

}
