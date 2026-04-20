package com.datiip.rt.core.entrypoint

import org.apache.hadoop.yarn.api.records.ApplicationId
import java.text.ParseException
import java.text.SimpleDateFormat
import java.util.*

/**
 * @ClassName ClusterUtil
 * @Description
 * @Author huyukang
 * @Date 2021/7/1  10:31
 **/
object ClusterUtil {

    fun getApplicationIdFromString(appIdStr: String): ApplicationId {
        return if (!appIdStr.startsWith("application_")) {
            throw IllegalArgumentException("Invalid ApplicationId prefix: $appIdStr. The valid ApplicationId should start with prefix application")
        } else {
            try {
                val pos1 = "application_".length - 1
                val pos2 = appIdStr.indexOf(95.toChar(), pos1 + 1)
                if (pos2 < 0) {
                    throw IllegalArgumentException("Invalid ApplicationId: $appIdStr")
                } else {
                    val rmId = appIdStr.substring(pos1 + 1, pos2).toLong()
                    val appId = appIdStr.substring(pos2 + 1).toInt()
                    ApplicationId.newInstance(rmId, appId)
                }
            } catch (var7: NumberFormatException) {
                throw IllegalArgumentException("Invalid ApplicationId: $appIdStr", var7)
            }
        }
    }

    //获取指定时间(HH:mm:ss)的毫秒数
    fun getTimeMillis(time: String): Long {
        try {
            val dateFormat = SimpleDateFormat("yyyy-MM-dd HH:mm:ss")
            val dayFormat = SimpleDateFormat("yyyy-MM-dd")
            val curDate = dateFormat.parse(dayFormat.format(Date()) + " " + time)
            return curDate.time
        } catch (e: ParseException) {
            e.printStackTrace()
        }
        return 0
    }

}
