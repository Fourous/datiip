package com.datiip.rt.functor.dataflow.esmetric

/**
 * @ClassName AlarmLevel
 * @Description
 * @Author huyukang
 * @Date 2021/8/3  15:41
 **/
enum class AlarmLevel(val desc: String) {
    GeneralAlarm("一般告警"),
    CriticalAlarm("严重告警"),
    FatalAlarm("致命告警")
}
