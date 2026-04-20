package com.datiip.rt.functor.dataflow.esmetric.dwfront

/**
 * @ClassName DWMetricId
 * @Description
 * @Author huyukang
 * @Date 2021/8/17  15:22
 **/
enum class DWMetricId(val id: String, val desc: String) {

    DataDelay("dw.cj.pktdelay","数据延时"),
    InputFlow("dw.cj.influx","输入流量"),
    SessionCorrelationErr("dw.jx.sesserr","会话关联错误率"),
    ESPLost("dw.jx.esplost","ESP丢包率"),
    WaitSendFileNum("dw.jx.recwaitcnt","待发送的文件数"),
    WaitParseFileNum("dw.jx.pcapwaitcnt","等待解析的文件数"),
    CDRCnt("dw.hc.cdrcnt","CDR话单数"),
    SMSCnt("dw.hc.smscnt","SMS话单数"),
    EVTCnt("dw.hc.evtcnt","EVT话单数"),
    EventAreaRate("dw.hc.curarearate","事件发生地比例"),
    LonLatRate("dw.hc.locrate","经纬度比例"),
    MSCPc("dw.jx.mscpc","MSC Server 信令点码")
}
