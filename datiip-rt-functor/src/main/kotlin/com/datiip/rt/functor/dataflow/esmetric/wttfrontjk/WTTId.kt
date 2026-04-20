package com.datiip.rt.functor.dataflow.esmetric.wttfrontjk

/**
 * @ClassName WTTId
 * @Description
 * @Author huyukang
 * @Date 2021/8/3  14:15
 **/
enum class WTTId(val id: String, val desc: String) {
    //状态值 0:正常 1:失败

    IMSX2ReportInterfaceState("wtt_4g_ims.rpsi.x2imsstate", "x2报告接口状态"),
    LTEX2ReportInterfaceState("wtt_4g_lte.rpsl.x2epcstate", "x2报告接口状态"),
    IMSX2ReportCount("wtt_4g_ims.rpsi.x2msgcount", "x2报告数量"),
    LTEX2ReportCount("wtt_4g_lte.rpsl.x2msgcount", "x2报告数量"),
    X3DataCount("wtt_4g_ims.cbsis.x3msgcount", "x3数据数量"),
    X3VoiceCount("wtt_4g_ims.cbsis.x3voxcount", "x3语音数量"),
    X3VoiceInterfaceState("wtt_4g_ims.cbsis.x3voxstate", "x3语音接口状态"),
    X3VoiceFileCount("wtt_4g_ims.crs.x3voxfilecount", "x3语音文件数量")
}
