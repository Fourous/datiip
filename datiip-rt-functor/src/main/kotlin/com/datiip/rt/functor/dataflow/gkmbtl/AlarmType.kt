package com.datiip.rt.functor.dataflow.gkmbtl

/**
 * created by YuKang Hu on 2020/8/6
 */
enum class AlarmType(val alarmType: String, val desc: String) {

    //预警类型：
    //0：首次来沪，1：敏感归属地，2：使用涉恐app，
    //3：违法犯罪人员 4：十二局重点库人员 5：媒体记者 6：在控对象,7:进入离开，8：在控制目标与区域通联，
    // 9：在控制目标失联， 10：新增动态预警目标


    ImsiFisrtAppear("0", "首次来沪"),
    SensitiveHomeArea("1", "敏感归属地"),
    UsedHorribleApp("2", "使用涉恐app"),
    Criminal("3", "违法犯罪人员"),
    CriticalPerson("4", "十二局重点库人员"),
    MediaReporter("5", "媒体记者"),
    TargetMonitored("6", "在控对象"),
    AreaInOut("7", "进入离开"),
    AreaContact("8", "在控制目标与区域通联"),
    LostContact("9", "在控制目标失联"),
    NewDynamicMember("10", "新增动态预警目标"),
    CoreAreaTargetContact("11", "核心区管控目标与任意人通信"),
    TargetContact("12", "管控目标相互通信"),
    CoreAreaContactTarget("13", "核心区缓冲区内任意人与管控目标相互通信"),
    GroupTargetContact("14", "管控目标人群内相互通信"),
    ContactWithSpecailGroup("15", "管控目标与特殊人群通信"),
    ContactBetweenGroups("16", "特定人群与特定人群通信"),
    AreaTargetContactForCq("999", "管控目标与本市人群通联"),//Todo: 目标分为外地号码与重庆号码。目标为重庆号码在重庆与重庆区域号码通联->不预警 add by xuhao 20171101
    Unkown("", "未知预警类型");

}
