package com.datiip.rt.functor.dataflow.ddlk

object RTWConstants {
    //中间结果话单分割符
    const val RTW_RESULT_SEPERATOR = "|++|"
    const val RTW_GEOHASH_RESULT_SEP = "|--|"
    const val RTW_RESULT_SEPERATOR_REG = "\\|\\+\\+\\|"
    const val RTW_GEOHASH_RESULT_REG = "\\|\\-\\-\\|"
    const val TARGET_TYPE_SEP = "@"
    const val SEPERATOR_REG = "\\$##\\$"
    const val SEPERATOR = "$##$"

    //全网人数统计中，拼接话单字段
    const val EVERYONRLOC_SEPERATOR = ","

    //中间结果话单列表
    const val TOPIC_RTW_GATHER_STATS = "RTW_GATHER_STATS"

    //TODO TOPIC_RTW_ALARM_RULE_RESULT 这个是组合预警新数据格式入的表
    const val TOPIC_RTW_ALARM_RULE_RESULT = "RTW_TB_ALARM_RULE_RESULT"
    const val TOPIC_RTW_WARNINGRESULT = "RTW_TB_WARNINGRESULT"

    //PS4G换单前缀
    const val PS4GPREFIX = "PS_4G_TB_"

    //  专题 20170619
    const val ZTPREFIX = "FT_"
    const val DYNAMICMEMBERRULE_LABEL = "labeldynamic"
    const val dynamicMemberLabelsSeperator = ","
    const val CALLTYPE_SEND_SMS = "49"
    const val CALLTYPE_RECEIVE_SMS = "50" //接收短信
    const val CALLTYPE_BQF = "64" //不区分
    const val CDR_CALLTYPE_CALL = "65"
    const val CDR_CALLTYPE_BECALL = "66"
    const val RTW_PROVINCECODE = "RTW_PROVINCECODE"
    const val RTW_CITYCODE = "RTW_CITYCODE"
    const val CALLTYPE_ZJ = "92" //主叫类型
    const val CALLTYPE_BJ = "66" //被叫类型
    const val CGI_NUM = 5 //布控目标基站变化的数量临界值，不超过5则静默，否则为有主动行为
    const val CGI_SEPRATOR = "##" //布控目标不同基站信息在redis中的分隔符
    const val CGI_INCACHE_MAX_LENGTH = 150 //布控目标不同基站信息存放到缓存的最大字符串长度
    const val DYNAMICMEMBERRULE_HOMEAREA = "homeareamembers"
    const val DYNAMICMEMBERRULE_IGNORE = "ignoremembers"
    const val dynamicMemberHomeareaSeperator = ","
    const val RULENAME_RELATEAREA = "relateareamembers" //对端号码敏感归属地

    //区域计算类型，0为边界，1为基站模式
    const val AREACALCTYPE = "1"

    // added by z at 20170228 持续活动达到预警
    const val ACTION_ARRIVE_OVERTIME = "arriveovertime"
    const val ACTION_LEAVE = "leave"
    const val AREATYPE_AREA = "area"
    const val AREATYPE_CITY = "city"
    const val AREATYPE_PROVINCE = "province"
    const val AREATYPE_DISTRICT = "district"
    const val AREATYPE_DESTINATION = "destination"
    const val AREATYPE_JURISDICTION = "jurisdiction"
    const val AREATYPE_ABNORMAL = "abnormal"

    //实时流平台本地调试结果库
    const val HOST_LOCAL = "local"
    const val HOST_QYGK = "qygk"
    const val HOST_IIS = "iis"
    const val HOST_PIS = "pis"
    const val HOST_IIC = "iic"
    const val HOST_IMG = "img"
    const val HOST_WCCP = "wccp"
    const val HOST_LOG = "rtwlog"
    const val HOST_PCS136 = "pcs136"
    const val HOST_NFDP = "nfdp"
    const val RTW_ZJQZ_COUNTER = "zjqz"

    //自定义预警匹配类型
    const val ZDY_IN = "In"
    const val ZDY_NOTIN = "NOTIN"
    const val ZDY_STARTWITH = "STARTWITH"
    const val ZDY_ENDWITH = "ENDWITH"
    const val ZDY_CONTAIN = "CONTAIN"

    /**
     * 预警Ice服务中content参数常量
     */
    const val FUNCTION_NAME = "realTimeWarnning"

    object LATEST_LOCATION {
        const val SECOND_CACHE_SYNC_BATCH_SIZE = 100
        const val SECOND_CACHE_SYNC_INTERVAL_S: Long = 60
        const val CACHE_MSISDN_KEY = "RTW"
        const val CACHE_IMSI_KEY = "RTWIMSI"
        const val KV_PREFIX = "K101"
        const val KV_TYPE = "redis-partition"
        const val KV_VEHICLE = "K1019"
        const val BLACK_CAR = "UNLICENSED"
        const val FAKEID_CAR = "FAKE"
        const val ALL_KIND = "ALL"
        const val CUSTOMID_CAR = "FAKE_ILLEGAL"
        const val NEW_ENERGY = "NEW_ENERGY"
        const val STOLEN_CAR = "STEAL_ROB"
        const val SENSITIVE_CAR = "SENSIBILITY"
        const val TAXI_CAR = "TAXI"
        const val NETDATE_TAXI_CAR = "NETDATE_TAXI"
        const val SANITARY_CAR = "SANITAION"
        const val SENSITIVE_FLAG = "新"
        const val BLACK_CAR_KEY = "dwd_sj_aj_eschcxx_df"
        const val CUSTOM_CAR_KEY = "dwd_wp_jdc_tpc_df"
        const val STOLEN_CAR_KEY = "dwd_wp_jdc_bdq_df"
        const val OTHER_TYPE = "OTHER"
        const val FAKER_CAR_KEY = "base_jjlhy_bas_vehfake_df"
        const val SHANGHAI_LOCAL_ABBREVIATION = "沪"
    }
}
