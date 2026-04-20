package com.datiip.rt.functor.dataflow.ddlk

import com.datiip.rt.functor.dataflow.inoutljyj.CheckUtil.checkEmptyConfig

/**
 * created by YuKang Hu on 2020/7/21
 */
class GlobalConstants private constructor() {
    object SYSTEM {
        const val SYS_CONFIG_FILE_PATH = "rtw.properties"
        const val SYS_MYBATIS_CONFIG = "mybatis-config.xml"
        val SYS_PROVINCE: String = checkEmptyConfig(RTWConfigLoader.instance?.getConfigValue("global", RTWConstants.RTW_PROVINCECODE))
        val SYS_CITY: String? = RTWConfigLoader.instance?.getConfigValue("global", RTWConstants.RTW_CITYCODE)
    }

    object JOB {
        const val TOPIC_RTW_WARNINGRESULT = "RTW_TB_WARNINGRESULT"
        const val TARGET_TYPE_SEP = "@"
        const val KEY_OP_PARALLELISM = "parallelism"
        const val KEY_OP_VCORE = "vcore"
        const val KEY_OP_HEAP_MEMORY = "memory"

        //全网人最新位置KEY
        const val CACHE_MSISDN_KEY = "RTW"
        const val CACHE_IMSI_KEY = "RTWIMSI"
        const val CACHE_CAR_KEY = "RTWCAR"
    }

    object BLINK {
        const val MAX_PARALLELISM = 10240
        const val TARGET_PARALLELISM = 16
        const val KEY_CHECKPOINT_DIR = "blink.job.checkpoint.dir"
        const val KEY_STATE_BACKEND_CHECKPOINT_PATH = "state.backend.rocksdb.checkpointpath"
        const val KEY_STATE_BACKEND_TTL_MS = "state.backend.rocksdb.ttl.ms"
        const val STATE_BACKEND_TTL_MS = "86400000" //1 day
        const val CHECKPOINT_DIR_PREFIX = "hdfs://blink/blink_rest_server"
        const val POSTFIX_STATE_BACKEND_ROCK_DB = "/rocksdb_cp"
        const val POSTFIX_STATE_BACKEND_EXTERNAL = "/external_cp"
        const val CHECKPOINT_INTERVAL_MS: Long = 5000
        const val AUTO_WATERMARK_INTERVAL_MS: Long = 200
        const val JOB_RESTART_ATTEMPTS = 5000
        const val JOB_RESTART_DELAY_MS: Long = 10000
    }

    object CACHE {
        const val CACHE_KEY_SEPARATOR = "@"
        const val CACHE_CHARSET = "UTF-8"
        const val KEY_REDIS_CONFIG = "kv-redis-cluster"
        const val KEY_CACHE_PARTITIONS = "CACHE_PARTITIONS"
        const val KEY_SHARD_INFO = "SHARD_INFO"
        const val SCAN_BATCH_SIZE = 2000
        const val SECOND_CACHE_SYNC_BATCH_SIZE = 100
        const val SECOND_CACHE_SYNC_INTERVAL_S: Long = 120
        const val JEDIS_POOL_MAX_TOTAL_DEFAULT = 1000
        const val JEDIS_POOL_MAX_IDLE_DEFAULT = 10
        const val JEDIS_POOL_MIN_IDLE_DEFAULT = 10
        var secondCacheEnable = true
    }

    object SOURCE {
        const val RTW_SOURCE = "rtw_source"
        const val TARGET_SOURCE_SPLITER = "@@@"
        const val TARGET_SOURCE_CHARSET = "UTF-8"
        const val ROW_DATA_SPLITER = "\\|\\+\\+\\|"
        const val DEFAULT_SOURCE_CHARSET = "UTF-8"
        const val KEY_SOURCES = "sources"
        const val KEY_TOPICS = "topics"
        const val KEY_SOURCE_FACTOR = "sourceFactor"
        const val KEY_CAPTURE_TIME = "capturetime"
        const val SUBWARNING_RESULT_TOPIC = "rtw_subwarning_result"
        const val SUBWARNING_RESULT_TOPIC_TEST = "rtw_subwarning_result_test"
        const val RTW_RESULT_TOPIC = "rtw_result"
        const val RTW_GEOHASH_TOPIC = "rtw_geohash"
    }

    object DATAHUB {
        val END_POINT: String = checkEmptyConfig(RTWConfigLoader.instance?.getRTWConfigByTypeAndKey("datahub", "endPoint"))
        val ACCESS_ID: String = checkEmptyConfig(RTWConfigLoader.instance?.getRTWConfigByTypeAndKey("datahub", "accessId"))
        val ACCESS_KEY: String = checkEmptyConfig(RTWConfigLoader.instance?.getRTWConfigByTypeAndKey("datahub", "accessKey"))
        val PROJECT_NAME: String = checkEmptyConfig(RTWConfigLoader.instance?.getRTWConfigByTypeAndKey("datahub", "projectName"))
        const val READ_BATCH_SIZE = 2000
        const val OPTIONAL_WRITE_BATCH_TIMEOUT_MS: Long = 1000
        val DWD_ACCESS_ID: String = checkEmptyConfig(RTWConfigLoader.instance?.getRTWConfigByTypeAndKey("dwd", "accessId"))
        val DWD_ACCESS_KEY: String = checkEmptyConfig(RTWConfigLoader.instance?.getRTWConfigByTypeAndKey("dwd", "accessKey"))
        val DWD_PROJECT_NAME: String = checkEmptyConfig(RTWConfigLoader.instance?.getRTWConfigByTypeAndKey("dwd", "projectName"))
    }
}
