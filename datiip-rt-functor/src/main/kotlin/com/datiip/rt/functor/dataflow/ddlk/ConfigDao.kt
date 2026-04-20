package com.datiip.rt.functor.dataflow.ddlk

import org.apache.commons.math3.stat.descriptive.summary.Product
import java.util.HashMap
import java.util.stream.Collectors

class ConfigDao private constructor() {
    fun findVehiclResultInfoByTasktype(tasktype: String?): ResultVO? {
        return SqlSessionHelper.selectOne("findCarinfoByTaskType", tasktype)
    }

    fun findAllRTWConfig(): List<RTWConfig>? {
        return SqlSessionHelper.selectList("findAllRTWConfig")
    }

    fun findAllAccountFields(): List<AccountField>? {
        return SqlSessionHelper.selectList("findAllAccountFields")
    }

    fun findAllJobConfigs(): List<JobConfigVo>? {
        return SqlSessionHelper.selectList("findJobConfigs")
    }

    fun findTopicsBySource(vararg topic: String?): List<String>? {
        return SqlSessionHelper.selectList("findTopicsBySource", topic)
    }

    val allTopicMapping: List<Any>?
        get() = SqlSessionHelper.selectList("selectAllTopicMapping")

    val allResultMapping: List<Any>?
        get() = SqlSessionHelper.selectList("selectAllResultMapping")

    fun getRTWConfigByType(type: String?): List<RTWConfig>? {
        return SqlSessionHelper.selectList("selectRTWConfigByType", type)
    }

    fun getRTWConfigMapByType(type: String?): Map<String, String> {
        val rtwConfigs: List<RTWConfig>? = SqlSessionHelper.selectList("selectRTWConfigByType", type)
        return rtwConfigs!!.stream().collect(Collectors.toMap<RTWConfig, String, String>(RTWConfig::key, RTWConfig::value))
    }

    val allResultDbRTWConfig: List<RTWConfig>?
        get() = SqlSessionHelper.selectList("selectAllResultDbRTWConfig")

    val allIceRTWConfig: List<RTWConfig>?
        get() = SqlSessionHelper.selectList("selectAllIceRTWConfig")

    fun getRTWConfigByType(type: String, key: String): RTWConfig? {
        val map: MutableMap<String, String> = HashMap()
        map["type"] = type
        map["key"] = key
        val list: List<RTWConfig>? = SqlSessionHelper.selectList("selectRTWConfigByTypeKey", map)
        return if (list != null && list.size > 0) {
            list[0]
        } else null
    }

    val allFieldConfig: List<Any>?
        get() = SqlSessionHelper.selectList("selectAllFieldConfig")

    fun insertFieldConfig(source: String, tbname: String, srcFields: String): Int {
        val param: MutableMap<String, String> = HashMap()
        param["source"] = source
        param["tbname"] = tbname
        param["srcFields"] = srcFields
        return SqlSessionHelper.insert("insertFieldConfig", param)!!
    }

    val allFieldMapping: List<Any>?
        get() = SqlSessionHelper.selectList("selectAllFieldMapping")

    fun findAllProducts(): List<Product>? {
        return SqlSessionHelper.selectList("selectAllProducts")
    }

    companion object {
        @Volatile
        private var dao: ConfigDao? = null

        val instance: ConfigDao?
            get() {
                if (dao == null) {
                    synchronized(ConfigDao::class.java) {
                        if (dao == null) {
                            dao = ConfigDao()
                        }
                    }
                }
                return dao
            }
    }
}
