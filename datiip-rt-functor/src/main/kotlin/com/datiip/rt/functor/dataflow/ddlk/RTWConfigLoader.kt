package com.datiip.rt.functor.dataflow.ddlk

import java.util.HashMap

class RTWConfigLoader private constructor() {
    private val configMap: MutableMap<String, MutableMap<String?, String?>?>
    fun getRTWConfigByType(type: String?): MutableMap<String?, String?>? {
        return configMap.get(type)
    }

    fun getConfigValue(type: String?, key: String): String? {
        val map: MutableMap<String?, String?>? = configMap.get(type)
        return map?.get(key)
    }

    fun updateConfigValue(type: String, key: String?, value: String?) {
        val map = configMap.computeIfAbsent(type) { k: String? -> HashMap() }
        map!![key] = value
    }

    val allRTWConfig: Map<String, MutableMap<String?, String?>?>
        get() = configMap

    fun getRTWConfigByTypeAndKey(type: String?, key: String?): String? {
        return if (!configMap.containsKey(type)) {
            null
        } else configMap[type]!![key]
    }

    companion object {
        @Volatile
        var instance: RTWConfigLoader? = null
            get() {
                if (field == null) {
                    synchronized(RTWConfigLoader::class.java) {
                        if (field == null) {
                            field = RTWConfigLoader()
                        }
                    }
                }
                return field
            }
            private set

    }

    init {
        val rtwConfigs: List<RTWConfig>? = ConfigDao.instance?.findAllRTWConfig()
        configMap = HashMap()
        if (rtwConfigs != null) {
            for (rtwConfig in rtwConfigs) {
                val keyValue = configMap.computeIfAbsent(rtwConfig.type.toString()) { key: String? -> HashMap() }
                keyValue!![rtwConfig.key] = rtwConfig.value
            }
        }
    }
}
