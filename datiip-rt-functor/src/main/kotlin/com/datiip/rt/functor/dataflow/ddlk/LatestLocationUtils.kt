package com.datiip.rt.functor.dataflow.ddlk

import com.datiip.rt.functor.dataflow.ddlk.RTWConstants.LATEST_LOCATION.CACHE_IMSI_KEY
import com.datiip.rt.functor.dataflow.ddlk.RTWConstants.LATEST_LOCATION.CACHE_MSISDN_KEY
import com.datiip.rt.functor.dataflow.ddlk.RTWConstants.LATEST_LOCATION.KV_TYPE
import org.apache.commons.lang3.StringUtils
import org.apache.commons.lang3.math.NumberUtils

class LatestLocationUtils private constructor() {
    private val msisdnCache: CacheService<TelLocation>?
    private val imsiCache: CacheService<String>?
    fun getLocation(msisdn: String?): TelLocation? {
        return msisdnCache?.hGet(CACHE_MSISDN_KEY, msisdn)
    }

    fun getLocationByImsi(imsi: String?): TelLocation? {
        val msisdn: String? = imsiCache?.hGet(CACHE_IMSI_KEY, imsi)
        return if (StringUtils.isEmpty(msisdn)) {
            null
        } else msisdnCache?.hGet(CACHE_MSISDN_KEY, msisdn)
    }

    companion object {
        @Volatile
        var instance: LatestLocationUtils? = null
            get() {
                if (field == null) {
                    synchronized(LatestLocationUtils::class.java) {
                        if (field == null) {
                            field = LatestLocationUtils()
                        }
                    }
                }
                return field
            }
            private set

    }

    init {
        var partitions = 0
        partitions = NumberUtils.toInt(ConfigDao.instance?.getRTWConfigMapByType(KV_TYPE)?.get("latestlocation"))
        if (partitions < 1) {
            partitions = 1
        }
//        msisdnCache = CacheFactory.createHeapRedisWithShardCache(KV_PREFIX, TelLocation::class.java, partitions, SECOND_CACHE_SYNC_INTERVAL_S, SECOND_CACHE_SYNC_BATCH_SIZE)
//        imsiCache = CacheFactory.createHeapRedisWithShardCache(KV_PREFIX, String::class.java, partitions, SECOND_CACHE_SYNC_INTERVAL_S, SECOND_CACHE_SYNC_BATCH_SIZE)
        msisdnCache = null
        imsiCache = null
    }
}
