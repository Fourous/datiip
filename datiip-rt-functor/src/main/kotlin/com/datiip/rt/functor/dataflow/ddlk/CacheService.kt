package com.datiip.rt.functor.dataflow.ddlk

/**
 * created by YuKang Hu on 2020/7/22
 */
/**
 * 缓存操作接口
 */
interface CacheService<T> {
    fun hGet(key: String?, hKey: String?): T
    fun hmGet(key: String?, vararg hKeys: String?): List<T>?
    fun hGetAll(key: String?): Map<String?, T>?
    fun hSet(key: String?, hKey: String?, hValue: T): Boolean
    fun hmSet(key: String?, map: Map<String?, T>?): Boolean
    fun hKeys(key: String?): Set<String?>?
    fun hDel(key: String?, vararg hKeys: String?): Boolean
    fun hLen(key: String?): Long
    fun delete(vararg keys: String?): Boolean
    fun keys(): Set<String?>?
    fun iterator(key: String?): Iterator<Map<String?, T>?>?
    fun hasSecondCache(): Boolean
    fun secondCacheService(): CacheService<T>?

    @Throws(Exception::class)
    fun closeCache()
}
