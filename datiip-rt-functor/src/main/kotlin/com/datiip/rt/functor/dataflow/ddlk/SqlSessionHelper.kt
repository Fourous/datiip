package com.datiip.rt.functor.dataflow.ddlk

import org.apache.ibatis.session.ResultHandler
import org.apache.ibatis.session.RowBounds

object SqlSessionHelper {
    fun <T> selectOne(statement: String?): T? {
        SessionFactory.instance?.sqlSession.use({ session -> return session?.selectOne(statement) })
    }

    fun <T> selectOne(statement: String?, parameter: Any?): T? {
        SessionFactory.instance?.sqlSession.use({ session -> return session?.selectOne(statement, parameter) })
    }

    fun <E> selectList(statement: String?): MutableList<E>? {
        SessionFactory.instance?.sqlSession.use({ session -> return session?.selectList(statement) })
    }

    fun <E> selectList(statement: String?, parameter: Any?): MutableList<E>? {
        SessionFactory.instance?.sqlSession.use({ session -> return session?.selectList(statement, parameter) })
    }

    fun <E> selectList(statement: String?, parameter: Any?, rowBounds: RowBounds?): MutableList<E>? {
        SessionFactory.instance?.sqlSession.use({ session -> return session?.selectList(statement, parameter, rowBounds) })
    }

    fun <K, V> selectMap(statement: String?, mapKey: String?): MutableMap<K, V>? {
        SessionFactory.instance?.sqlSession.use({ session -> return session?.selectMap(statement, mapKey) })
    }

    fun <K, V> selectMap(statement: String?, parameter: Any?, mapKey: String?): MutableMap<K, V>? {
        SessionFactory.instance?.sqlSession.use({ session -> return session?.selectMap(statement, parameter, mapKey) })
    }

    fun <K, V> selectMap(statement: String?, parameter: Any?, mapKey: String?, rowBounds: RowBounds?): MutableMap<K, V>? {
        SessionFactory.instance?.sqlSession.use({ session -> return session?.selectMap(statement, parameter, mapKey, rowBounds) })
    }

    fun <T> select(statement: String?, parameter: Any?, resultHandler: ResultHandler<T>?) {
        SessionFactory.instance?.sqlSession.use { session -> session?.select(statement, parameter, resultHandler) }
    }

    fun <T> select(statement: String?, resultHandler: ResultHandler<T>?) {
        SessionFactory.instance?.sqlSession.use({ session -> session?.select(statement, resultHandler) })
    }

    fun select(statement: String?, parameter: Any?, rowBounds: RowBounds?, resultHandler: ResultHandler<*>?) {
        SessionFactory.instance?.sqlSession.use({ session -> session?.select(statement, parameter, rowBounds, resultHandler) })
    }

    fun insert(statement: String?, parameter: Any?): Int? {
        SessionFactory.instance?.sqlSession.use({ session -> return session?.insert(statement, parameter) })
    }
}
