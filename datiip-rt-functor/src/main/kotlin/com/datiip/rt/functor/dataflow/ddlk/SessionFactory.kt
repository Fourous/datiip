package com.datiip.rt.functor.dataflow.ddlk

import org.apache.ibatis.io.Resources
import org.apache.ibatis.session.SqlSession
import org.apache.ibatis.session.SqlSessionFactory
import org.apache.ibatis.session.SqlSessionFactoryBuilder

class SessionFactory private constructor() {
    private var sessionFactory: SqlSessionFactory? = null
    val sqlSession: SqlSession = sessionFactory!!.openSession(true)

    val sqlSessionTrans: SqlSession = sessionFactory!!.openSession(false)

    companion object {
        @Volatile
        private var factory: SessionFactory? = null

        val instance: SessionFactory?
            get() {
                if (factory == null) {
                    synchronized(SessionFactory::class.java) {
                        if (factory == null) {
                            factory = SessionFactory()
                        }
                    }
                }
                return factory
            }
    }

    init {
        sessionFactory = try {
            val `is` = Resources.getResourceAsStream(GlobalConstants.SYSTEM.SYS_MYBATIS_CONFIG)
            SqlSessionFactoryBuilder().build(`is`)
        } catch (e: Exception) {
            throw RuntimeException("mybatis初始化异常", e)
        }
    }
}

