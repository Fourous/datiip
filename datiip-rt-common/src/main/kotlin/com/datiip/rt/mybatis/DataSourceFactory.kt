/*******************************************************************************
 * Copyright (c) 2020. DATIIP. All rights reserved.
 ******************************************************************************/

package com.datiip.rt.mybatis

import com.alibaba.druid.pool.DruidDataSourceFactory
import com.datiip.rt.common.config.ApplicationConfig
import com.datiip.rt.common.config.ApplicationConfig.modelDataSourceConfig
import org.apache.commons.lang3.exception.ExceptionUtils
import org.apache.ibatis.annotations.Mapper
import org.apache.ibatis.builder.xml.XMLMapperBuilder
import org.apache.ibatis.mapping.Environment
import org.apache.ibatis.session.Configuration
import org.apache.ibatis.session.SqlSession
import org.apache.ibatis.session.SqlSessionFactoryBuilder
import org.apache.ibatis.transaction.jdbc.JdbcTransactionFactory
import org.slf4j.LoggerFactory
import java.io.File
import java.util.jar.JarFile
import java.util.zip.ZipEntry

/**
 * druid数据源工厂
 *
 * created by Xiao Zeng on 2020/5/8
 */
object DataSourceFactory {

    private val logger = LoggerFactory.getLogger(DataSourceFactory::class.java)

    /**
     * 事务工厂
     */
    private val transactionFactory = JdbcTransactionFactory()

    /**
     * dataSource environment
     */
    private val environment = Environment("environment", transactionFactory, DruidDataSourceFactory.createDataSource(modelDataSourceConfig))

    /**
     * jdbc配置与mybatis mapper、xml注册
     */
    private val configuration = Configuration(environment).apply {
        try {
            // 扫描指定包下面的class文件
            AnnotationScanner.scan(ApplicationConfig.mapperInterfacePackage)
                // 过滤出所有的mapper接口(具有Mapper注解的接口)
                .filter { it.clazz.isInterface && it.clazz.isAnnotationPresent(Mapper::class.java) }
                .forEach {
                    // 提取类名，在指定目录下读取同名的mapper文件
                    val xmlResource: String = it.clazz.name.substring(it.clazz.name.lastIndexOf(".") + 1) + ".xml"
                    val resourceAsStream = if (it.inJar) {
                        // 如果class存在于jar文件中，那mapper应该也在同一个jar文件中，需要从jar文件中去读取mapper文件
                        val jarFile = JarFile(it.jarPath)
                        jarFile.getInputStream(ZipEntry(ApplicationConfig.mapperXmlPackage + "/" + xmlResource))
                    } else {
                        // 不在jar文件中，name直接读取即可
                        Thread.currentThread().contextClassLoader.getResourceAsStream(ApplicationConfig.mapperXmlPackage + File.separator + xmlResource)
                    }
                    // 注册mapper文件，Mapper接口，使之相关联
                    XMLMapperBuilder(resourceAsStream, this, "namespace:" + it.clazz.name, this.sqlFragments, it.clazz.name).parse()
                }
        } catch (e: Exception) {
            logger.error(ExceptionUtils.getStackTrace(e))
        }
    }

    /**
     * 通过dataSource获取session factory
     */
    private val sqlSessionFactory = SqlSessionFactoryBuilder().build(configuration)

    /**
     * 根据数据源获取数据库连接，默认提交事务
     */
    fun openSession(): SqlSession {
        return openSession(true)
    }

    /**
     * 根据数据源获取数据库连接
     *
     * @param autoCommit 是否自动提交事务
     */
    fun openSession(autoCommit: Boolean): SqlSession {
        return sqlSessionFactory.openSession(autoCommit)
    }
}
