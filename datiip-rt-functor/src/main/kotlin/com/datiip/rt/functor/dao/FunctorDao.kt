/*******************************************************************************
 * Copyright (c) 2020. DATIIP. All rights reserved.
 ******************************************************************************/

package com.datiip.rt.functor.dao

import com.datiip.rt.functor.FunctorFactory
import com.datiip.rt.functor.entity.FunctorEntity
import com.datiip.rt.functor.mapper.FunctorMapper
import com.datiip.rt.mybatis.DataSourceFactory
import org.slf4j.LoggerFactory

/**
 * tb_functor数据库操作
 */
object FunctorDao {

    val logger = LoggerFactory.getLogger(FunctorDao::class.java)

    /**
     * 新增一条functor信息
     *
     * @param functor 算子信息
     */
    fun insert(functor: FunctorEntity) {
        DataSourceFactory.openSession().use {
            val functorMapper = it.getMapper(FunctorMapper::class.java)
            functorMapper.insert(functor)
        }
    }

    /**
     * 新增或者更新一条functor信息
     *
     * @param functor 算子信息
     */
    fun insertOrUpdate(functor: FunctorEntity) {
        DataSourceFactory.openSession().use {
            val functorMapper = it.getMapper(FunctorMapper::class.java)
            functorMapper.insertOrUpdate(functor)
        }
    }

    /**
     * 获取functor列表
     */
    fun getAll(): List<FunctorEntity> {
        DataSourceFactory.openSession().use {
            val functorMapper = it.getMapper(FunctorMapper::class.java)
            return functorMapper.getAll()
        }
    }

    /**
     * 根据eng_name、type联合主键进行唯一查询
     *
     * @param engName 算子名称，eng_name
     * @param type 算子类型
     */
    fun getByNameAndType(engName: String, type: String): FunctorEntity? {
        logger.info("getByNameAndType name=$engName, type=$type")
        DataSourceFactory.openSession().use {
            val functorMapper = it.getMapper(FunctorMapper::class.java)
            val functorEntity = FunctorEntity().apply {
                this.engName = engName
                this.type = type
            }
            return functorMapper.getByNameAndType(functorEntity)
        }
    }

    /**
     * 根据算子类型查询算子列表
     *
     * @param type 算子类型
     */
    fun getFunctorsByType(type: String): List<FunctorEntity> {
        DataSourceFactory.openSession().use {
            val functorMapper = it.getMapper(FunctorMapper::class.java)
            return functorMapper.getFunctorsByType(type)
        }
    }

    /**
     * 根据算子名称查询算子的scehma信息
     * ps：此处存在一些问题，算子是由eng_name和type唯一确定的，可能存在eng_name对应多个functor的情况
     * 可以选择添加默认类型，或者由外部传入算子类型。目前仅dataflow、scalar算子由schema信息，需要进行一些调整
     *
     * @param name 算子名称
     */
    fun getFunctorSchema(name: String): String {
        DataSourceFactory.openSession().use {
            val functorMapper = it.getMapper(FunctorMapper::class.java)
            return functorMapper.getFunctorSchema(name)
        }
    }

    /**
     * 根据算子名称列表查询算子列表
     * ps：此处存在一些问题，算子是由eng_name和type唯一确定的，可能存在eng_name对应多个functor的情况
     *
     * @param functorNames 算子名称列表
     */
    fun getListByNames(functorNames: List<String>): List<FunctorEntity> {
        DataSourceFactory.openSession().use {
            val functorMapper = it.getMapper(FunctorMapper::class.java)
            return functorMapper.getListByNames(functorNames)
        }
    }

    /**
     * 删除算子
     * ps：此处存在一些问题，算子是由eng_name和type唯一确定的，可能存在eng_name对应多个functor的情况
     *
     * @param engName 算子名称
     */
    fun delete(engName: String, type: String) {
        DataSourceFactory.openSession().use {
            val functorMapper = it.getMapper(FunctorMapper::class.java)
            val functorEntity = FunctorEntity().apply {
                this.engName = engName
                this.type = type
            }
            return functorMapper.delete(functorEntity)
        }
    }
}
