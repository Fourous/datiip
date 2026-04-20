/*******************************************************************************
 * Copyright (c) 2020. DATIIP. All rights reserved.
 ******************************************************************************/

package com.datiip.rt.functor.dao

import com.datiip.rt.functor.entity.FunctorTypeEntity
import com.datiip.rt.functor.mapper.FunctorTypeMapper
import com.datiip.rt.mybatis.DataSourceFactory

/**
 * tb_functor_type数据库操作
 * FunctorTypeDao主要用于FunctorDao的关联查询，其它地方很少用到
 */
object FunctorTypeDao {
    /**
     * 新增一种算子类型
     *
     * @param type 算子类型
     * @param chName 算子类型中文名称
     */
    fun insert(type: String, chName: String) {
        DataSourceFactory.openSession().use {
            val functorTypeMapper = it.getMapper(FunctorTypeMapper::class.java)
            val functorType = FunctorTypeEntity(type).apply {
                this.chName = chName
            }
            functorTypeMapper.insert(functorType)
        }
    }

    /**
     * 获取所有的算子类型
     */
    fun getAll(): List<FunctorTypeEntity> {
        DataSourceFactory.openSession().use {
            val functorTypeMapper = it.getMapper(FunctorTypeMapper::class.java)
            return functorTypeMapper.getAll()
        }
    }

    /**
     * 根据算子类型查询类型信息
     *
     * @param type 算子类型
     */
    fun get(type: String): FunctorTypeEntity? {
        DataSourceFactory.openSession().use {
            val functorTypeMapper = it.getMapper(FunctorTypeMapper::class.java)
            return functorTypeMapper.get(type)
        }
    }

    /**
     * 删除算子类型
     *
     * @param type 算子类型
     */
    fun delete(type: String) {
        DataSourceFactory.openSession().use {
            val functorTypeMapper = it.getMapper(FunctorTypeMapper::class.java)
            return functorTypeMapper.delete(type)
        }
    }

    /**
     * 更新算子类型信息
     *
     * @param type 算子类型
     * @param chName 算子类型中文名称
     */
    fun update(type: String, chName: String) {
        DataSourceFactory.openSession().use {
            val functorTypeMapper = it.getMapper(FunctorTypeMapper::class.java)
            val fieldType = FunctorTypeEntity(type).apply {
                this.chName = chName
            }
            functorTypeMapper.update(fieldType)
        }
    }
}
