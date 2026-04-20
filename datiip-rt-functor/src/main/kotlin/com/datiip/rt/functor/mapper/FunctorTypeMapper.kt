/*******************************************************************************
 * Copyright (c) 2020. DATIIP. All rights reserved.
 ******************************************************************************/

package com.datiip.rt.functor.mapper

import com.datiip.rt.functor.entity.FunctorTypeEntity
import org.apache.ibatis.annotations.Mapper

/**
 * tb_functor_type数据库操作
 *
 * created by Xiao Zeng on 2020/5/8
 */
@Mapper
interface FunctorTypeMapper {
    /**
     * 新增一种算子类型
     *
     * @param functorType 算子类型信息
     */
    fun insert(functorType: FunctorTypeEntity)

    /**
     * 新增或者更新一种算子类型信息
     *
     * @param functorType 算子类型信息
     */
    fun insertOrUpdate(functorType: FunctorTypeEntity)

    /**
     * 获取所有的算子类型信息
     */
    fun getAll(): List<FunctorTypeEntity>

    /**
     * 更新算子类型信息
     *
     * @param functorType 算子类型信息
     */
    fun update(functorType: FunctorTypeEntity)

    /**
     * 通过算子类型名称获取算子类型信息
     *
     * @param functorName 算子类型名称
     */
    fun get(functorName: String): FunctorTypeEntity

    /**
     * 删除一条算子信息
     *
     * @param functorName 算子类型名称
     */
    fun delete(functorName: String)
}
