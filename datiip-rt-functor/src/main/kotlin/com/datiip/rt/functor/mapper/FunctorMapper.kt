/*******************************************************************************
 * Copyright (c) 2020. DATIIP. All rights reserved.
 ******************************************************************************/

package com.datiip.rt.functor.mapper

import com.datiip.rt.functor.entity.FunctorEntity
import org.apache.ibatis.annotations.Mapper

/**
 * tb_functor mapper映射
 *
 * created by Xiao Zeng on 2020/5/8
 */
@Mapper
interface FunctorMapper {
    /**
     * 注册新的算子
     *
     * @param functor 算子信息
     */
    fun insert(functor: FunctorEntity)

    /**
     * 注册新的算子，如果存在则更新
     *
     * @param functor 算子信息
     */
    fun insertOrUpdate(functor: FunctorEntity)

    /**
     * 获取可用的算子列表
     *
     */
    fun getAll(): List<FunctorEntity>

    /**
     * 更新算子信息
     *
     * @param functor 算子信息
     */
    fun update(functor: FunctorEntity)

    /**
     * 通过eng_name、type查询算子信息
     */
    fun getByNameAndType(functor: FunctorEntity): FunctorEntity

    /**
     * 根据eng_name查询算子信息列表
     * ps：此处存在一些问题，算子是由eng_name和type唯一确定的，可能存在eng_name对应多个functor的情况
     * 可以选择添加默认类型，或者由外部传入算子类型。目前仅dataflow、scalar算子由schema信息，需要进行一些调整
     *
     * @param functorNames 算子名称列表
     */
    fun getListByNames(functorNames: List<String>): List<FunctorEntity>

    /**
     * 删除算子
     * ps：此处存在一些问题，算子是由eng_name和type唯一确定的，可能存在eng_name对应多个functor的情况
     * 可以选择添加默认类型，或者由外部传入算子类型。目前仅dataflow、scalar算子由schema信息，需要进行一些调整
     *
     * @param engName 算子类型
     */
    fun delete(functor: FunctorEntity)

    /**
     * 根据算子类型查询算子列表
     *
     * @param type 算子类型
     */
    fun getFunctorsByType(type: String): List<FunctorEntity>

    /**
     * 根据算子名称查询算子schema信息
     * ps：此处存在一些问题，算子是由eng_name和type唯一确定的，可能存在eng_name对应多个functor的情况
     * 可以选择添加默认类型，或者由外部传入算子类型。目前仅dataflow、scalar算子由schema信息，需要进行一些调整
     *
     * @param name 算子名称。eng_name
     * @param type 算子类型。type 后期添加该参数
     */
    fun getFunctorSchema(name: String): String
}
