/*******************************************************************************
 * Copyright (c) 2020. DATIIP. All rights reserved.
 ******************************************************************************/

package com.datiip.rt.mapper

import com.datiip.rt.entity.ModelEntity
import org.apache.ibatis.annotations.Mapper

/**
 * tb_model_info数据库操作
 *
 * created by Xiao Zeng on 2020/5/8
 */
@Mapper
interface ModelMapper {
    /**
     * 新增一条模型信息
     *
     * @param model 模型信息
     */
    fun insert(model: ModelEntity)

    /**
     * 新增或者更新一条模型信息
     *
     * @param model 模型信息
     */
    fun insertOrUpdate(model: ModelEntity)

    /**
     * 获取模型列表
     */
    fun getAll(): List<ModelEntity>

    /**
     * 更新模型信息
     *
     * @param model 模型信息
     */
    fun update(model: ModelEntity)

    /**
     * 获取模型信息
     *
     * @param modelID 模型id
     */
    fun get(modelID: String): ModelEntity

    /**
     * 删除模型信息
     *
     * @param modelID 模型id
     */
    fun delete(modelID: String)
}
