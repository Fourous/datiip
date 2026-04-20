package com.datiip.rt.mapper

import com.datiip.rt.entity.YarnSessionEntity
import org.apache.ibatis.annotations.Mapper

/**
 *
 * tb_yarn_session_info数据库操作
 *
 * created by YuKang Hu on 2021/6/3
 */
@Mapper
interface YarnSessionMapper {

    /**
     * 新增一条应用信息
     *
     * @param yarnSession 应用信息
     */
    fun insert(yarnSession: YarnSessionEntity)

    /**
     * 新增或者更新一条应用信息
     *
     * @param yarnSession 应用信息
     */
    fun insertOrUpdate(yarnSession: YarnSessionEntity)

    /**
     * 获取应用列表
     */
    fun getAll(): List<YarnSessionEntity>

    /**
     * 更新应用信息
     *
     * @param yarnSession 应用信息
     */
    fun update(yarnSession: YarnSessionEntity)

    /**
     * 获取应用信息
     *
     * @param modelID 模型id
     */
    fun get(modelID: String): YarnSessionEntity

    /**
     * 删除应用信息
     *
     * @param modelID 模型id
     */
    fun delete(modelID: String)
}

