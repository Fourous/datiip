/*******************************************************************************
 * Copyright (c) 2020. DATIIP. All rights reserved.
 ******************************************************************************/

package com.datiip.rt.service

import com.datiip.rt.functor.entity.FunctorEntity

/**
 * 算子管理服务
 *
 * created by ZhiHui Liu on 2020/5/20
 */
interface FunctorService {
    /**
     * 根据算子类型查询算子列表
     *
     * @param functorType 算子类型
     */
    fun getFunctorsByFunctorType(functorType: String): Any

    /**
     * 根据算子名称查询算子列表
     *
     * @param functorName 算子名称
     */
    fun getFunctorsByFunctorName(functorName: String): Any
    /**
     * 根据算子类型机名称查询唯一算子
     *
     * @param functorType 算子类型
     * @param functorName 算子名称
     */
    fun getFunctorsByFunctorTypeAndName(functorType: String, functorName: String): Any

    /*
     * 新增一条算子信息
     *
     * @param functor 算子信息
     * @param fileName 算子名称
     * @param fileData 二进制文件
     */
    fun registerFunctor(functor: FunctorEntity, fileName: String, fileData: ByteArray, isUploadFile: Boolean): Any

    /*
     * 校验算子信息
     *
     * @param functor 算子信息
     * @param fileName 算子名称
     * @param fileData 二进制文件
     */
    fun checkFunctor(functor: FunctorEntity, fileName: String, fileData: ByteArray, isUploadFile: Boolean): Any

    /**
     * 删除一条算子信息
     */
    fun deleteFunctor(functorName: String, type: String, isDeleteFile: String): Any
}
