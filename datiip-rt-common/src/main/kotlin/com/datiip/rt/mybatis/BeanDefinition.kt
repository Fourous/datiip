/*******************************************************************************
 * Copyright (c) 2020. DATIIP. All rights reserved.
 ******************************************************************************/

package com.datiip.rt.mybatis

/**
 * class bean定义
 *
 * created by Xiao Zeng on 2020/5/26
 */
class BeanDefinition(
    /**
     * Class类型
     */
    val clazz: Class<*>,
    /**
     * class所属package
     */
    val packageName: String,
    /**
     * class所在的文件路径
     */
    val fullPath: String,
    /**
     * class是否存在于jar文件中
     */
    val inJar: Boolean = false,
    /**
     * class文件所在的文件路径
     */
    val jarPath: String = ""
)
