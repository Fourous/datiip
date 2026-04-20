/*******************************************************************************
 * Copyright (c) 2020. DATIIP. All rights reserved.
 ******************************************************************************/

package com.datiip.rt.functor

import com.datiip.rt.functor.dao.FunctorDao
import com.datiip.rt.functor.dataflow.DataflowFunctor
import com.datiip.rt.functor.inlet.InletFunctor
import com.datiip.rt.functor.inlet.KafkaInlet
import com.datiip.rt.functor.outlet.OutletFunctor
import com.datiip.rt.functor.rule.RuleEnum
import com.datiip.rt.functor.rule.RuleFunctor
import com.datiip.rt.functor.scalar.ScalarFunctor
import com.datiip.rt.metadata.model.Inlet
import com.datiip.rt.metadata.model.Outlet
import com.datiip.rt.metadata.model.Runlet
import org.slf4j.LoggerFactory
import java.net.URLClassLoader
import kotlin.reflect.KClass
import kotlin.reflect.full.primaryConstructor

/**
 * 算子工厂
 *
 * 提供算子、外部算子的注册，外部算子的删除
 *
 * Created by YouWei Zhang on 2020/4/5.
 */

object FunctorFactory {
    /**
     * scalar算子工厂存储
     */
    private val scalarFunctors: MutableMap<String, KClass<ScalarFunctor>> = mutableMapOf()
    /**
     * rule算子工厂存储
     * k: functorName  v: 类名(实现的rule算子类的全限定名)
     */
    private val ruleFunctors: MutableMap<String, KClass<RuleFunctor>> = mutableMapOf()
    /**
     * dataflow算子工厂存储
     */
    private val dataflowFunctors: MutableMap<String, KClass<DataflowFunctor>> = mutableMapOf()
    /**
     * inlet算子工厂存储
     */
    private val inletFunctors: MutableMap<String, KClass<InletFunctor>> = mutableMapOf()
    /**
     * outlet算子工厂存储
     */
    private val outletFunctors: MutableMap<String, KClass<OutletFunctor>> = mutableMapOf()
    /**
     * 外部注册的dataflow算子关联的classloader存储
     * 删除外部注册的算子时，需要关闭该算子对应的classloader，否则class将不会被卸载
     */
    private val externalDataflowClassLoaders: MutableMap<String, URLClassLoader> = mutableMapOf()
    /**
     * 外部注册的scalar算子关联的classloader存储
     * 删除外部注册的算子时，需要关闭该算子对应的classloader，否则class将不会被卸载
     */
    private val externalScalarClassLoaders: MutableMap<String, URLClassLoader> = mutableMapOf()
    /**
     * 外部注册的rule算子关联的classloader存储
     * 删除外部注册的算子时，需要关闭该算子对应的classloader，否则class将不会被卸载
     */
    private val externalRuleClassLoaders: MutableMap<String, URLClassLoader> = mutableMapOf()
    /**
     * 外部注册的inlet算子关联的classloader存储
     * 删除外部注册的算子时，需要关闭该算子对应的classloader，否则class将不会被卸载
     */
    private val externalInletClassLoaders: MutableMap<String, URLClassLoader> = mutableMapOf()
    /**
     * 外部注册的outlet算子关联的classloader存储
     * 删除外部注册的算子时，需要关闭该算子对应的classloader，否则class将不会被卸载
     */
    private val externalOutletClassLoaders: MutableMap<String, URLClassLoader> = mutableMapOf()

    val logger = LoggerFactory.getLogger(FunctorFactory::class.java)

    /**
     * 注册一个scalar算子
     *
     * @param name 算子名称。eng_name
     * @param clazz 算子class
     */
    @Suppress("UNCHECKED_CAST")
    fun <T : ScalarFunctor> registerScalarFunctor(name: String, clazz: KClass<T>) {
        scalarFunctors[name] = clazz as KClass<ScalarFunctor>
    }

    /**
     * 注册一个rule算子
     *
     * @param name 算子名称。eng_name
     * @param clazz 算子class
     */
    @Suppress("UNCHECKED_CAST")
    fun <T : RuleFunctor> registerRuleFunctor(name: String, clazz: KClass<T>) {
        ruleFunctors[name] = clazz as KClass<RuleFunctor>
    }

    /**
     * 注册一个dataflow算子
     *
     * @param name 算子名称。eng_name
     * @param clazz 算子class
     */
    @Suppress("UNCHECKED_CAST")
    fun <T : DataflowFunctor> registerDataflowFunctor(name: String, clazz: KClass<T>) {
        dataflowFunctors[name] = clazz as KClass<DataflowFunctor>
    }

    /**
     * 注册一个inlet算子
     *
     * @param name 算子名称。eng_name
     * @param clazz 算子class
     */
    @Suppress("UNCHECKED_CAST")
    fun <T : InletFunctor> registerInletFunctor(name: String, clazz: KClass<T>) {
        inletFunctors[name] = clazz as KClass<InletFunctor>
    }

    /**
     * 注册一个outlet算子
     *
     * @param name 算子名称。eng_name
     * @param clazz 算子class
     */
    @Suppress("UNCHECKED_CAST")
    fun <T : OutletFunctor> registerOutletFunctor(name: String, clazz: KClass<T>) {
        outletFunctors[name] = clazz as KClass<OutletFunctor>
    }

    /**
     * 获取一个scalar算子
     *
     * @param name 算子名称。eng_name
     * @param incolumns scalar算子需要的输入列信息
     * @param outcolumns scalar算子需要的输出字段位置
     * @param properties scalar算子需要的其它配置
     */
    @Suppress("UNCHECKED_CAST")
    fun getScalarFunctor(
        name: String,
        incolumns: List<Int>,
        outcolumns: List<Int>,
        properties: Map<String, Any>
    ): ScalarFunctor? {
        val scalarClass = scalarFunctors[name]
        if (scalarClass == null) {
            val className = FunctorDao.getByNameAndType(name, "scalar")?.className ?: return null
            registerScalarFunctor(name, Class.forName(className).kotlin as KClass<ScalarFunctor>)
        }
        return scalarFunctors[name]?.primaryConstructor?.call(incolumns, outcolumns, properties)
    }

    /**
     * 从数据库中获取一个rule算子
     *
     * @param name 算子名称。eng_name
     * @param incolumns rule算子需要的输入列信息
     * @param properties rule算子需要的其它配置
     */
    @Suppress("UNCHECKED_CAST")
    fun getRuleFunctor(name: String, incolumns: List<Int>, properties: Map<String, Any>): RuleFunctor? {
        val ruleClass = ruleFunctors[name]
        if (ruleClass == null) {
            val className = FunctorDao.getByNameAndType(name, "rule")?.className ?: return null
            registerRuleFunctor(name, Class.forName(className).kotlin as KClass<RuleFunctor>)
        }
        return ruleFunctors[name]?.primaryConstructor?.call(incolumns, properties)
    }

    /**
     * 从枚举类中获取一个rule算子，用于filter算子实现默认值读取
     */
    @Suppress("UNCHECKED_CAST")
    fun getRuleFunctorFromEnum(columns: List<String>, functorName: String, rowInColumns: List<Int>, ruleFunctorProperties: Map<String, Any>): RuleFunctor? {
        val ruleClass = ruleFunctors[functorName]
        if (ruleClass == null) {
            val className = RuleEnum.parse(functorName) ?: return null
            registerRuleFunctor(functorName, Class.forName(className).kotlin as KClass<RuleFunctor>)
        }
        return ruleFunctors[functorName]?.primaryConstructor?.call(columns, rowInColumns, ruleFunctorProperties)
    }

    /**
     * 获取一个dataflow算子
     *
     * @param name 算子名称。eng_name
     * @param modelID 模型id
     * @param runlet dataflow算子需要的runlet信息
     */
    @Suppress("UNCHECKED_CAST")
    fun getDataflowFunctor(name: String, modelID: String, runlet: Runlet): DataflowFunctor? {
        val dataflowClass = dataflowFunctors[name]
        if (dataflowClass == null) {
            val className = FunctorDao.getByNameAndType(name, "dataflow")?.className ?: return null
            registerDataflowFunctor(name, Class.forName(className).kotlin as KClass<DataflowFunctor>)
        }
        return dataflowFunctors[name]?.primaryConstructor?.call(modelID, runlet)
    }

    /**
     * 获取一个inlet算子
     *
     * @param name 算子名称。eng_name
     * @param modelID 模型id
     * @param inlet inlet算子需要的inlet信息
     */
    @Suppress("UNCHECKED_CAST")
    fun getInletFunctor(name: String, modelID: String, inlet: Inlet): InletFunctor? {
        val inletClass = inletFunctors[name]
        if (inletClass == null) {
            logger.info("getInletFunctor FunctorDao.getByNameAndType name=$name modelID=$modelID type=inlet")
            val className = FunctorDao.getByNameAndType(name, "inlet")?.className ?: return null
            registerInletFunctor(name, Class.forName(className).kotlin as KClass<InletFunctor>)
        }
        return inletFunctors[name]?.primaryConstructor?.call(modelID, inlet)
    }

    /**
     * 获取一个outlet算子
     *
     * @param name 算子名称。eng_name
     * @param modelID 模型id
     * @param outlet outlet算子需要的outlet信息
     */
    @Suppress("UNCHECKED_CAST")
    fun getOutletFunctor(name: String, modelID: String, outlet: Outlet): OutletFunctor? {
        val outletClass = outletFunctors[name]
        if (outletClass == null) {
            val className = FunctorDao.getByNameAndType(name, "outlet")?.className ?: return null
            registerOutletFunctor(name, Class.forName(className).kotlin as KClass<OutletFunctor>)
        }
        return outletFunctors[name]?.primaryConstructor?.call(modelID, outlet)
    }

    /**
     * 注册外部dataflow算子
     *
     * @param name 算子名称。eng_name
     * @param clazz 算子class
     * @param classLoader 加载算子class时用到的classloader
     */
    @Suppress("UNCHECKED_CAST")
    fun <T : DataflowFunctor> registerExternalDataflowFunctor(name: String, clazz: KClass<T>, classLoader: URLClassLoader) {
        externalDataflowClassLoaders[name] = classLoader
        dataflowFunctors[name] = clazz as KClass<DataflowFunctor>
    }

    /**
     * 注册外部scalar算子
     *
     * @param name 算子名称。eng_name
     * @param clazz 算子class
     * @param classLoader 加载算子class时用到的classloader
     */
    @Suppress("UNCHECKED_CAST")
    fun <T : ScalarFunctor> registerExternalScalarFunctor(name: String, clazz: KClass<T>, classLoader: URLClassLoader) {
        externalScalarClassLoaders[name] = classLoader
        scalarFunctors[name] = clazz as KClass<ScalarFunctor>
    }

    /**
     * 注册外部outlet算子
     *
     * @param name 算子名称。eng_name
     * @param clazz 算子class
     * @param classLoader 加载算子class时用到的classloader
     */
    @Suppress("UNCHECKED_CAST")
    fun <T : OutletFunctor> registerExternalOutletFunctor(name: String, clazz: KClass<T>, classLoader: URLClassLoader) {
        externalOutletClassLoaders[name] = classLoader
        outletFunctors[name] = clazz as KClass<OutletFunctor>
    }

    /**
     * 注册外部inlet算子
     *
     * @param name 算子名称。eng_name
     * @param clazz 算子class
     * @param classLoader 加载算子class时用到的classloader
     */
    @Suppress("UNCHECKED_CAST")
    fun <T : InletFunctor> registerExternalInletFunctor(name: String, clazz: KClass<T>, classLoader: URLClassLoader) {
        externalInletClassLoaders[name] = classLoader
        inletFunctors[name] = clazz as KClass<InletFunctor>
    }

    /**
     * 注册外部rule算子
     *
     * @param name 算子名称。eng_name
     * @param clazz 算子class
     * @param classLoader 加载算子class时用到的classloader
     */
    @Suppress("UNCHECKED_CAST")
    fun <T : RuleFunctor> registerExternalRuleFunctor(name: String, clazz: KClass<T>, classLoader: URLClassLoader) {
        externalRuleClassLoaders[name] = classLoader
        ruleFunctors[name] = clazz as KClass<RuleFunctor>
    }

    /**
     * 删除外部dataflow算子
     *
     * @param name 算子名称。eng_name
     */
    fun unloadExternalDataflowFunctor(name: String) {
        dataflowFunctors.remove(name)
        val classLoader = externalDataflowClassLoaders.remove(name)
        classLoader?.close()
    }

    /**
     * 删除外部scalar算子
     *
     * @param name 算子名称。eng_name
     */
    fun unloadExternalScalarFunctor(name: String) {
        scalarFunctors.remove(name)
        val classLoader = externalScalarClassLoaders.remove(name)
        classLoader?.close()
    }

    /**
     * 删除外部rule算子
     *
     * @param name 算子名称。eng_name
     */
    fun unloadExternalRuleFunctor(name: String) {
        ruleFunctors.remove(name)
        val classLoader = externalRuleClassLoaders.remove(name)
        classLoader?.close()
    }

    /**
     * 删除外部inlet算子
     *
     * @param name 算子名称。eng_name
     */
    fun unloadExternalInletFunctor(name: String) {
        inletFunctors.remove(name)
        val classLoader = externalInletClassLoaders.remove(name)
        classLoader?.close()
    }

    /**
     * 删除外部outlet算子
     *
     * @param name 算子名称。eng_name
     */
    fun unloadExternalOutletFunctor(name: String) {
        outletFunctors.remove(name)
        val classLoader = externalOutletClassLoaders.remove(name)
        classLoader?.close()
    }

    /**
     * 删除外部注册的算子
     *
     * @param name 算子名称。eng_name
     * @param type 算子类型
     */
    fun unloadFunctor(name: String, type: String) {
        when (type) {
            "dataflow" -> {
                unloadExternalDataflowFunctor(name)
            }
            "scalar" -> {
                unloadExternalScalarFunctor(name)
            }
            "rule" -> {
                unloadExternalRuleFunctor(name)
            }
            "inlet" -> {
                unloadExternalInletFunctor(name)
            }
            "outlet" -> {
                unloadExternalOutletFunctor(name)
            }
            else -> throw IllegalArgumentException("unsupported functor type: ${type}.")
        }
    }
}

