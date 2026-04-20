/*******************************************************************************
 * Copyright (c) 2020. DATIIP. All rights reserved.
 ******************************************************************************/

package com.datiip.rt.service.impl

import com.datiip.rt.common.config.ApplicationConfig.flinkJarPath
import com.datiip.rt.functor.FunctorFactory
import com.datiip.rt.functor.dao.FunctorDao
import com.datiip.rt.functor.dao.FunctorTypeDao
import com.datiip.rt.functor.dataflow.DataflowFunctor
import com.datiip.rt.functor.entity.FunctorEntity
import com.datiip.rt.functor.inlet.InletFunctor
import com.datiip.rt.functor.outlet.OutletFunctor
import com.datiip.rt.functor.rule.RuleFunctor
import com.datiip.rt.functor.scalar.ScalarFunctor
import com.datiip.rt.schema.dataflow.DataflowSchema
import com.datiip.rt.schema.scalar.ScalarSchema
import com.datiip.rt.service.FunctorService
import com.datiip.rt.vo.response.Error
import com.datiip.rt.vo.response.ErrorCase
import com.datiip.rt.vo.response.Msg
import com.datiip.rt.vo.response.Response
import com.fasterxml.jackson.databind.DeserializationFeature
import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.module.kotlin.readValue
import com.fasterxml.jackson.module.kotlin.registerKotlinModule
import org.apache.commons.lang3.exception.ExceptionUtils
import org.apache.flink.util.Preconditions
import org.slf4j.LoggerFactory
import java.io.File
import java.net.URI
import java.net.URLClassLoader
import java.nio.file.Files
import java.nio.file.Paths
import kotlin.reflect.KClass

/**
 * 算子管理服务
 *
 * created by ZhiHui Liu on 2020/5/20
 */
class FunctorServiceImpl : FunctorService {
    private val logger = LoggerFactory.getLogger(FunctorService::class.java)
    // 自定义算子的文件后缀
    private val functorFileNameSuffix = ".jar"

    override fun getFunctorsByFunctorType(functorType: String): Any {
        return try {
            // 根据算子类型查询算子列表
            FunctorDao.getFunctorsByType(functorType).map {
                val res = mutableMapOf<String, Any>()
                res["name"] = it.engName
                res["type"] = it.type
                res["title"] = it.chName ?: ""
                res
            }.toList()
        } catch (e: Exception) {
            logger.error(ExceptionUtils.getStackTrace(e))
            Error(ErrorCase.ERROR.case, "can not get Functors list, ${e.message}")
        }
    }

    override fun getFunctorsByFunctorTypeAndName(functorType: String, functorName: String): Any {
        return try {
            // 查询算子对应的schema信息
            var func = FunctorDao.getByNameAndType(functorName, functorType)
            Msg.success(func)
        } catch (e: Exception) {
            logger.error(ExceptionUtils.getStackTrace(e))
            Error(ErrorCase.ERROR.case, "can not get functors, ${e.message}")
        }
    }

    override fun getFunctorsByFunctorName(functorName: String): Any {
        return try {
            val objectMapper = ObjectMapper().registerKotlinModule()
                .disable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)
            // 查询算子对应的schema信息
            return objectMapper.readValue<Map<String, Any>>(FunctorDao.getFunctorSchema(functorName))
        } catch (e: Exception) {
            logger.error(ExceptionUtils.getStackTrace(e))
            Error(ErrorCase.ERROR.case, "can not get functors, ${e.message}")
        }
    }

    override fun deleteFunctor(functorName: String, type: String, isDeleteFile: String): Any {
        return try {
            // 卸载已注册的算子class
            if (isDeleteFile == "1"){
                FunctorFactory.unloadFunctor(functorName, type)
            }
            // 删除数据库的算子信息
            FunctorDao.delete(functorName, type)
            // 删除算子文件
            if (isDeleteFile == "1") {
                Files.deleteIfExists(Paths.get(URI("file", null, "$flinkJarPath/external/${functorName}_${type}$functorFileNameSuffix", null, null)))
            }
            Response.OK
        } catch (e: Exception) {
            logger.error(ExceptionUtils.getStackTrace(e))
            Error(ErrorCase.ERROR.case, "can not delete functor, ${e.message}")
        }
    }

    @Suppress("UNCHECKED_CAST")
    override fun registerFunctor(functor: FunctorEntity, fileName: String, fileData: ByteArray, isUploadFile: Boolean): Any {
        var jarFile: File? = null
        val engName = functor.engName
        val className = functor.className
        val type = functor.type
        val functorSchema = functor.functorSchema
        return try {
            // 算子名称检查
            Preconditions.checkArgument(engName.isNotEmpty(), "engName of functor should neither null nor empty.")
            // 算子class检查
            Preconditions.checkArgument(!className.isNullOrEmpty(), "className of functor should neither null nor empty.")
            // 查询所有的算子类型
            val functorTypeSet = FunctorTypeDao.getAll().map {
                it.type
            }.toSet()
            // 算子类型非空性检查
            Preconditions.checkArgument(type.isNotEmpty(), "type of functor should neither null nor empty.")
            // 算子类型正确性检查
            Preconditions.checkArgument(functorTypeSet.contains(type), "type of functor should be in ${functorTypeSet.joinToString(",")}")
            // 算子schema非空性检查
            Preconditions.checkArgument(!functorSchema.isNullOrEmpty(), "functorSchema of functor should neither null nor empty.")
            // 检验functorSchema
            if (type == "dataflow") {
                val objectMapper = ObjectMapper().registerKotlinModule()
                    .disable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)
                objectMapper.readValue(functorSchema, DataflowSchema::class.java)
            }
            if (type == "scalar") {
                val objectMapper = ObjectMapper().registerKotlinModule()
                    .disable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)
                objectMapper.readValue(functorSchema, ScalarSchema::class.java)
            }
            // 不同的算子类型对应的算子接口，该算子必须实现指定的接口，否则验证不通过
            val type2class = mapOf(
                "dataflow" to DataflowFunctor::class.java,
                "scalar" to ScalarFunctor::class.java,
                "rule" to RuleFunctor::class.java,
                "inlet" to InletFunctor::class.java,
                "outlet" to OutletFunctor::class.java
            )
            val superInterface = type2class[type]
                ?: throw IllegalArgumentException("can not find super interface of $type functor.")

            if (isUploadFile){
                // 文件后缀检查
                Preconditions.checkArgument(fileName.endsWith("jar"), "functor should fold in file with jar format.")
                // 文件数据检查
                Preconditions.checkArgument(fileData.isNotEmpty(), "empty jar file.")
                // 暂时存储算子文件
                val tempFile = Files.createTempFile(engName, functorFileNameSuffix)
                jarFile = tempFile.toFile()
                jarFile.writeBytes(fileData)
                // 检查算子文件
                // 读取临时jar文件
                val classLoader = URLClassLoader(arrayOf(tempFile.toUri().toURL()))
                // 记载指定的class
                val clazz = classLoader.loadClass(functor.className)
                // 计算该class是否包含指定的接口
                val count = clazz.interfaces.filter {
                    it == superInterface
                }.count()
                // 如果不包含，抛出异常
                Preconditions.checkState(count == 1, "jar file of functor should implements interface ${superInterface.name}")

                // 如果存在则卸载
                val functorInDb = FunctorDao.getByNameAndType(engName, type)
                if (functorInDb != null) {
                    FunctorFactory.unloadFunctor(engName, type)
                    System.gc()
                }
                // 外部算子存储地址
                val filePath = Paths.get(URI("file", null, "$flinkJarPath/external/${engName}_${type}$functorFileNameSuffix", null, null))
                // 如果已存在相同的，删除原有的文件，用新的文件替换
                if (Files.exists(filePath)) {
                    Files.deleteIfExists(filePath)
                }
                // 如果父级目录不存在，则级联创建目录
                if (Files.notExists(filePath.parent)) {
                    Files.createDirectories(filePath.parent)
                }
                // 2、拷贝算子文件到flinkJarPath目录下
                Files.move(tempFile, filePath)
                // 3、注册算子
                when (type) {
                    "dataflow" -> {
                        FunctorFactory.registerExternalDataflowFunctor(engName, clazz.kotlin as KClass<DataflowFunctor>, classLoader)
                    }
                    "scalar" -> {
                        FunctorFactory.registerExternalScalarFunctor(engName, clazz.kotlin as KClass<ScalarFunctor>, classLoader)
                    }
                    "rule" -> {
                        FunctorFactory.registerExternalRuleFunctor(engName, clazz.kotlin as KClass<RuleFunctor>, classLoader)
                    }
                    "inlet" -> {
                        FunctorFactory.registerExternalInletFunctor(engName, clazz.kotlin as KClass<InletFunctor>, classLoader)
                    }
                    "outlet" -> {
                        FunctorFactory.registerExternalOutletFunctor(engName, clazz.kotlin as KClass<OutletFunctor>, classLoader)
                    }
                    else -> throw IllegalArgumentException("unsupported functor type: ${type}.")
                }
            }else {
                var bytes = Files.readAllBytes(Paths.get(URI("file", null, "$flinkJarPath/external/${engName}_${type}$functorFileNameSuffix", null, null)))
                var tempFile = Files.createTempFile(engName, functorFileNameSuffix)
                jarFile = tempFile.toFile()
                jarFile.writeBytes(bytes)
                // 检查算子文件
                // 读取临时jar文件
                val classLoader = URLClassLoader(arrayOf(tempFile.toUri().toURL()))
                // 记载指定的class
                val clazz = classLoader.loadClass(functor.className)
                // 计算该class是否包含指定的接口
                val count = clazz.interfaces.filter {
                    it == superInterface
                }.count()
                // 如果不包含，抛出异常
                Preconditions.checkState(count == 1, "jar file of functor should implements interface ${superInterface.name}")
            }
            // 如果包含，即验证通过
            // 1、存储算子信息
            FunctorDao.insertOrUpdate(functor)
            Response.OK
        } catch (e: Exception) {
            // 出现异常，删除可能已经插入的算子信息
            // 此处存在一定的问题，可能会遭到外部攻击，导致数据库的算子信息被删除。另外可考虑添加class的卸载、算子文件的删除
            FunctorDao.delete(engName, type)
            logger.error(ExceptionUtils.getStackTrace(e))
            Error(ErrorCase.ERROR.case, "register functor exceptionally, ${e.message}")
        } finally {
            // 执行清理工作
            jarFile?.delete()
        }
    }

    @Suppress("UNCHECKED_CAST")
    override fun checkFunctor(functor: FunctorEntity, fileName: String, fileData: ByteArray, isUploadFile: Boolean): Any {
        var jarFile: File? = null
        val engName = functor.engName
        val className = functor.className
        val type = functor.type
        val functorSchema = functor.functorSchema
        return try {
            // 算子名称检查
            Preconditions.checkArgument(engName.isNotEmpty(), "engName of functor should neither null nor empty.")
            // 算子class检查
            Preconditions.checkArgument(!className.isNullOrEmpty(), "className of functor should neither null nor empty.")
            // 查询所有的算子类型
            val functorTypeSet = FunctorTypeDao.getAll().map {
                it.type
            }.toSet()
            // 算子类型非空性检查
            Preconditions.checkArgument(type.isNotEmpty(), "type of functor should neither null nor empty.")
            // 算子类型正确性检查
            Preconditions.checkArgument(functorTypeSet.contains(type), "type of functor should be in ${functorTypeSet.joinToString(",")}")
            // 算子schema非空性检查
            Preconditions.checkArgument(!functorSchema.isNullOrEmpty(), "functorSchema of functor should neither null nor empty.")
            // 检验functorSchema
            if (type == "dataflow") {
                val objectMapper = ObjectMapper().registerKotlinModule()
                    .disable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)
                objectMapper.readValue(functorSchema, DataflowSchema::class.java)
            }
            if (type == "scalar") {
                val objectMapper = ObjectMapper().registerKotlinModule()
                    .disable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)
                objectMapper.readValue(functorSchema, ScalarSchema::class.java)
            }
            // 不同的算子类型对应的算子接口，该算子必须实现指定的接口，否则验证不通过
            val type2class = mapOf(
                "dataflow" to DataflowFunctor::class.java,
                "scalar" to ScalarFunctor::class.java,
                "rule" to RuleFunctor::class.java,
                "inlet" to InletFunctor::class.java,
                "outlet" to OutletFunctor::class.java
            )
            val superInterface = type2class[type]
                ?: throw IllegalArgumentException("can not find super interface of $type functor.")

            if (isUploadFile){
                // 文件后缀检查
                Preconditions.checkArgument(fileName.endsWith("jar"), "functor should fold in file with jar format.")
                // 文件数据检查
                Preconditions.checkArgument(fileData.isNotEmpty(), "empty jar file.")
                // 暂时存储算子文件
                val tempFile = Files.createTempFile(engName, functorFileNameSuffix)
                jarFile = tempFile.toFile()
                jarFile.writeBytes(fileData)
                // 检查算子文件
                // 读取临时jar文件
                val classLoader = URLClassLoader(arrayOf(tempFile.toUri().toURL()))
                // 记载指定的class
                val clazz = classLoader.loadClass(functor.className)
                // 计算该class是否包含指定的接口
                val count = clazz.interfaces.filter {
                    it == superInterface
                }.count()
                // 如果不包含，抛出异常
                Preconditions.checkState(count == 1, "jar file of functor should implements interface ${superInterface.name}")
            }else {
                var bytes = Files.readAllBytes(Paths.get(URI("file", null, "$flinkJarPath/external/${engName}_${type}$functorFileNameSuffix", null, null)))
                var tempFile = Files.createTempFile(engName, functorFileNameSuffix)
                jarFile = tempFile.toFile()
                jarFile.writeBytes(bytes)
                // 检查算子文件
                // 读取临时jar文件
                val classLoader = URLClassLoader(arrayOf(tempFile.toUri().toURL()))
                // 记载指定的class
                val clazz = classLoader.loadClass(functor.className)
                // 计算该class是否包含指定的接口
                val count = clazz.interfaces.filter {
                    it == superInterface
                }.count()
                // 如果不包含，抛出异常
                Preconditions.checkState(count == 1, "jar file of functor should implements interface ${superInterface.name}")
            }
            Response.OK
        } catch (e: Exception) {
            logger.error(ExceptionUtils.getStackTrace(e))
            Error(ErrorCase.ERROR.case, "register functor exceptionally, ${e.message}")
        } finally {
            // 执行清理工作
            jarFile?.delete()
        }
    }
}
