/*******************************************************************************
 * Copyright (c) 2020. DATIIP. All rights reserved.
 ******************************************************************************/

package com.datiip.rt.mybatis

import org.apache.commons.lang3.exception.ExceptionUtils
import org.slf4j.LoggerFactory
import java.io.File
import java.net.URI
import java.util.Collections
import java.util.jar.JarFile

/**
 * 指定package下的class扫描
 *
 * created by Xiao Zeng on 2020/5/8
 */
object AnnotationScanner {

    private val logger = LoggerFactory.getLogger(AnnotationScanner::class.java)

    /**
     * 扫描指定package下的class，忽略内部类。支持jar文件中的class扫描
     */
    fun scan(vararg basePackage: String): Set<BeanDefinition> {
        val classes = hashSetOf<BeanDefinition>()
        for (path in basePackage) {
            // com.datiip.rt转换成com/datiip/rt/
            val packageSearchPath = this.resolveBasePackage(path) + "/"
            // 获取资源文件路径
            val resources = Thread.currentThread().contextClassLoader.getResources(packageSearchPath)
            for (resource in resources) {
                try {
                    if (resource.path.contains(".jar!")) {
                        // 如果资源文件存在于jar包中
                        retrieveJarClass(path, resource.path, classes)
                    } else {
                        // 资源文件存在于文件系统中
                        retrieveClass(path, resource.path, classes)
                    }
                } catch (e: Exception) {
                    logger.error(ExceptionUtils.getStackTrace(e))
                }
            }
        }
        return classes
    }

    /**
     * 扫描jar文件中的class文件
     */
    private fun retrieveJarClass(packageName: String, resource: String, classes: MutableSet<BeanDefinition>) {
        // 获取扫描包的路径
        val basePackage = resolveBasePackage(packageName)
        // 获取到jar文件所在的位置，如/usr/local/datiip-rt-1.0.0.jar
        val jarPath = URI(resource.substring(0, resource.indexOf(".jar!") + 4)).path
        // 读取jar文件内容
        val jarFile = JarFile(jarPath)
        val classFiles = mutableListOf<String>()
        for (jarEntry in jarFile.entries()) {
            // 如果不是class文件，或者包含$符号（内部类），则跳过
            if (jarEntry.isDirectory || !jarEntry.name.endsWith(".class") || jarEntry.name.contains("$")) continue
            // 如果class文件不在指定的包目录下，跳过
            if (!jarEntry.name.startsWith(basePackage)) continue
            // 找到文件，加入到集合中
            classFiles.add(jarEntry.name)
        }
        val classLoader = Thread.currentThread().contextClassLoader
        classFiles.map {
            // 文件路径转换成(包名.类名)的形式
            var className = it.replace("/", ".")
            if (className.startsWith("/") || className.startsWith("\\")) {
                className = className.substring(1)
            }
            // 去除后缀
            className = className.replace(".class", "")
            // 加载class文件，并记录相关信息
            classes.add(BeanDefinition(
                classLoader.loadClass(className),
                packageName,
                resource,
                true,
                jarPath
            ))
        }
    }

    /**
     * 扫描指定文件夹下的class
     */
    private fun retrieveClass(packageName: String, resource: String, classes: MutableSet<BeanDefinition>) {
        // 定位到文件系统
        val file = File(resource)
        // 如果文件不存在，则跳过
        if (!file.exists()) {
            logger.info("directory not exists.")
            return
        }
        // 如果无法读取，跳过
        if (!file.canRead()) {
            logger.info("non readable file.")
            return
        }
        // 如果不是文件夹，跳过
        if (!file.isDirectory) {
            logger.info("is not a directory.")
            return
        }
        // 获取文件夹下的所有文件(夹)
        val files = file.listFiles()
        // 过滤出文件夹
        val subDirectories = files.filter { it.isDirectory }
        // 排序
        Collections.sort(subDirectories)
        // 排序之后的文件夹进行递归查找
        for (subDirectory in subDirectories) {
            retrieveClass(packageName, subDirectory.path, classes)
        }
        // 父文件夹目录
        val directory = file.absolutePath
        // 替换成包名的形式（com.datiip.rt.test）
        val packageStyleDirectory = directory.replace("\\", ".").replace("/", ".")
        // 获取扫描包的实际位置
        val start = packageStyleDirectory.indexOf(packageName)
        // 获取除去扫描包剩余的内容
        var prefix = packageStyleDirectory.substring(start)
        // com.datiip.rt.test.
        if (prefix.isNotEmpty() && !prefix.endsWith(".")) {
            prefix += "."
        }
        // 过滤出非内部类class
        val classFiles = files.filter { !it.name.contains("$") && it.name.endsWith(".class") }
        val classLoader = Thread.currentThread().contextClassLoader
        // 加载所有的class，记录相关信息
        classFiles.map {
            // 替换成package格式
            var className = it.absolutePath.replace(directory, "")
            if (className.startsWith("/") || className.startsWith("\\")) {
                className = className.substring(1)
            }
            // 去除class后缀
            className = className.replace(".class", "")
            classes.add(BeanDefinition(
                classLoader.loadClass(prefix + className),
                packageName,
                resource
            ))
        }
    }

    /**
     * 将package转换成路径形式
     * com.datiip.rt.ctl  ---->   com/datiip/rt/ctl
     */
    private fun resolveBasePackage(className: String): String {
        return className.replace('.', '/')
    }
}
