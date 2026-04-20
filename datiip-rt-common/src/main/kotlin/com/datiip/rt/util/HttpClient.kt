/*******************************************************************************
 * Copyright (c) 2020. DATIIP. All rights reserved.
 ******************************************************************************/

package com.datiip.rt.util

import com.fasterxml.jackson.databind.DeserializationFeature
import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.module.kotlin.registerKotlinModule
import sun.net.www.protocol.http.HttpURLConnection
import java.net.URL

/**
 * 提供http相关的工具方法
 *
 * created by Xiao Zeng on 2020/4/12
 */
class HttpClient {
    companion object {
        // jackson数据序列化、反序列化
        private val objectMapper: ObjectMapper = ObjectMapper().registerKotlinModule()
            .disable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)

        /**
         * http get，返回string数据类型结果
         *
         * @param url http请求地址
         */
        fun get(url: String): String? {
            return get(url, String::class.java)
        }

        /**
         * http get，尝试将结果转换成指定的类型， 请求失败时无数据返回
         *
         * @param url http请求地址
         * @param javaType 返回的结果类型
         */
        fun <T : Any> get(url: String, javaType: Class<T>): T? {
            val connection = HttpURLConnection(URL(url), null)
            connection.requestMethod = "GET"
            connection.connectTimeout = 15000
            connection.readTimeout = 30000
            connection.connect()
            return if (connection.responseCode == 200) {
                val content: String = connection.inputStream.buffered().reader(Charsets.UTF_8).use {
                    it.readText()
                }
                connection.disconnect()
                if (javaType.isAssignableFrom(String::class.java)) {
                    javaType.getConstructor(String::class.java).newInstance(content)
                } else {
                    objectMapper.readValue(content, javaType)
                }
            } else {
                connection.disconnect()
                null
            }
        }

        /**
         * http post，返回指定数据类型的结果
         *
         * @param url http请求地址
         * @param data post参数
         */
        fun post(url: String, data: Any): Any? {
            return post(url, data, String::class.java)
        }

        /**
         * http post，尝试将结果转换成指定的类型， 请求失败时无数据返回
         *
         * @param url http请求地址
         * @param data post参数
         * @param javaType 返回的结果类型
         */
        fun <T : Any> post(url: String, data: Any, javaType: Class<T>): T? {
            val connection = HttpURLConnection(URL(url), null)
            //连接时间15s,读取时间90s
            connection.requestMethod = "POST"
            connection.connectTimeout = 15000
            connection.readTimeout = 90000
            connection.doOutput = true
            connection.addRequestProperty("Content-Type", "application/json")
            connection.connect()
            val body = if (javaType == String::class.java) {
                data as String
            } else {
                objectMapper.writeValueAsString(data)
            }
            connection.outputStream.bufferedWriter().use {
                it.write(body)
                it.flush()
            }
            return if (connection.responseCode == 200) {
                val content: String = connection.inputStream.buffered().reader(Charsets.UTF_8).use {
                    it.readText()
                }
                connection.disconnect()
                if (javaType.isAssignableFrom(String::class.java)) {
                    javaType.getConstructor(String::class.java).newInstance(content)
                } else {
                    objectMapper.readValue(content, javaType)
                }
            } else {
                connection.disconnect()
                null
            }
        }

        /**
         * http put，返回string数据类型结果
         *
         * @param url http请求地址
         * @param data post参数
         */
        fun put(url: String, data: Any): Any? {
            return put(url, data, String::class.java)
        }

        /**
         * http put，尝试将结果转换成指定的类型， 请求失败时无数据返回
         *
         * @param url http请求地址
         * @param data post参数
         * @param javaType 返回的结果类型
         */
        fun <T : Any> put(url: String, data: Any, javaType: Class<T>): T? {
            val connection = HttpURLConnection(URL(url), null)
            connection.requestMethod = "PUT"
            connection.connectTimeout = 15000
            connection.readTimeout = 30000
            connection.doOutput = true
            connection.addRequestProperty("Content-Type", "application/json")
            connection.connect()
            val body = if (javaType == String::class.java) {
                data as String
            } else {
                objectMapper.writeValueAsString(data)
            }
            connection.outputStream.bufferedWriter().use {
                it.write(body)
                it.flush()
            }
            return if (connection.responseCode == 200) {
                val content: String = connection.inputStream.buffered().reader(Charsets.UTF_8).use {
                    it.readText()
                }
                connection.disconnect()
                if (javaType.isAssignableFrom(String::class.java)) {
                    javaType.getConstructor(String::class.java).newInstance(content)
                } else {
                    objectMapper.readValue(content, javaType)
                }
            } else {
                connection.disconnect()
                null
            }
        }

        /**
         * http delete，返回string数据类型结果
         *
         * @param url http请求地址
         */
        fun delete(url: String): String? {
            return delete(url, String::class.java)
        }

        /**
         * http delete，尝试将结果转换成指定的类型， 请求失败时无数据返回
         *
         * @param url http请求地址
         * @param javaType 返回的结果类型
         */
        fun <T : Any> delete(url: String, javaType: Class<T>): T? {
            val connection = HttpURLConnection(URL(url), null)
            connection.requestMethod = "DELETE"
            connection.connectTimeout = 15000
            connection.readTimeout = 30000
            connection.connect()
            return if (connection.responseCode == 200) {
                val content: String = connection.inputStream.buffered().reader(Charsets.UTF_8).use {
                    it.readText()
                }
                connection.disconnect()
                if (javaType.isAssignableFrom(String::class.java)) {
                    javaType.getConstructor(String::class.java).newInstance(content)
                } else {
                    objectMapper.readValue(content, javaType)
                }
            } else {
                connection.disconnect()
                null
            }
        }
    }
}
