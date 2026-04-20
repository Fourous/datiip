package com.datiip.rt.functor.dataflow.substring

import java.io.Serializable
import java.util.function.BiFunction

/**
 * created by Xiao Zeng on 2020/9/11
 */
enum class ReplaceRuleEnum(val function: BiFunction<String, String, String>) {
    ALL(object : BiFunction<String, String, String>, Serializable {
        override fun apply(t: String, u: String): String {
            return t.replace(u, "")
        }
    }),
    FIRST(object : BiFunction<String, String, String>, Serializable {
        override fun apply(t: String, u: String): String {
            return t.replaceFirst(u, "")
        }
    }),
    LAST(object : BiFunction<String, String, String>, Serializable {
        override fun apply(t: String, u: String): String {
            val lastIndexOf = t.lastIndexOf(u)
            return if (lastIndexOf == -1) {
                t
            } else {
                t.replaceRange(lastIndexOf, lastIndexOf + u.length, "")
            }
        }
    }),
    START(object : BiFunction<String, String, String>, Serializable {
        override fun apply(t: String, u: String): String {
            return t.removePrefix(u)
        }
    }),
    END(object : BiFunction<String, String, String>, Serializable {
        override fun apply(t: String, u: String): String {
            return t.removeSuffix(u)
        }
    })
}
