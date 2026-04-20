package com.datiip.rt.functor.rule

import java.io.Serializable

/**
 * created by YuKang Hu on 2021/4/13
 *
 * rule算子不对外开放，即不对外提供添加rule算子的功能
 *
 */
enum class RuleEnum(val functorName: String, val className: String) : Serializable {

    Empty("Empty", "com.datiip.rt.functor.rule.Empty"),
    EndWith("EndWith", "com.datiip.rt.functor.rule.EndWith"),
    Equal("Equal", "com.datiip.rt.functor.rule.Equal"),
    FieldLengthEqual("FieldLengthEqual", "com.datiip.rt.functor.rule.FieldLengthEqual"),
    FieldLengthGreaterThan("FieldLengthGreaterThan", "com.datiip.rt.functor.rule.FieldLengthGreaterThan"),
    FieldLengthLessThan("FieldLengthLessThan", "com.datiip.rt.functor.rule.FieldLengthLessThan"),
    GreaterThanOrEqual("GreaterThanOrEqual", "com.datiip.rt.functor.rule.GreaterThanOrEqual"),
    HasNumCountGreaterThan("HasNumCountGreaterThan", "com.datiip.rt.functor.rule.HasNumCountGreaterThan"),
    In("In", "com.datiip.rt.functor.rule.In"),
    LessThanOrEqual("LessThanOrEqual", "com.datiip.rt.functor.rule.LessThanOrEqual"),
    Like("Like", "com.datiip.rt.functor.rule.Like"),
    NotEmpty("NotEmpty", "com.datiip.rt.functor.rule.NotEmpty"),
    NotEndWith("NotEndWith", "com.datiip.rt.functor.rule.NotEndWith"),
    NotEqual("NotEqual", "com.datiip.rt.functor.rule.NotEqual"),
    NotLike("NotLike", "com.datiip.rt.functor.rule.NotLike"),
    NotStartWith("NotStartWith", "com.datiip.rt.functor.rule.NotStartWith"),
    StartWith("StartWith", "com.datiip.rt.functor.rule.StartWith"),
    Regexp("Regexp", "com.datiip.rt.functor.rule.Regexp");

    companion object {
        fun parse(name: String): String? {
            return values().first { it.functorName == name }.className
        }
    }
}
