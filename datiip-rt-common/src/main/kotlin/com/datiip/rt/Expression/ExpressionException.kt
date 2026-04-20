package com.datiip.rt.Expression


/**
 * 表达式异常类
 */
class ExpressionException : RuntimeException {
    constructor() : super() {}
    constructor(msg: String?) : super(msg) {}
    constructor(msg: String?, cause: Throwable?) : super(msg, cause) {}
    constructor(cause: Throwable?) : super(cause) {}

    companion object {
        /**
         *
         */
        private const val serialVersionUID = 3136681292988750961L
    }
}
