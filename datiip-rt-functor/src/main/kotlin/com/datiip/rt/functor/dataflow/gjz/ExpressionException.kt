package com.datiip.rt.functor.dataflow.gjz

class ExpressionException : Exception {
    /**
     * 错误标识
     */
    var errorTokenText: String? = null

    /**
     * 错误位置
     */
    var errorPosition = -1

    constructor() : super() {}
    constructor(msg: String) : super(msg) {}
    constructor(msg: String?, errorTokenText: String?) : super(msg) {
        this.errorTokenText = errorTokenText
    }

    constructor(msg: String?, errorTokenText: String?, errorPosition: Int) : super(msg) {
        this.errorPosition = errorPosition
        this.errorTokenText = errorTokenText
    }

    override fun toString(): String {
        val sb = StringBuffer(message)
        sb.append("\r\n处理对象：").append(errorTokenText)
        sb.append("\r\n处理位置：").append(if (errorPosition == -1) " unknow " else errorPosition)
        return sb.toString()
    }

    companion object {
        /**
         *
         */
        private const val serialVersionUID = -382075370364295450L
    }
}
