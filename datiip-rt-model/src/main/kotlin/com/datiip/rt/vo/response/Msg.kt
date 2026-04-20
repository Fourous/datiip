package com.datiip.rt.vo.response

/**
 * created by YuKang Hu on 2021/1/19
 */
class Msg<T> {
    var status: Int? = null
    lateinit var memo: String
    var result: T? = null

    companion object {
        private const val SUCCESS_CODE = 0
        private const val ERROR_CODE = 1
        fun <T> success(): Msg<T> {
            return success("", null)
        }

        fun <T> success(memo: String): Msg<T> {
            return success(memo, null)
        }

        fun <T> success(result: T): Msg<T> {
            return success("", result)
        }

        private fun <T> success(memo: String, result: T?): Msg<T> {
            val tMsg = Msg<T>()
            tMsg.status = SUCCESS_CODE
            tMsg.memo = memo
            tMsg.result = result
            return tMsg
        }

        fun <T> error(): Msg<T> {
            return error("", null)
        }

        fun <T> error(memo: String): Msg<T> {
            return error(memo, null)
        }

        fun <T> error(memo: String, result: T?): Msg<T> {
            val tMsg = Msg<T>()
            tMsg.status = ERROR_CODE
            tMsg.memo = memo
            tMsg.result = result
            return tMsg
        }
    }
}
