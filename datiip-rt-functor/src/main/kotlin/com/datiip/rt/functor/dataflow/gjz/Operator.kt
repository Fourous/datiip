package com.datiip.rt.functor.dataflow.gjz

/**
 * created by YuKang Hu on 2020/7/29
 */
enum class Operator(var token: String, var priority: Int, var opType: Int) {
    //逻辑与
    AND("&&", 30, 2),
    //逻辑或
    OR("||", 20, 2),
    //逻辑否
    NOT("&& !", 80, 2),
    //附近
    NEAR("&&", 40, 1);

    companion object {
        private val OP_RESERVE_WORD: MutableSet<String> = HashSet()

        /**
         * 判断字符串是否是合法的操作符
         *
         * @param tokenText
         * @return
         */
        fun isLegalOperatorToken(tokenText: String?): Boolean {
            return OP_RESERVE_WORD.contains(tokenText)
        }

        init {
            OP_RESERVE_WORD.add(AND.token)
            OP_RESERVE_WORD.add(OR.token)
            OP_RESERVE_WORD.add(NOT.token)
            OP_RESERVE_WORD.add(NEAR.token)
        }
    }


}
