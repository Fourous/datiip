package com.datiip.rt.Expression


/**
 * 负责读取表达式生成ExpressionNode对象的类
 */
class ExpressionParser(// 当前分析的表达式
    var expression: String
) {

    // 当前读取的位置
    var position = 0

    init {
        this.expression = expression
        this.position = 0
    }

    /**
     * 读取下一个表达式节点,如果读取失败则返回null
     *
     * @return
     */
    fun readNode(): ExpressionNode? {
        val s = ExpressionNode(null)
        // 空格的位置
        var whileSpacePos = -1
        var flag = false
        val buffer = StringBuffer(10)
        while (position < expression.length) {
            val c = expression[position]
            if (c == '"') {
                flag = !flag
                if (!flag) {
                    position++
                    buffer.append(c)
                    break
                }
                if (buffer.length != 0) {
                    break
                }
            }
            if (flag) {
                position++
                buffer.append(c)
            } else {
                if (s.IsWhileSpace(c)) {
                    if (whileSpacePos >= 0 && position - whileSpacePos > 1) {
                        throw ExpressionException(
                            String.format(
                                "表达式\"%s\"在位置(%s)上的字符非法!",
                                expression,
                                position
                            )
                        )
                    }
                    whileSpacePos = if (buffer.length == 0) {
                        -1
                    } else {
                        position
                    }
                    position++
                    continue
                }
                if (buffer.length == 0 || s.IsCongener(c, buffer[buffer.length - 1])) {
                    position++
                    buffer.append(c)
                } else {
                    break
                }
                if (!s.needMoreOperator(c)) {
                    break
                }
            }
        }
        if (buffer.length == 0) {
            return null
        }
        val node = ExpressionNode(buffer.toString())
        if (node.type == ExpressionNodeType.Unknown) {
            throw ExpressionException(
                String.format(
                    "表达式\"%s\"在位置%s上的字符\"%s\"非法!", expression,
                    position - node.value?.length!!, node.value
                )
            )
        }
        return node
    }

}
