import com.datiip.rt.Expression.ExpressionEvaluator
import com.datiip.rt.Expression.ExpressionNode
import java.util.regex.Pattern

/**
 * created by Xiao Zeng on 2021/4/11
 */

fun main() {

    /**
     * && 且
     * || 或
     *
     */

//    val s1 = "可视化&&COUNT3(市场)&&((服务)||(工场))"
//    val s1 = "(工场||服务).*((服务)||(工场))"
    val s1 = "服务.*工具"
//    val s1 = "wtt_4g_ims.cbsis.x3voxstate||wtt_4g_lte.rpsl.x2epcstate||wtt_4g_ims.rpsi.x2imsstate"
    val s2 = "大屏的可视化设计工具云市场,云市场wtt_4g_lte.rpsl.x2epcstate为开发者、业务人员提供全面丰富wtt_4g_ims.rpsi.x2imsstate的数据、模型、服务、应用集，是四大工场产出内容的一个共享发布中心。"
    val x: MutableList<ExpressionNode> = ExpressionEvaluator.parseExpression(s1, s2) as MutableList<ExpressionNode>
    val o: Any? = ExpressionEvaluator.CalcExpression(x, s2)

    println(o)
    println(o is Boolean)


//    val compile = Pattern.compile(s1)
//    val matcher = compile.matcher(s2)
//    var count: Int = 0
//    while (matcher.find()) {
//        count++
//        var group = matcher.group()
//        println(group + count)
//    }
//    println(count)

}


