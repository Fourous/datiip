import com.datiip.rt.core.MiddleModelJobHandler
import com.datiip.rt.vo.request.MiddleModelVo
import com.fasterxml.jackson.databind.DeserializationFeature
import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.module.kotlin.registerKotlinModule

/**
 * created by Xiao Zeng on 2020/10/26
 */

fun main() {
    val middleModelJson = "{\t\n" +
        "\t\"targetRunletName\": \"runlet1\",\n" +
        "\t\"targetStreamName\": \"filter\",\n" +
        "\t\"inlets\": [\n" +
        "\t\t{\n" +
        "\t\t\t\"name\": \"inlet1\",\n" +
        "\t\t\t\"type\": \"diversion-inlet\",\n" +
        "\t\t\t\"parallelism\": 2,\n" +
        "\t\t\t\"resources\": [\n" +
        "\t\t\t\t\"R-440100-1000000004\"\n" +
        "\t\t\t]\n" +
        "\t\t}\n" +
        "\t],\n" +
        "\t\"runlets\": [\n" +
        "\t\t{\n" +
        "\t\t\t\"name\": \"runlet1\",\n" +
        "\t\t\t\"type\": \"dataflow\",\n" +
        "\t\t\t\"parallelism\": 2,\n" +
        "\t\t\t\"depends\": [\n" +
        "\t\t\t\t{\n" +
        "\t\t\t\t\t\"name\": \"inlet1\",\n" +
        "\t\t\t\t\t\"stream\": \"R-440100-1000000004\"\n" +
        "\t\t\t\t}\n" +
        "\t\t\t],\n" +
        "\t\t\t\"functors\": [\n" +
        "\t\t\t\t{\n" +
        "\t\t\t\t\t\"name\": \"filter\",\n" +
        "\t\t\t\t\t\"functor\": \"filter\",\n" +
        "\t\t\t\t\t\"depends\": [\n" +
        "\t\t\t\t\t\t{\n" +
        "\t\t\t\t\t\t\t\"name\": \"inlet1\",\n" +
        "\t\t\t\t\t\t\t\"stream\": \"R-440100-1000000004\"\n" +
        "\t\t\t\t\t\t}\n" +
        "\t\t\t\t\t],\n" +
        "\t\t\t\t\t\"properties\": {\n" +
        "\t\t\t\t\t\t\"rules\": [\n" +
        "\t\t\t\t\t\t\t{\n" +
        "\t\t\t\t\t\t\t\t\"criteria_or\": [\n" +
        "\t\t\t\t\t\t\t\t\t{\n" +
        "\t\t\t\t\t\t\t\t\t\t\"name\": \"rule1\",\n" +
        "\t\t\t\t\t\t\t\t\t\t\"functor\": \"StartWith\",\n" +
        "\t\t\t\t\t\t\t\t\t\t\"inColumns\": [\n" +
        "\t\t\t\t\t\t\t\t\t\t\t\"imsi\"\n" +
        "\t\t\t\t\t\t\t\t\t\t],\n" +
        "\t\t\t\t\t\t\t\t\t\t\"properties\": {\n" +
        "\t\t\t\t\t\t\t\t\t\t\t\"value\": \"118\"\n" +
        "\t\t\t\t\t\t\t\t\t\t}\n" +
        "\t\t\t\t\t\t\t\t\t}\n" +
        "\t\t\t\t\t\t\t\t]\n" +
        "\t\t\t\t\t\t\t}\n" +
        "\t\t\t\t\t\t]\n" +
        "\t\t\t\t\t}\n" +
        "\t\t\t\t}\n" +
        "\t\t\t]\n" +
        "\t\t}\n" +
        "\t]\n" +
        "}"
    val objectMapper = ObjectMapper().registerKotlinModule()
        .disable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)
    val middleModelVo = objectMapper.readValue(middleModelJson, MiddleModelVo::class.java)
    val columns = MiddleModelJobHandler(middleModelVo).getMiddleResultColumns()
    println(columns)
}
