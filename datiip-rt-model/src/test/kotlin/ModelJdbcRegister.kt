import com.datiip.rt.util.HttpClient
import jdk.nashorn.internal.parser.JSONParser
import scala.util.parsing.json.JSON
import scala.util.parsing.json.JSONObject

/**
 * created by Xiao Zeng on 2020/4/27
 */
fun main() {
    val model = "{\n" +
        "    \"id\": \"jdbcCacheAsync1\",\n" +
        "    \"name\": \"jdbcCacheAsync1\",\n" +
        "    \"parallelism\": 20,\n" +
        "    \"diversion\": [\n" +
        "    ],\n" +
        "    \"inlets\": [\n" +
        "        {\n" +
        "            \"name\": \"inlet1\",\n" +
        "            \"type\": \"diversion-inlet\",\n" +
        "            \"parallelism\": 20,\n" +
        "            \"resources\": [\n" +
        "                \"R-440100-1000000019\"\n" +
        "            ]\n" +
        "        }\n" +
        "    ],\n" +
        "    \"runlets\": [\n" +
        "        {\n" +
        "            \"name\": \"runlet1\",\n" +
        "            \"type\": \"dataflow\",\n" +
        "            \"parallelism\": 20,\n" +
        "            \"depends\": [\n" +
        "                {\n" +
        "                    \"name\": \"inlet1\",\n" +
        "                    \"stream\": \"R-440100-1000000019\"\n" +
        "                }\n" +
        "            ],\n" +
        "            \"functors\": [\n" +
        "                {\n" +
        "                    \"name\": \"jdbcAsync\",\n" +
        "                    \"functor\": \"jdbcCacheAsync\",\n" +
        "                    \"depends\": [\n" +
        "                        {\n" +
        "                            \"name\": \"inlet1\",\n" +
        "                            \"stream\": \"R-440100-1000000019\"\n" +
        "                        }\n" +
        "                    ],\n" +
        "                    \"properties\": {\n" +
        "                        \"conditionColumns\": [\n" +
        "                            {\n" +
        "                                \"stream\": \"R-440100-1000000019\",\n" +
        "                                \"columns\": [\"curarea\"]\n" +
        "                            },\n" +
        "                            {\n" +
        "                                \"stream\": \"R-440100-1000000080\",\n" +
        "                                \"columns\": [\"CURAREA\"]\n" +
        "                            }\n" +
        "                        ],\n" +
        "                        \"timeOut\": \"3\",\n" +
        "                        \"timeUnit\": \"MINUTES\",\n" +
        "\t\t\t\t\t\t\"capacity\":\"100\",\n" +
        "\t\t\t\t\t\t\"resourceID\":\"R-440100-1000000080\"\n" +
        "                    }\n" +
        "                }\n" +
        "            ]\n" +
        "        }\n" +
        "    ],\n" +
        "    \"outlets\": [\n" +
        "\t\t{\n" +
        "            \"name\": \"outlet8a69e79f7917533f0179175ba1930007\",\n" +
        "            \"parallelism\": 20,\n" +
        "            \"datalakeID\": \"TeligenKafka_e3d714260eda4c2eab3d9b19e178f83e\",\n" +
        "            \"tableName\": \"rtw_result_sun\",\n" +
        "            \"depends\": {\n" +
        "                \"name\": \"runlet1\",\n" +
        "                \"stream\": \"jdbcCacheAsync\"\n" +
        "            }\n" +
        "        }\n" +
        "\t],\n" +
        "\"macroJson\": \"\"\n" +
        "}"
    val response = HttpClient.put("http://localhost:8083/models/jdbcCacheAsync1", model)
    println(response)
}
