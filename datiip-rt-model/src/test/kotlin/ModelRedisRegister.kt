import com.datiip.rt.util.HttpClient
import jdk.nashorn.internal.parser.JSONParser
import scala.util.parsing.json.JSON
import scala.util.parsing.json.JSONObject

/**
 * created by Xiao Zeng on 2020/4/27
 */
fun main() {
    val model = "{\n" +
        "    \"id\": \"redisValueKeyAsync\",\n" +
        "    \"name\": \"redisValueKeyAsync\",\n" +
        "    \"parallelism\": 2,\n" +
        "    \"diversion\": [\n" +
        "    ],\n" +
        "    \"inlets\": [\n" +
        "        {\n" +
        "            \"name\": \"inlet1\",\n" +
        "            \"type\": \"diversion-inlet\",\n" +
        "            \"parallelism\": 2,\n" +
        "            \"resources\": [\n" +
        "                \"R-440100-1000000017\"\n" +
        "            ]\n" +
        "        },\n" +
        "        {\n" +
        "            \"name\": \"inlet2\",\n" +
        "            \"type\": \"diversion-inlet\",\n" +
        "            \"parallelism\": 2,\n" +
        "            \"resources\": [\n" +
        "                \"R-440100-1000000018\"\n" +
        "            ]\n" +
        "        }\n" +
        "    ],\n" +
        "    \"runlets\": [\n" +
        "        {\n" +
        "            \"name\": \"runlet1\",\n" +
        "            \"type\": \"dataflow\",\n" +
        "            \"parallelism\": 2,\n" +
        "            \"depends\": [\n" +
        "                {\n" +
        "                    \"name\": \"inlet1\",\n" +
        "                    \"stream\": \"R-440100-1000000017\"\n" +
        "                }\n" +
        "            ],\n" +
        "            \"functors\": [\n" +
        "                {\n" +
        "                    \"name\": \"redisValueKeyAsync\",\n" +
        "                    \"functor\": \"redisValueKeyAsync\",\n" +
        "                    \"depends\": [\n" +
        "                        {\n" +
        "                            \"name\": \"inlet1\",\n" +
        "                            \"stream\": \"R-440100-1000000017\"\n" +
        "                        }\n" +
        "                    ],\n" +
        "                    \"properties\": {\n" +
        "                        \"conditionColumns\": [\"ci\"],\n" +
        "                        \"keyPrefix\": \"R-440100-1000000017\",\n" +
        "                        \"keySeperator\": \"@\",\n" +
        "                        \"clusterEnabled\": \"false\",\n" +
        "                        \"hosts\": \"192.192.185.63:6379\",\n" +
        "                        \"cacheExpire\": \"3000\",\n" +
        "                        \"cacheCapacity\": \"100000\",\n" +
        "                        \"failCacheExpire\": \"600\",\n" +
        "                        \"forceOverwrite\": \"false\",\n" +
        "                        \"timeOut\": \"3\",\n" +
        "                        \"timeUnit\": \"MINUTES\",\n" +
        "                        \"capacity\":\"100\"\n" +
        "                    }\n" +
        "                }\n" +
        "            ]\n" +
        "        }\n" +
        "    ],\n" +
        "    \"outlets\": [\n" +
        "        {\n" +
        "            \"name\": \"outlet1\",\n" +
        "            \"parallelism\": 2,\n" +
        "            \"datalakeID\": \"globalOracle\",\n" +
        "            \"tableName\": \"tb_RedisKeyValueAsync\",\n" +
        "            \"depends\": {\n" +
        "                \"name\": \"runlet1\",\n" +
        "                \"stream\": \"redisValueKeyAsync\"\n" +
        "            }\n" +
        "        }\n" +
        "    ]\n" +
        "}\n"
    val response = HttpClient.put("http://localhost:8081/models/redisValueKeyAsync", model)
    println(response)
}
