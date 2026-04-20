import com.datiip.rt.util.HttpClient

/**
 * created by Xiao Zeng on 2020/4/27
 */
fun main() {
    val model = "{\n" +
        "    \"id\": \"voiceSplitCorrelation3min\",\n" +
        "    \"name\": \"voiceSplitCorrelation\",\n" +
        "    \"parallelism\": 2,\n" +
        "    \"macroJson\":\"\",\n" +
        "    \"diversion\": [\n" +
        "    ],\n" +
        "    \"inlets\": [\n" +
        "        {\n" +
        "            \"name\": \"inlet1\",\n" +
        "            \"type\": \"diversion-inlet\",\n" +
        "            \"parallelism\": 2,\n" +
        "            \"resources\": [\n" +
        "                \"R-440100-1000000426\"\n" +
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
        "                    \"stream\": \"R-440100-1000000426\"\n" +
        "                }\n" +
        "            ],\n" +
        "            \"functors\": [\n" +
        "                {\n" +
        "                    \"name\": \"func-1\",\n" +
        "                    \"functor\": \"filter\",\n" +
        "                    \"depends\": [\n" +
        "                        {\n" +
        "                            \"name\": \"inlet1\",\n" +
        "                            \"stream\": \"R-440100-1000000426\"\n" +
        "                        }\n" +
        "                    ],\n" +
        "                    \"properties\": {\n" +
        "                        \"rules\": [\n" +
        "                            {\n" +
        "                                \"criteria_and\": [\n" +
        "                                    {\n" +
        "                                        \"name\": \"filterRule1\",\n" +
        "                                        \"functor\": \"NotEmpty\",\n" +
        "                                        \"inColumns\": [\n" +
        "                                            \"voice_keya\"\n" +
        "                                        ],\n" +
        "                                        \"properties\": {\n" +
        "                                        }\n" +
        "                                    }\n" +
        "                                ]\n" +
        "                            }\n" +
        "                        ]\n" +
        "                    }\n" +
        "                }\n" +
        "            ],\n" +
        "            \"metricEnable\": true\n" +
        "        },\n" +
        "        {\n" +
        "            \"name\": \"runlet2\",\n" +
        "            \"type\": \"dataflow\",\n" +
        "            \"parallelism\": 2,\n" +
        "            \"depends\": [\n" +
        "                {\n" +
        "                    \"name\": \"inlet1\",\n" +
        "                    \"stream\": \"R-440100-1000000426\"\n" +
        "                }\n" +
        "            ],\n" +
        "            \"functors\": [\n" +
        "                {\n" +
        "                    \"name\": \"func-2\",\n" +
        "                    \"functor\": \"filter\",\n" +
        "                    \"depends\": [\n" +
        "                        {\n" +
        "                            \"name\": \"inlet1\",\n" +
        "                            \"stream\": \"R-440100-1000000426\"\n" +
        "                        }\n" +
        "                    ],\n" +
        "                    \"properties\": {\n" +
        "                        \"rules\": [\n" +
        "                            {\n" +
        "                                \"criteria_and\": [\n" +
        "                                    {\n" +
        "                                        \"name\": \"filterRule1\",\n" +
        "                                        \"functor\": \"NotEmpty\",\n" +
        "                                        \"inColumns\": [\n" +
        "                                            \"voice_keyb\"\n" +
        "                                        ],\n" +
        "                                        \"properties\": {\n" +
        "                                        }\n" +
        "                                    }\n" +
        "                                ]\n" +
        "                            }\n" +
        "                        ]\n" +
        "                    }\n" +
        "                }\n" +
        "            ],\n" +
        "            \"metricEnable\": true\n" +
        "        },\n" +
        "        {\n" +
        "            \"name\": \"runlet3\",\n" +
        "            \"type\": \"dataflow\",\n" +
        "            \"parallelism\": 2,\n" +
        "            \"depends\": [\n" +
        "                {\n" +
        "                    \"name\": \"runlet1\",\n" +
        "                    \"stream\": \"filter\"\n" +
        "                },\n" +
        "                {\n" +
        "                    \"name\": \"runlet2\",\n" +
        "                    \"stream\": \"filter\"\n" +
        "                }\n" +
        "            ],\n" +
        "            \"functors\": [\n" +
        "                {\n" +
        "                    \"name\": \"voiceSplitCorrelation\",\n" +
        "                    \"functor\": \"voiceSplitCorrelation\",\n" +
        "\t\t\t\t\t\"depends\": [\n" +
        "\t\t\t\t\t\t{\n" +
        "\t\t\t\t\t\t\t\"name\": \"runlet1\",\n" +
        "\t\t\t\t\t\t\t\"stream\": \"filter\"\n" +
        "\t\t\t\t\t\t},\n" +
        "\t\t\t\t\t\t{\n" +
        "\t\t\t\t\t\t\t\"name\": \"runlet2\",\n" +
        "\t\t\t\t\t\t\t\"stream\": \"filter\"\n" +
        "\t\t\t\t\t\t}\n" +
        "\t\t\t\t\t],\n" +
        "                    \"properties\": {\n" +
        "                        \"windowSize\":\"3\",\n" +
        "                        \"timeUnit\":\"MINUTES\",\n" +
        "\t\t\t\t\t\t\"timeColumnA\":\"log_ts\",\n" +
        "\t\t\t\t\t\t\"timeColumnB\":\"log_ts\",\n" +
        "                        \"conditionColumns\": [\n" +
        "                            {\n" +
        "                                \"stream\": \"filter\",\n" +
        "                                \"columns\": [\"sid\",\"voice_seq\"]\n" +
        "                            },\n" +
        "                            {\n" +
        "                                \"stream\": \"filter\",\n" +
        "                                \"columns\": [\"sid\",\"voice_seq\"]\n" +
        "                            }\n" +
        "                        ]\n" +
        "                    }\n" +
        "                }\n" +
        "            ]\n" +
        "        }\n" +
        "    ],\n" +
        "    \"outlets\": [\n" +
        "        {\n" +
        "            \"name\": \"outlet1\",\n" +
        "            \"parallelism\": 2,\n" +
        "            \"datalakeID\": \"TeligenKafka_39ca8ea805714664a97024827ca8567d\",\n" +
        "            \"tableName\": \"rtw_result_output\",\n" +
        "            \"depends\": {\n" +
        "                \"name\": \"runlet3\",\n" +
        "                \"stream\": \"voiceSplitCorrelation\"\n" +
        "            }\n" +
        "        }\n" +
        "    ],\n" +
        "    \"perParams\": {\n" +
        "        \"modelID\": \"voiceSplitCorrelation3min\",\n" +
        "        \"jm\": 1024,\n" +
        "        \"tm\": 1024,\n" +
        "        \"containerNum\": 1,\n" +
        "        \"slot\": 3,\n" +
        "        \"queue\": \"default\",\n" +
        "        \"appName\": \"yarn_session_voiceSplitCorrelation3min\"\n" +
        "    }\n" +
        "}"
    val response = HttpClient.put("http://localhost:8083/models/voiceSplitCorrelation3min", model)
    println(response)
}
