import com.datiip.rt.common.netty.protocol.ModelMessageOfMission
import com.datiip.rt.vo.request.ModelVo
import com.fasterxml.jackson.databind.DeserializationFeature
import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.databind.node.ObjectNode
import com.fasterxml.jackson.module.kotlin.registerKotlinModule
import org.slf4j.LoggerFactory
import java.util.*

object CastTest {
    @JvmStatic
    fun main(args: Array<String>) {
//        val logger = LoggerFactory.getLogger(CastTest::class.java)
//        val data: MutableMap<String, Any> = mutableMapOf()
//        data["time_agg"] = 5
//        val value: Long? = data["time_agg"] as Long?
//        println(value)
//        val logger = LoggerFactory.getLogger(CastTest::class.java)
//        val str = "{\"id\":\"voiceMerge\",\"modelID\":\"voiceMerge\",\"option\":\"add\",\"runlets\":[{\"name\":\"vm-runlet\",\"functors\":[{\"name\":\"voiceMerge\",\"functor\":\"voiceMerge\",\"properties\":{\"time_agg\":5}}]}]}"
//
//        try {
//            val objectMapper = ObjectMapper().registerKotlinModule()
//                .disable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)
//            val modelMission = objectMapper.readValue(str, ModelMessageOfMission::class.java)
//            when (modelMission.option) {
//                "add" -> {
//                    modelMission.runlets.find {
//                        it.name == "vm-runlet"
//                    }?.apply {
//                        functors.firstOrNull {
//                            it.functor == "voiceMerge"
//                        }?.apply {
//                            logger.info("before time_agg=" + this.properties["time_agg"])
//                            logger.info("this.properties[time_agg] is int = " + (this.properties["time_agg"] is Int))
//                            val timeAgg : Long? = this.properties["time_agg"] as Long?
//                            logger.info("after timeAgg=" + timeAgg)
//                        }
//                    }
//                }
//                "delete" -> {
//
//                }
//            }
//        } catch (e: Exception) {
//            logger.error(org.apache.commons.lang.exception.ExceptionUtils.getStackTrace(e))
//            e.printStackTrace()
//        }

        val str = "12345|++|asbda|++|cdes"
        val strArr = str.split("|++|")
        println(Arrays.asList(strArr))
    }
}
