import com.alibaba.druid.pool.DruidDataSourceFactory
import com.datiip.rt.common.config.ApplicationConfig
import com.google.gson.Gson
import java.io.File
import java.io.FileInputStream
import java.nio.charset.Charset
import java.util.*

/**
 * created by Xiao Zeng on 2020/6/8
 */
fun main() {
    val result = FileInputStream(File("G:\\zengxiao\\worksapce\\DW_TB_THXWRZ.txt")).bufferedReader(Charset.forName("GBK")).use {
        it.readText()
    }
    val gson = Gson()
    @Suppress("UNCHECKED_CAST")
    val root = gson.fromJson(result, Map::class.java)["result"] as Map<String, Any>
    val resourceID = "dw_tb_thxwrz"
    val length = 200
    val format = "none"
    @Suppress("UNCHECKED_CAST")
    val columns = root["dataResourceInfoMetaList"] as List<Map<String, Any>>
    DruidDataSourceFactory.createDataSource(ApplicationConfig.modelDataSourceConfig).connection.use {
        it.autoCommit = false
        for (i in columns.indices) {
            val asJsonObject = columns[i]
            val engName = (asJsonObject["sjxbsf"] as String).toLowerCase()
            val chnName = (asJsonObject["sjxzwmc"] as String).toLowerCase()
            val type = (asJsonObject["sjxsjlx"] as String).toLowerCase()
            val prepareStatement = it.prepareStatement("insert into tb_field(field_id, resource_id, field_index, eng_name, alias_name, ch_name, type, length, field_format)\n" +
                "\tVALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)")
            prepareStatement.setString(1, UUID.randomUUID().toString())
            prepareStatement.setString(2, resourceID)
            prepareStatement.setInt(3, i)
            prepareStatement.setString(4, engName)
            prepareStatement.setString(5, engName)
            prepareStatement.setString(6, chnName)
            prepareStatement.setString(7, type)
            prepareStatement.setInt(8, length)
            prepareStatement.setString(9, format)
            prepareStatement.execute()
        }
        it.commit()
    }


}
