package com.datiip.rt.common.geo

import org.slf4j.LoggerFactory
import java.io.BufferedReader
import java.io.File
import java.io.FileInputStream
import java.io.InputStream
import java.nio.charset.Charset
import java.util.Date

/**
 * 保存每个省市的边界经纬度，用于判断一个经纬度地址所属的省市
 *
 */
object ProvinceCode2CityCode {

    private val logger = LoggerFactory.getLogger(ProvinceCode2CityCode::class.java)

    private var provinceCodeBordersMap = mutableMapOf<String, List<CodesBorders>>()
    private var isOpen = false
    private val lock = Object()

    private var modifyTime = 0L
    private var checkTime = 0L

    private const val checkPeriodSec = 10
    private const val defaultCharset = "UTF-8"
    private const val defaultCsplit = "#"

    /**
     * dictionary的数据来源自rtw库的tb_map_borders表，SQL：
     * select t.PROVINCE, t.BORDERS, t.CITYCODE from tb_map_borders t where t.LEVELTYPE='city'
     */
    fun openIfNecessary(
        dictionaryName: String,
        inCharset: String = defaultCharset,
        csplit: String = defaultCsplit
    ): Boolean = synchronized(lock) {
        // 定时检查一次文件是否更新，若更新则重新加载
        // 首次调用会立即加载
        val newCheckTime = Date().time
        val needToCheck = newCheckTime - checkTime >= checkPeriodSec * 1000
        if (needToCheck) {
            checkTime = newCheckTime
            val dictPath = System.getProperty("river.dictionary.path") + File.separator + dictionaryName
            val dictFile = File(dictPath)
            if (dictFile.exists() && dictFile.isFile) {
                val newModifyTime = dictFile.lastModified()
                if (modifyTime != newModifyTime) {
                    modifyTime = newModifyTime
                    isOpen = open(dictFile, inCharset, csplit)
                }
            } else {
                logger.error("Code table file=$dictPath does not exist or is not a file.")
                isOpen = false
            }
        }

        return isOpen
    }

    private fun open(
        dictFile: File,
        inCharset: String = defaultCharset,
        csplit: String = defaultCsplit
    ): Boolean {
        var inputStream: InputStream? = null
        var reader: BufferedReader? = null

        return try {
            // 1、打开字典文件输入流
            inputStream = FileInputStream(dictFile)

            // 2、读取每行字典记录
            reader = inputStream.bufferedReader(Charset.forName(inCharset))
            val splitRegex = csplit.toRegex()
            val codesBordersList = mutableListOf<CodesBorders>()
            reader.lines().forEach { line ->
                if (line.isNotBlank() && !line.startsWith("#")) {
                    val columns = line.trim().split(splitRegex)
                    if (columns.size == 3) {
                        codesBordersList.add(CodesBorders(columns[0], parseBorders(columns[1]), columns[2]))
                    } else {
                        logger.warn("Wrong dict record: $line, column size must larger than 2")
                    }
                }
            }
            provinceCodeBordersMap = codesBordersList.groupBy { it.provinceCode } as HashMap
            logger.info(
                "Loaded ProvinceCode2CityCode, file=${dictFile.name}, " +
                    "record size=${codesBordersList.size}, map size = ${provinceCodeBordersMap.size}"
            )
            true
        } catch (e: Exception) {
            logger.error("Open ProvinceCode2CityCode failed", e)
            false
        } finally {
            reader?.close()
            inputStream?.close()
        }
    }

    /**
     * bordersStr格式举例：
     * [106.961507,39.054364;106.961863,39.054341;106.962514,39.054150]
     */
    private fun parseBorders(bordersStr: String): MutableList<Gps> {
        val borders = mutableListOf<Gps>()
        // 替换'['和']'字符
        val lonLatGroups = bordersStr
            .replace("[", "")
            .replace("]", "")
            .split(";")
        if (!lonLatGroups.isNullOrEmpty()) {
            lonLatGroups.forEach {
                val lonLatPair = it.split(",")
                if (lonLatPair.size == 2) {
                    // 经纬度不允许转换失败
                    val lon = lonLatPair[0].toDoubleOrNull()!!
                    val lat = lonLatPair[1].toDoubleOrNull()!!
                    borders.add(Gps(lat, lon))
                } else {
                    logger.warn("Wrong lon&lat record=$it")
                }
            }
        }
        return borders
    }

    private data class CodesBorders(
        val provinceCode: String,
        val borders: List<Gps>,
        val cityCode: String
    )

    fun searchCityCodeByProvinceCodeAndGeo(provinceCode: String?, lonStr: String?, latStr: String?): String? {
        val provinceCodeSize = provinceCode?.length ?: -1
        // 取前两位作为省份编码
        val shortProvinceCode = when {
            provinceCodeSize > 2 -> provinceCode?.substring(0, 2)
            provinceCodeSize == 2 -> provinceCode
            else -> return null
        }

        val lon = lonStr?.toDoubleOrNull() ?: return null
        val lat = latStr?.toDoubleOrNull() ?: return null
        val point = Gps(lat, lon)

        val codesBordersList = provinceCodeBordersMap[shortProvinceCode]
        codesBordersList?.forEach {
            if (containsPoint(point, it.borders)) {
                return it.cityCode
            }
        }
        return null
    }

    /**
     * 判断point是否在边界coords内
     */
    private fun containsPoint(point: Gps, coords: List<Gps>): Boolean {
        val px = point.lon
        val py = point.lat

        var x1: Double
        var y1: Double
        var x2: Double
        var y2: Double
        var cx: Double
        var crosses = 0

        val numSeg = coords.size - 1
        for (index in 0 until numSeg) {
            val start = coords[index]
            x1 = start.lon
            y1 = start.lat

            val end = coords[index + 1]
            x2 = end.lon
            y2 = end.lat

            if (y1 == y2) {
                // horizontal edge
                if (py == y1) {
                    // point on horizontal line
                    if (x1 <= x2 && (px in x1..x2) || // right or vert
                        x1 >= x2 && (px in x2..x1) // left or vert
                    ) {
                        // point on edge
                        crosses = -1
                        break
                    }
                }
                // ignore other horizontal edges
                continue
            }

            cx = getX(py, x1, y1, x2, y2)
            if (cx == px) {
                // point on line
                if (y1 < y2 && (py in y1..y2) || // upward
                    y1 > y2 && (py in y2..y1) // downward
                ) {
                    // point on edge
                    crosses = -1
                    break
                }
            }
            if (cx <= px) {
                // no crossing to the right
                continue
            }
            if (x1 != x2 && (cx < Math.min(x1, x2) || cx > Math.max(x1, x2))) {
                // no crossing
                continue
            }
            if (y1 < y2 && (py >= y1 && py < y2) || // upward
                y1 > y2 && (py < y1 && py >= y2) // downward
            ) {
                crosses++
            }
        }

        return crosses % 2 != 0
    }

    private fun getX(y: Double, x1: Double, y1: Double, x2: Double, y2: Double): Double {
        return (((x1 - x2) * y) + ((x2 * y1) - (x1 * y2))) / (y1 - y2)
    }

}
