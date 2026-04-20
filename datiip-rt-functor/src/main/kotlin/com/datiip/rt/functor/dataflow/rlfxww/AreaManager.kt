package com.datiip.rt.functor.dataflow.rlfxww

import com.datiip.rt.functor.dataflow.inout.Cgi
import com.datiip.rt.functor.dataflow.inout.Coord
import org.apache.commons.collections.CollectionUtils
import java.io.Serializable
import java.util.concurrent.ConcurrentHashMap
import java.util.function.Consumer

class AreaManager : Serializable {
    private val SIMPLE_CODE_PRECISION = 100
    private val cgiAreaIdMap: ConcurrentHashMap<String, MutableSet<String>> = ConcurrentHashMap()
    private val coordAreaIdMap: ConcurrentHashMap<String, MutableSet<String>> = ConcurrentHashMap()

    fun addCgiArea(areaId: String, cgis: Set<Cgi>) {
        cgis.forEach(Consumer<Cgi> { cgi: Cgi ->
            val areaIds: MutableSet<String> = cgiAreaIdMap.computeIfAbsent(cgi.toString()) { HashSet() }
            areaIds.add(areaId)
        })
    }

    fun addCoordArea(areaId: String, bounds: Bounds) {
        val coordSet = getSimpleCodes(bounds)
        if (CollectionUtils.isEmpty(coordSet)) {
            return
        }
        coordSet.forEach(Consumer { code: String? ->
            val set: MutableSet<String> = coordAreaIdMap.computeIfAbsent(code.toString()) { HashSet() }
            set.add(areaId)
        })
    }

    fun removeCgiArea(areaId: String?) {
        val iterator: MutableIterator<MutableMap.MutableEntry<String, MutableSet<String>>> = cgiAreaIdMap.entries.iterator()
        while (iterator.hasNext()) {
            val entry = iterator.next()
            entry.value.remove(areaId)
            if (entry.value.isEmpty()) {
                iterator.remove()
            }
        }
    }

    fun removeCoordArea(areaId: String?) {
        val iterator: MutableIterator<MutableMap.MutableEntry<String, MutableSet<String>>> = coordAreaIdMap.entries.iterator()
        while (iterator.hasNext()) {
            val entry = iterator.next()
            entry.value.remove(areaId)
            if (entry.value.isEmpty()) {
                iterator.remove()
            }
        }
    }

    fun getAreasByCgi(cgi: String): MutableSet<String>? {
        return cgiAreaIdMap[cgi]
    }

    fun getAreaByCoord(coord: Coord): MutableSet<String>? {
        val code: String = ((coord.longitude * SIMPLE_CODE_PRECISION).toInt()).toString() + "_" + (coord.latitude * SIMPLE_CODE_PRECISION) as Int
        return coordAreaIdMap[code]
    }

    private fun getSimpleCodes(bounds: Bounds): Set<String> {
        val codes: MutableSet<String> = HashSet()
        val left = (bounds.left * SIMPLE_CODE_PRECISION).toInt()
        val right = (bounds.right * SIMPLE_CODE_PRECISION).toInt()
        val top = (bounds.top * SIMPLE_CODE_PRECISION).toInt()
        val bottom = (bounds.bottom * SIMPLE_CODE_PRECISION).toInt()
        for (lon in left..right) {
            for (lat in bottom..top) {
                codes.add(lon.toString() + "_" + lat)
            }
        }
        return codes
    }

    fun getCgiCount(): Int {
        return cgiAreaIdMap.size
    }

    fun getCoordCount(): Int {
        return coordAreaIdMap.size
    }


}
