package com.datiip.rt.functor.dataflow.rlfxww

import com.datiip.rt.functor.dataflow.inout.Coord

object DirectionUtils {
    /**
     * 计算用户坐标所在的扇区，扇区号为0-7，从正北方向开始，顺时针方向从0依次递增，扇区号为9表示未知方向
     *
     * @param pointA
     * @param pointB
     * @return
     */
    fun getDirection(pointA: Coord, pointB: Coord?): Int {
        if (pointB == null || pointB.longitude < 0.0001 || pointB.longitude < 0.0001) {
            return RLFXWWConstants.Direction.UNKNOWN
        }
        val angle = getAngle(pointA, pointB)
        return getDirection(angle)
    }

    /**
     * 计算区域中心点和用户坐标的连线（直线AB）与正北方向的夹角
     *
     * @param pointA 区域中心点坐标
     * @param pointB 用户坐标
     * @return
     */
    private fun getAngle(pointA: Coord, pointB: Coord): Double {
        val A = MyLatLng(pointA.longitude, pointA.latitude)
        val B = MyLatLng(pointB.longitude, pointB.latitude)
        val dx = (B.m_RadLo - A.m_RadLo) * A.Ed
        val dy = (B.m_RadLa - A.m_RadLa) * A.Ec
        var angle = 0.0
        angle = Math.atan(Math.abs(dx / dy)) * 180.0 / Math.PI
        val dLo: Double = pointB.longitude - pointA.longitude
        val dLa: Double = pointB.latitude - pointA.latitude
        return if (dLo >= 0 && dLa > 0) angle else if (dLo > 0 && dLa <= 0) {
            180.0 - angle
        } else if (dLo <= 0 && dLa < 0) 180.0 + angle else 360.0 - angle
    }

    /**
     * 获取点所在的区域
     *
     * @param angle 点与圆心的角度
     * @return 点所在的区域
     */
    fun getDirection(angle: Double): Int {
        var angle = angle
        angle = (angle + 22.5) % 360 //纠正角度方向
        return if (angle < 45) RLFXWWConstants.Direction.NORTH else if (angle < 90) RLFXWWConstants.Direction.NORTHEAST else if (angle < 135) RLFXWWConstants.Direction.EAST else if (angle < 180) RLFXWWConstants.Direction.SOUTHEST else if (angle < 225) RLFXWWConstants.Direction.SOUTH else if (angle < 270) RLFXWWConstants.Direction.SOUTHWEST else if (angle < 315) RLFXWWConstants.Direction.WEST else RLFXWWConstants.Direction.NORTHWEST
    }

    private class MyLatLng(var m_Longitude: Double, var m_Latitude: Double) {
        var m_RadLo: Double
        var m_RadLa: Double
        var Ec: Double
        var Ed: Double

        companion object {
            const val Rc = 6378137.0
            const val Rj = 6356725.0
        }

        init {
            m_RadLo = m_Longitude * Math.PI / 180.0
            m_RadLa = m_Latitude * Math.PI / 180.0
            Ec = Rj + (Rc - Rj) * (90.0 - m_Latitude) / 90.0
            Ed = Ec * Math.cos(m_RadLa)
        }
    }
}
