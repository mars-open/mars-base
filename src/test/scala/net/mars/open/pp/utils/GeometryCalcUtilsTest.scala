package net.mars.open.pp.utils

import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

class GeometryCalcUtilsTest extends AnyFunSuite with Matchers {

  test("azimuth North is 0") {
    GeometryCalcUtils.calcAzimuth(new org.locationtech.jts.geom.Coordinate(0, 0), new org.locationtech.jts.geom.Coordinate(0, 1)) shouldEqual 0.0 +- 1e-10
  }

  test("azimuth East is Pi/2") {
    GeometryCalcUtils.calcAzimuth(new org.locationtech.jts.geom.Coordinate(0, 0), new org.locationtech.jts.geom.Coordinate(1, 0)) shouldEqual Math.PI/2 +- 1e-10
  }

  test("azimuth West is -Pi/2") {
    GeometryCalcUtils.calcAzimuth(new org.locationtech.jts.geom.Coordinate(0, 0), new org.locationtech.jts.geom.Coordinate(-1, 0)) shouldEqual -Math.PI/2 +- 1e-10
  }

  test("azimuth South is Pi") {
    Math.abs(GeometryCalcUtils.calcAzimuth(new org.locationtech.jts.geom.Coordinate(0, 0), new org.locationtech.jts.geom.Coordinate(0, -1))) shouldEqual Math.PI +- 1e-10
  }

}
