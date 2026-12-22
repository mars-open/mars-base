/*
 * MARS Base - Maintenance Applications for Railway Systems
 *
 * Copyright © 2026 zzeekk (<zach.kull@gmail.com>)
 *
 * This program is free software: you can redistribute it and/or modify
 * it under the terms of the GNU General Public License as published by
 * the Free Software Foundation, either version 3 of the License, or
 * (at your option) any later version.
 *
 * This program is distributed in the hope that it will be useful,
 * but WITHOUT ANY WARRANTY; without even the implied warranty of
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
 * GNU General Public License for more details.
 *
 * You should have received a copy of the GNU General Public License
 * along with this program. If not, see <http://www.gnu.org/licenses/>.
 */
package net.mars.open.pp

import net.mars.open.pp.utils.GeometryCalcUtils.{calcAzimuth, calcCircumRadius}
import org.locationtech.jts.geom.{CoordinateXYZM, GeometryFactory, PrecisionModel}
import org.scalatest.funsuite.AnyFunSuite

class NodeTransformerTest extends AnyFunSuite {

  val lv95GeomFactory = new GeometryFactory(new PrecisionModel(), 2056)

  def point(x: Double, y: Double, z: Double, m: Double) = lv95GeomFactory.createPoint(new CoordinateXYZM(x, y, z, m))

  val nodeTransformer = new NodeTransformer()

  /** Create an edge starting at the origin in direction of the given point. */
  private def edgeTowards(uuidEdge: String, x: Double, y: Double): EdgeRef = {
    val pCenter = point(0, 0, 0, 0)
    val p1 = point(x, y, 0, 0)
    val azimuth = calcAzimuth(pCenter.getCoordinate, p1.getCoordinate).toFloat
    EdgeRef(NodePoint("p", pCenter, p1, azimuth, radius = None, chord_length = None, end = false, src_id = None), uuidEdge, edge_length = 25)
  }

  test("Assign side 0 to dead end") {
    assert(nodeTransformer.assignNodeSides(Seq(edgeTowards("e1", 1, 0))).contains(Seq(EdgeMapping("e1", 0, None, None, None))))
  }

  test("Assign different sides to two connected edges, independent of input order") {
    val edges = Seq(edgeTowards("e1", -1, 0), edgeTowards("e2", 1, 0.2))
    val expected = Seq(EdgeMapping("e1", 0, None, None, None), EdgeMapping("e2", 1, None, None, None))
    assert(nodeTransformer.assignNodeSides(edges).contains(expected))
    assert(nodeTransformer.assignNodeSides(edges.reverse).contains(expected))
  }

  test("Assign no sides to two edges leaving in the same direction") {
    assert(nodeTransformer.assignNodeSides(Seq(edgeTowards("e1", 1, 0), edgeTowards("e2", 1, 0.5))).isEmpty)
  }

  test("Classify simply right switch") {
    // in LV95 coordinates, where x is east-west and y is south-north (e.g. y is increasing in north direction)

    val pCenter = point(0, 0, 0, 0)
    val p1 = point(-1, 0, 0, 0)
    val p21 = point(1, 0, 0, 0)
    val p22 = point(1, 1, 0, 0)
    val e1 = EdgeRef(
      NodePoint("p", pCenter, p1, calcAzimuth(pCenter.getCoordinate, p1.getCoordinate).toFloat, radius = None, chord_length = None, end = true, src_id = None),
      uuid_edge = "e1", edge_length = 25
    )
    val e2main = EdgeRef(
      NodePoint("p", pCenter, p21, calcAzimuth(pCenter.getCoordinate, p21.getCoordinate).toFloat, radius = None, chord_length = None, end = true, src_id = None),
      uuid_edge = "e21", edge_length = 30
    )
    val e2turnout = EdgeRef(
      NodePoint("p", pCenter, p22, calcAzimuth(pCenter.getCoordinate, p22.getCoordinate).toFloat, radius = calcCircumRadius(p1.getCoordinate, pCenter.getCoordinate, p22.getCoordinate).map(_.toInt), chord_length = Some(p1.distance(p22)).map(_.toFloat), end = false, src_id = None),
      uuid_edge = "e22", edge_length = 30
    )
    val (switch, edgeMapping) = nodeTransformer.classifySimpleSwitch(Seq(e1, e2main, e2turnout), "1").get
    val switchExpected = SwitchType("SS", Some("L"), Some(1))
    assert(switch == switchExpected)
    val edgeMappingExpected = Seq(
      EdgeMapping("e1", 0, None, None, None),
      EdgeMapping("e21", 1, Some(10.0), Some(30.0), Some(true)),
      EdgeMapping("e22", 1, Some(0.0), Some(20.0), Some(false))
    )
    assert(edgeMapping == edgeMappingExpected)
  }

  test("Classify symmetric switch") {

    val pCenter = point(0, 0, 0, 0)
    val p1 = point(-1, 0, 0, 0)
    val p21 = point(1, -0.5, 0, 0)
    val p22 = point(1, 0.55, 0, 0)
    val e1 = EdgeRef(
      NodePoint("p", pCenter, p1, calcAzimuth(pCenter.getCoordinate, p1.getCoordinate).toFloat, radius = None, chord_length = None, end = true, src_id = None),
      uuid_edge = "e1", edge_length = 25
    )
    val e2main = EdgeRef(
      NodePoint("p", pCenter, p21, calcAzimuth(pCenter.getCoordinate, p21.getCoordinate).toFloat, radius = None, chord_length = None, end = true, src_id = None),
      uuid_edge = "e21", edge_length = 30
    )
    val e2turnout = EdgeRef(
      NodePoint("p", pCenter, p22, calcAzimuth(pCenter.getCoordinate, p22.getCoordinate).toFloat, radius = calcCircumRadius(p1.getCoordinate, pCenter.getCoordinate, p22.getCoordinate).map(_.toInt), chord_length = Some(p1.distance(p22)).map(_.toFloat), end = false, src_id = None),
      uuid_edge = "e22", edge_length = 30
    )

    val (switch, edgeMapping) = nodeTransformer.classifySimpleSwitch(Seq(e1, e2main, e2turnout), "1").get

    val switchExpected = SwitchType("SS", Some("RL"), Some(2))
    assert(switch == switchExpected)

    val edgeMappingExpected = Seq(
      EdgeMapping("e1", 0, None, None, None),
      EdgeMapping("e21", 1, Some(10.0), Some(30.0), Some(true)),
      EdgeMapping("e22", 1, Some(0.0), Some(20.0), Some(false))
    )
    assert(edgeMapping == edgeMappingExpected)
  }


  test("Classify curve left switch") {

    val pCenter = point(0, 0, 0, 0)
    val p1 = point(-1, 0, 0, 0)
    val p21 = point(1, -0.5, 0, 0)
    val p22 = point(1, -1.5, 0, 0)
    val e1 = EdgeRef(
      NodePoint("p", pCenter, p1, calcAzimuth(pCenter.getCoordinate, p1.getCoordinate).toFloat, radius = None, chord_length = None, end = true, src_id = None),
      uuid_edge = "e1", edge_length = 25
    )
    val e2main = EdgeRef(
      NodePoint("p", pCenter, p21, calcAzimuth(pCenter.getCoordinate, p21.getCoordinate).toFloat, radius = None, chord_length = None, end = true, src_id = None),
      uuid_edge = "e21", edge_length = 30
    )
    val e2turnout = EdgeRef(
      NodePoint("p", pCenter, p22, calcAzimuth(pCenter.getCoordinate, p22.getCoordinate).toFloat, radius = calcCircumRadius(p1.getCoordinate, pCenter.getCoordinate, p22.getCoordinate).map(_.toInt), chord_length = Some(p1.distance(p22)).map(_.toFloat), end = false, src_id = None),
      uuid_edge = "e22", edge_length = 30
    )

    val (switch, edgeMapping) = nodeTransformer.classifySimpleSwitch(Seq(e1, e2main, e2turnout), "1").get

    val switchExpected = SwitchType("SS", Some("RR"), Some(1))
    assert(switch == switchExpected)

    val edgeMappingExpected = Seq(
      EdgeMapping("e1", 0, None, None, None),
      EdgeMapping("e21", 1, Some(10.0), Some(30.0), Some(true)),
      EdgeMapping("e22", 1, Some(0.0), Some(20.0), Some(false))
    )
    assert(edgeMapping == edgeMappingExpected)
  }


  test("Classify double crossing") {

    val pCenter = point(0, 0, 0, 0)
    val p11 = point(-1, 0, 0, 0)
    val p12 = point(-1, -1, 0, 0)
    val p21 = point(1, 0, 0, 0)
    val p22 = point(1, 1, 0, 0)
    val e1main = EdgeRef(
      NodePoint("p", pCenter, p11, calcAzimuth(pCenter.getCoordinate, p11.getCoordinate).toFloat, radius = None, chord_length = None, end = false, src_id = None),
      uuid_edge = "e11", edge_length = 50 // main is the longer edge than the other
    )
    val e1other = EdgeRef(
      NodePoint("p", pCenter, p12, calcAzimuth(pCenter.getCoordinate, p12.getCoordinate).toFloat, radius = None, chord_length = None, end = true, src_id = None),
      uuid_edge = "e12", edge_length = 25
    )
    val e2main = EdgeRef(
      NodePoint("p", pCenter, p21, calcAzimuth(pCenter.getCoordinate, p21.getCoordinate).toFloat, radius = None, chord_length = None, end = false, src_id = None),
      uuid_edge = "e21", edge_length = 50
    )
    val e2other = EdgeRef(
      NodePoint("p", pCenter, p22, calcAzimuth(pCenter.getCoordinate, p22.getCoordinate).toFloat, radius = None, chord_length = None, end = true, src_id = None),
      uuid_edge = "e22", edge_length = 25
    )

    val (switch, edgeMapping) = nodeTransformer.classifyDoubleSwitch(Seq(e1main, e1other,  e2main, e2other), "1").get

    val switchExpected = SwitchType("DCS", None, Some(1))
    assert(switch == switchExpected)

    val edgeMappingExpected = Seq(
      EdgeMapping("e11", 0, Some(0.0), Some(10.0), Some(true)),
      EdgeMapping("e12", 0, Some(15.0), Some(25.0), Some(false)),
      EdgeMapping("e21", 1, Some(0.0), Some(10.0), Some(true)),
      EdgeMapping("e22", 1, Some(15.0), Some(25.0), Some(false))
    )
    assert(edgeMapping == edgeMappingExpected)
  }
}
