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

import org.scalatest.funsuite.AnyFunSuite

import java.io.ByteArrayOutputStream
import scala.util.Random

/** Tests writing PMTiles archives without Spark. */
class PMTilesWriterTest extends AnyFunSuite {

  private val metadata = """{"vector_layers":[]}"""

  private def write(tiles: Seq[(Long, Array[Byte])], tilesCompressed: Boolean = false): PMTilesTestReader = {
    val out = new ByteArrayOutputStream()
    PMTilesWriter.write(out, tiles.map(_._1).toArray, tiles.map(_._2.length).toArray, tiles.iterator.map(_._2), 15, 21, metadata, tilesCompressed)
    new PMTilesTestReader(out.toByteArray)
  }

  private def assertSameTiles(reader: PMTilesTestReader, expected: Seq[(Long, Array[Byte])]): Unit = {
    val tiles = reader.tiles
    assert(reader.nbOfTiles == expected.size)
    assert(tiles.map(_._1) == expected.map(_._1))
    assert(tiles.zip(expected).forall { case ((_, a), (_, b)) => a.sameElements(b) })
  }

  /** Expected values are created with zxy_to_tileid of Python package pmtiles. */
  test("Tile id corresponds to the reference implementation") {
    val expected = Seq(
      (0, 0L, 0L) -> 0L, (1, 0L, 0L) -> 1L, (1, 0L, 1L) -> 2L, (1, 1L, 1L) -> 3L, (1, 1L, 0L) -> 4L, (12, 3423L, 1763L) -> 19078479L,
      (15, 17000L, 11500L) -> 1269962607L, (21, 1090000L, 737000L) -> 5201764483861L, (26, 33554432L, 33554431L) -> 5254199565265578L,
      (31, 2147483647L, 0L) -> 6148914691236517204L
    )
    expected.foreach { case ((z, x, y), id) => assert(PMTilesWriter.tileId(z, x, y) == id, s"$z/$x/$y") }
    val idsZoom2 = for (x <- 0 to 3; y <- 0 to 3) yield PMTilesWriter.tileId(2, x, y)
    assert(idsZoom2 == Seq(5, 8, 9, 10, 6, 7, 12, 11, 19, 18, 13, 14, 20, 17, 16, 15))
  }

  test("Tile ids of a zoom level are a curve of adjacent tiles") {
    val z = 6
    val sorted = (for (x <- 0 until 1 << z; y <- 0 until 1 << z) yield (PMTilesWriter.tileId(z, x, y), x, y)).sortBy(_._1)
    val first = ((1L << (2 * z)) - 1) / 3
    assert(sorted.map(_._1) == (first until first + (1L << (2 * z))))
    assert(sorted.sliding(2).forall { case Seq((_, x1, y1), (_, x2, y2)) => Math.abs(x1 - x2) + Math.abs(y1 - y2) == 1 })
  }

  test("Tile outside of zoom level bounds is refused") {
    assertThrows[IllegalArgumentException](PMTilesWriter.tileId(1, 2, 0))
    assertThrows[IllegalArgumentException](PMTilesWriter.tileId(1, 0, -1))
  }

  test("Write archive without tiles") {
    assertSameTiles(write(Seq()), Seq())
  }

  test("Write archive with one tile") {
    val reader = write(Seq((5L, Array[Byte](1, 2, 3))))
    assertSameTiles(reader, Seq((5L, Array[Byte](1, 2, 3))))
    assert(reader.magic == "PMTiles" && reader.version == 3 && reader.tileType == 1 && reader.zooms == (15, 21))
    assert(reader.metadata == metadata)
    assert(!reader.hasLeaves)
  }

  test("Tile compression is set in header") {
    assert(write(Seq((5L, Array[Byte](1)))).tileCompression == 1)
    assert(write(Seq((5L, Array[Byte](1))), tilesCompressed = true).tileCompression == 2)
  }

  test("Write archive with leaf directories") {
    val random = new Random(1)
    // irregular ids and lengths, so that the directories can't be compressed well
    val ids = Iterator.iterate(1000L)(_ + 1 + random.nextInt(100000)).take(50000).toSeq
    val tiles = ids.map(id => (id, random.nextBytes(1 + random.nextInt(300))))
    val reader = write(tiles)
    assert(reader.hasLeaves)
    assert(reader.rootEnd <= 16384)
    assertSameTiles(reader, tiles)
  }

  test("Root directory fits into 16 KiB for many tiles") {
    val random = new Random(1)
    val entries = (1 to 3000000).scanLeft(PMTilesWriter.Entry(1, 0, 1, 1)) { (e, _) =>
      PMTilesWriter.Entry(e.tileId + 1 + random.nextInt(1000000), e.offset + e.length, 1 + random.nextInt(100000), 1)
    }
    val (root, leaves) = PMTilesWriter.createDirectories(entries)
    assert(root.length + 127 <= 16384)
    assert(leaves.nonEmpty)
  }

  test("Invalid tiles are refused") {
    val data = Array[Byte](1)
    assertThrows[IllegalArgumentException](write(Seq((2L, data), (1L, data))))
    assertThrows[IllegalArgumentException](write(Seq((1L, data), (1L, data))))
  }

  test("Merge order of sorted tile ids") {
    assert(PMTilesDataObject.mergeOrder(Seq(Array(1L, 5L, 6L), Array(), Array(2L, 7L), Array(4L))).toSeq == Seq(0, 2, 3, 0, 0, 2))
    assert(PMTilesDataObject.mergeOrder(Seq()).isEmpty)
  }
}
