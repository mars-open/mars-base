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

import java.io.ByteArrayInputStream
import java.nio.{ByteBuffer, ByteOrder}
import java.util.zip.GZIPInputStream

/** Minimal PMTiles reader to verify archives, implemented independently of [[PMTilesWriter]] according to the specification. */
class PMTilesTestReader(archive: Array[Byte]) {
  private val header = ByteBuffer.wrap(archive).order(ByteOrder.LITTLE_ENDIAN)
  private def section(pos: Int): Array[Byte] = slice(header.getLong(pos), header.getLong(pos + 8))
  private def slice(offset: Long, length: Long): Array[Byte] = archive.slice(offset.toInt, (offset + length).toInt)

  /** First bytes of the archive, should be PMTiles. */
  val magic: String = new String(archive.take(7), "UTF-8")

  /** Version of the specification. */
  val version: Int = archive(7).toInt

  /** Position of the first byte after the root directory. */
  val rootEnd: Long = header.getLong(8) + header.getLong(16)

  /** Metadata as JSON. */
  val metadata: String = new String(PMTilesTestReader.gunzip(section(24)), "UTF-8")

  /** True if there are leaf directories. */
  val hasLeaves: Boolean = header.getLong(48) > 0

  /** Number of tiles according to the header. */
  val nbOfTiles: Long = header.getLong(72)

  /** Codes for tile compression and tile type. */
  val (tileCompression, tileType) = (archive(98).toInt, archive(99).toInt)

  /** Min and max zoom. */
  val zooms: (Int, Int) = (archive(100).toInt, archive(101).toInt)

  /** All tiles in the order of the directories. */
  def tiles: Seq[(Long, Array[Byte])] = readDirectory(section(8)).flatMap {
    case (_, offset, length, 0) => readDirectory(slice(header.getLong(40) + offset, length))
    case entry => Seq(entry)
  }.map { case (id, offset, length, runLength) =>
    assert(runLength == 1)
    (id, slice(header.getLong(56) + offset, length))
  }

  private def readDirectory(data: Array[Byte]): Seq[(Long, Long, Long, Long)] = {
    val in = new ByteArrayInputStream(PMTilesTestReader.gunzip(data))
    def varint(shift: Int = 0): Long = {
      val b = in.read()
      ((b & 0x7fL) << shift) | (if ((b & 0x80) != 0) varint(shift + 7) else 0L)
    }
    def column(n: Int) = IndexedSeq.fill(n)(varint())
    val n = varint().toInt
    val ids = column(n).scanLeft(0L)(_ + _).drop(1)
    val (runLengths, lengths, rawOffsets) = (column(n), column(n), column(n))
    val offsets = (0 until n).foldLeft(IndexedSeq[Long]()) { (acc, i) =>
      acc :+ (if (i > 0 && rawOffsets(i) == 0) acc(i - 1) + lengths(i - 1) else rawOffsets(i) - 1)
    }
    ids.indices.map(i => (ids(i), offsets(i), lengths(i), runLengths(i)))
  }
}
object PMTilesTestReader {

  /** Decompress gzip data. */
  def gunzip(data: Array[Byte]): Array[Byte] = new GZIPInputStream(new ByteArrayInputStream(data)).readAllBytes()
}
