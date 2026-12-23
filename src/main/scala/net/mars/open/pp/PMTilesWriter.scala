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
/*
 * Tile ids, directories and header are ported from the Python package "pmtiles" (https://github.com/protomaps/PMTiles),
 * which is distributed under the following license (BSD-3-Clause):
 *
 * Copyright 2021 Protomaps LLC
 *
 * Redistribution and use in source and binary forms, with or without modification, are permitted provided that the following
 * conditions are met:
 *
 * 1. Redistributions of source code must retain the above copyright notice, this list of conditions and the following disclaimer.
 *
 * 2. Redistributions in binary form must reproduce the above copyright notice, this list of conditions and the following disclaimer
 * in the documentation and/or other materials provided with the distribution.
 *
 * 3. Neither the name of the copyright holder nor the names of its contributors may be used to endorse or promote products derived
 * from this software without specific prior written permission.
 *
 * THIS SOFTWARE IS PROVIDED BY THE COPYRIGHT HOLDERS AND CONTRIBUTORS "AS IS" AND ANY EXPRESS OR IMPLIED WARRANTIES, INCLUDING, BUT
 * NOT LIMITED TO, THE IMPLIED WARRANTIES OF MERCHANTABILITY AND FITNESS FOR A PARTICULAR PURPOSE ARE DISCLAIMED. IN NO EVENT SHALL
 * THE COPYRIGHT HOLDER OR CONTRIBUTORS BE LIABLE FOR ANY DIRECT, INDIRECT, INCIDENTAL, SPECIAL, EXEMPLARY, OR CONSEQUENTIAL DAMAGES
 * (INCLUDING, BUT NOT LIMITED TO, PROCUREMENT OF SUBSTITUTE GOODS OR SERVICES; LOSS OF USE, DATA, OR PROFITS; OR BUSINESS
 * INTERRUPTION) HOWEVER CAUSED AND ON ANY THEORY OF LIABILITY, WHETHER IN CONTRACT, STRICT LIABILITY, OR TORT (INCLUDING NEGLIGENCE
 * OR OTHERWISE) ARISING IN ANY WAY OUT OF THE USE OF THIS SOFTWARE, EVEN IF ADVISED OF THE POSSIBILITY OF SUCH DAMAGE.
 */
package net.mars.open.pp

import java.io.{ByteArrayOutputStream, OutputStream}
import java.nio.charset.StandardCharsets.UTF_8
import java.nio.{ByteBuffer, ByteOrder}
import java.util.zip.GZIPOutputStream
import scala.annotation.tailrec

/**
 * Writer for PMTiles v3 archives with vector tiles, see https://github.com/protomaps/PMTiles/blob/main/spec/v3/spec.md.
 *
 * The archive is written sequentially. Only the index (id and length of the tiles) is kept in memory, but not the tile data.
 * Identical tiles are not deduplicated.
 */
object PMTilesWriter {

  private val headerLength = 127

  /** Header and root directory must fit into the first 16 KiB of the archive. */
  private val maxRootLength = 16384 - headerLength
  private val initialLeafSize = 4096

  // codes defined by the specification
  private val compressionNone: Byte = 1
  private val compressionGzip: Byte = 2
  private val tileTypeMvt: Byte = 1

  /**
   * Entry of a directory.
   *
   * @param runLength
   *   number of consecutive tiles this entry is valid for, or 0 if it points to a leaf directory
   */
  private[pp] case class Entry(tileId: Long, offset: Long, length: Int, runLength: Int)

  /**
   * Tile id as defined by PMTiles: the number of tiles in all lower zoom levels, plus the position of the tile on the Hilbert curve of
   * its zoom level.
   */
  def tileId(z: Int, x: Long, y: Long): Long = {
    require(z >= 0 && z < 32, s"zoom $z is not supported")
    require(x >= 0 && y >= 0 && x < (1L << z) && y < (1L << z), s"tile $z/$x/$y is outside of zoom level bounds")
    @tailrec
    def hilbert(s: Long, x: Long, y: Long, acc: Long): Long =
      if (s == 0) acc
      else {
        val rx = if ((x & s) != 0) 1L else 0L
        val ry = if ((y & s) != 0) 1L else 0L
        val next = acc + s * s * ((3 * rx) ^ ry)
        val (xs, ys) = (x & (s - 1), y & (s - 1))
        if (ry == 1) hilbert(s >> 1, xs, ys, next)
        else if (rx == 1) hilbert(s >> 1, s - 1 - ys, s - 1 - xs, next)
        else hilbert(s >> 1, ys, xs, next)
      }
    hilbert((1L << z) >> 1, x, y, ((1L << (2 * z)) - 1) / 3)
  }

  /**
   * Write an archive.
   *
   * @param out
   *   stream to write to, it is not closed
   * @param tileIds
   *   ids of all tiles in strictly ascending order
   * @param lengths
   *   length in bytes of all tiles, in the same order
   * @param tiles
   *   data of all tiles, in the same order
   * @param metadata
   *   JSON object, it must contain `vector_layers`
   * @param tilesCompressed
   *   true if the tile data is compressed using gzip
   */
  def write(
      out: OutputStream,
      tileIds: Array[Long],
      lengths: Array[Int],
      tiles: Iterator[Array[Byte]],
      minZoom: Int,
      maxZoom: Int,
      metadata: String,
      tilesCompressed: Boolean
  ): Unit = {
    require(tileIds.length == lengths.length, "tileIds and lengths must have the same size")
    require((1 until tileIds.length).forall(i => tileIds(i - 1) < tileIds(i)), "tiles must be unique and sorted by id")
    val offsets = lengths.scanLeft(0L)(_ + _)
    val entries = tileIds.indices.map(i => Entry(tileIds(i), offsets(i), lengths(i), runLength = 1))
    val (root, leaves) = createDirectories(entries)
    val compressedMetadata = gzip(metadata.getBytes(UTF_8))

    out.write(serializeHeader(root.length, compressedMetadata.length, leaves.length, offsets.last, entries.size, tilesCompressed, minZoom, maxZoom))
    out.write(root)
    out.write(compressedMetadata)
    out.write(leaves)
    lengths.indices.foreach { i =>
      val tile = tiles.next()
      require(tile.length == lengths(i), s"tile ${tileIds(i)} has ${tile.length} bytes, but expected ${lengths(i)}")
      out.write(tile)
    }
    require(!tiles.hasNext, "there is more tile data than tile ids")
  }

  /** Compress data using gzip. */
  def gzip(data: Array[Byte]): Array[Byte] = {
    val bytes = new ByteArrayOutputStream(data.length / 2 + 32)
    val out = new GZIPOutputStream(bytes)
    out.write(data)
    out.close()
    bytes.toByteArray
  }

  /**
   * Create the root directory, and leaf directories if the root directory gets too large otherwise.
   *
   * @return
   *   root directory and concatenated leaf directories
   */
  private[pp] def createDirectories(entries: IndexedSeq[Entry]): (Array[Byte], Array[Byte]) = {
    @tailrec
    def withLeaves(leafSize: Int): (Array[Byte], Array[Byte]) = {
      val firstIds = entries.indices.by(leafSize).map(entries(_).tileId)
      val leaves = entries.grouped(leafSize).map(serializeDirectory).toIndexedSeq
      val offsets = leaves.scanLeft(0L)(_ + _.length)
      val root = serializeDirectory(leaves.indices.map(i => Entry(firstIds(i), offsets(i), leaves(i).length, runLength = 0)))
      if (root.length <= maxRootLength) {
        val bytes = new ByteArrayOutputStream(offsets.last.toInt)
        leaves.foreach(bytes.write(_))
        (root, bytes.toByteArray)
      } else withLeaves(leafSize * 2)
    }
    val single = if (entries.size <= maxRootLength * 4) Some(serializeDirectory(entries)) else None
    single.filter(_.length <= maxRootLength).map((_, Array.empty[Byte])).getOrElse(withLeaves(initialLeafSize))
  }

  private def serializeDirectory(entries: IndexedSeq[Entry]): Array[Byte] = {
    val out = new ByteArrayOutputStream(entries.size * 5 + 8)
    writeVarint(out, entries.size)
    entries.indices.foreach(i => writeVarint(out, entries(i).tileId - (if (i > 0) entries(i - 1).tileId else 0L)))
    entries.foreach(e => writeVarint(out, e.runLength))
    entries.foreach(e => writeVarint(out, e.length))
    entries.indices.foreach { i =>
      // 0 means that the data directly follows the previous entry
      val isContiguous = i > 0 && entries(i).offset == entries(i - 1).offset + entries(i - 1).length
      writeVarint(out, if (isContiguous) 0L else entries(i).offset + 1)
    }
    gzip(out.toByteArray)
  }

  @tailrec
  private def writeVarint(out: ByteArrayOutputStream, value: Long): Unit =
    if ((value & ~0x7fL) == 0) out.write(value.toInt)
    else {
      out.write(((value & 0x7f) | 0x80).toInt)
      writeVarint(out, value >>> 7)
    }

  private def serializeHeader(
      rootLength: Long,
      metadataLength: Long,
      leavesLength: Long,
      dataLength: Long,
      nbOfTiles: Long,
      tilesCompressed: Boolean,
      minZoom: Int,
      maxZoom: Int
  ): Array[Byte] = {
    val buffer = ByteBuffer.allocate(headerLength).order(ByteOrder.LITTLE_ENDIAN)
    buffer.put("PMTiles".getBytes(UTF_8)).put(3: Byte)
    // offset and length of root directory, metadata, leaf directories and tile data
    Seq(rootLength, metadataLength, leavesLength, dataLength).foldLeft(headerLength.toLong) { case (offset, length) =>
      buffer.putLong(offset).putLong(length)
      offset + length
    }
    // number of addressed tiles, tile entries and tile contents are the same without deduplication
    (1 to 3).foreach(_ => buffer.putLong(nbOfTiles))
    buffer.put(1: Byte) // clustered, e.g. tile data is sorted by tile id
    buffer.put(compressionGzip).put(if (tilesCompressed) compressionGzip else compressionNone).put(tileTypeMvt)
    buffer.put(minZoom.toByte).put(maxZoom.toByte)
    // bounds in degrees * 1e7
    buffer.putInt(-1800000000).putInt(-850000000).putInt(1800000000).putInt(850000000)
    buffer.put(0.toByte).putInt(0).putInt(0) // center
    buffer.array()
  }
}
