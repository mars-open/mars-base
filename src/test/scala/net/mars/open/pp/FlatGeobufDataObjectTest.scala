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

import io.smartdatalake.config.InstanceRegistry
import io.smartdatalake.config.SdlConfigObject.DataObjectId
import org.apache.spark.sql.functions.expr
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.geotools.data.flatgeobuf.FeatureCollectionConversions
import org.locationtech.jts.geom.{Envelope, Geometry}
import org.scalatest.BeforeAndAfterAll
import org.scalatest.funsuite.AnyFunSuite
import org.wololo.flatgeobuf.generated.Feature
import org.wololo.flatgeobuf.{HeaderMeta, PackedRTree}

import java.io.ByteArrayInputStream
import java.nio.file.{Files, Path}
import java.nio.{ByteBuffer, ByteOrder}
import scala.jdk.CollectionConverters._

/** Tests writing features with Spark to a FlatGeobuf file. */
class FlatGeobufDataObjectTest extends AnyFunSuite with BeforeAndAfterAll {

  implicit lazy val session: SparkSession = SparkSession
    .builder()
    .master("local[2]")
    .appName("FlatGeobufDataObjectTest")
    .config("spark.sql.extensions", "org.apache.sedona.sql.SedonaSqlExtensions")
    .config("spark.ui.enabled", "false")
    .getOrCreate()
  import session.implicits._

  override def afterAll(): Unit = session.stop()

  private val nbOfLines = 500

  /** Short lines along a row near Bern, with an attribute column whose name has the given length. */
  private def lines(colNameLength: Int): DataFrame = (0 until nbOfLines)
    .map(i => (i.toLong, 7.4 + i * 0.001, 46.95, s"uuid-$i"))
    .toDF("id", "lng", "lat", "a" * colNameLength)
    .select(expr("ST_MakeLine(ST_Point(lng, lat), ST_Point(lng + 0.0005, lat + 0.0005))").as("geometry"), $"*")
    .drop("lng", "lat")

  private def write(df: DataFrame, dir: Path, indexNodeSize: Int = 16): (Array[Byte], Map[String, Any]) = {
    implicit val instanceRegistry: InstanceRegistry = new InstanceRegistry
    val file = dir.resolve("test.fgb")
    val dataObject = FlatGeobufDataObject(DataObjectId("test"), Some(file.toString), indexNodeSize = indexNodeSize)
    val metrics = dataObject.writeSparkDataFrame(df, Seq(), isRecursiveInput = false, None)(null) // context is only needed for upload
    (Files.readAllBytes(file), metrics)
  }

  /** Absolute file offsets of the xy coordinate vectors of all features. */
  private def xyOffsets(bytes: Array[Byte]): Seq[Int] = {
    val bb = ByteBuffer.wrap(bytes).order(ByteOrder.LITTLE_ENDIAN)
    val header = HeaderMeta.read(ByteBuffer.wrap(bytes).order(ByteOrder.LITTLE_ENDIAN))
    var pos = header.offset + (if (header.indexNodeSize > 0) PackedRTree.calcSize(header.featuresCount.toInt, header.indexNodeSize).toInt else 0)
    val offsets = Seq.newBuilder[Int]
    while (pos < bytes.length) {
      val size = bb.getInt(pos)
      bb.position(pos + 4)
      offsets += Feature.getRootAsFeature(bb).geometry().xyAsByteBuffer().position()
      pos += 4 + size
    }
    offsets.result()
  }

  test("Coordinates are 8-byte aligned for any header length") {
    (1 to 8).foreach { colNameLength =>
      val (bytes, metrics) = write(lines(colNameLength), Files.createTempDirectory("fgb"))
      val offsets = xyOffsets(bytes)
      assert(offsets.size == nbOfLines && metrics("nbOfGeometries") == nbOfLines)
      assert(offsets.forall(_ % 8 == 0), s"misaligned coordinates with column name length $colNameLength")
    }
  }

  test("Header has envelope and spatial index, bbox query returns matching features") {
    val (bytes, _) = write(lines(4), Files.createTempDirectory("fgb"))
    val header = HeaderMeta.read(ByteBuffer.wrap(bytes).order(ByteOrder.LITTLE_ENDIAN))
    assert(header.featuresCount == nbOfLines && header.indexNodeSize == 16)
    assert(header.envelope.getMinX == 7.4 && Math.abs(header.envelope.getMaxX - (7.4 + (nbOfLines - 1) * 0.001 + 0.0005)) < 1e-9)
    val bbox = new Envelope(7.4497, 7.4603, 46.9, 47.0) // lines 50 to 60 intersect
    val hits = FeatureCollectionConversions.deserialize(new ByteArrayInputStream(bytes), bbox).asScala.toSeq
    assert(hits.map(_.getAttribute("id").asInstanceOf[Long]).sorted == (50L to 60L))
    assert(hits.forall(f => f.getDefaultGeometry.asInstanceOf[Geometry].getEnvelopeInternal.intersects(bbox)))
    assert(hits.head.getAttribute("aaaa").toString.startsWith("uuid-"))
  }

  test("Write without spatial index") {
    val (bytes, _) = write(lines(4), Files.createTempDirectory("fgb"), indexNodeSize = 0)
    val header = HeaderMeta.read(ByteBuffer.wrap(bytes).order(ByteOrder.LITTLE_ENDIAN))
    assert(header.indexNodeSize == 0 && header.featuresCount == nbOfLines)
    assert(FeatureCollectionConversions.deserialize(new ByteArrayInputStream(bytes)).asScala.size == nbOfLines)
    assert(xyOffsets(bytes).forall(_ % 8 == 0))
  }

  test("Write directly to a Hadoop path without local file") {
    implicit val instanceRegistry: InstanceRegistry = new InstanceRegistry
    val file = Files.createTempDirectory("fgb").resolve("direct.fgb")
    val dataObject = FlatGeobufDataObject(DataObjectId("test"), path = Some(file.toUri.toString))
    dataObject.writeSparkDataFrame(lines(4), Seq(), isRecursiveInput = false, None)(null)
    assert(Files.readAllBytes(file).sameElements(write(lines(4), Files.createTempDirectory("fgb"))._1))
  }
}
