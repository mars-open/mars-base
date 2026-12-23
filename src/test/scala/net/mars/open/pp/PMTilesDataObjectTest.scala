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
import io.tileverse.vectortile.mvt.VectorTileCodec
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions.expr
import org.scalatest.BeforeAndAfterAll
import org.scalatest.funsuite.AnyFunSuite

import java.nio.file.{Files, Path}
import scala.jdk.CollectionConverters._

/** Tests writing features with Spark to a PMTiles archive. */
class PMTilesDataObjectTest extends AnyFunSuite with BeforeAndAfterAll {

  implicit lazy val session: SparkSession = SparkSession
    .builder()
    .master("local[2]")
    .appName("PMTilesDataObjectTest")
    .config("spark.sql.extensions", "org.apache.sedona.sql.SedonaSqlExtensions")
    .config("spark.sql.shuffle.partitions", "4")
    .config("spark.sql.adaptive.coalescePartitions.enabled", "false") // test merging several partitions
    .config("spark.ui.enabled", "false")
    .getOrCreate()
  import session.implicits._

  override def afterAll(): Unit = session.stop()

  private val zooms = Map("15" -> "zoom <= 1", "18" -> "zoom <= 2")
  private val nbOfPoints = 2000

  /** Points along a line of ~15km near Bern, every 10th point has zoom 1. */
  private def points = (0 until nbOfPoints).map(i => (i.toLong, 7.4 + i * 0.0001, 46.95, if (i % 10 == 0) 1 else 2, if (i % 2 == 0) Some("a") else None))
    .toDF("id", "lng", "lat", "zoom", "name")
    .select(expr("ST_Point(lng, lat)").as("geometry"), $"id", $"zoom", $"name", expr("array('x','y')").as("tags"), expr("'pps'").as("layer"))

  private def write(dir: Path, compressTiles: Boolean = false, tempPath: Option[String] = None): (PMTilesTestReader, Map[String, Any]) = {
    implicit val instanceRegistry: InstanceRegistry = new InstanceRegistry
    val file = dir.resolve("test.pmtiles")
    val dataObject = PMTilesDataObject(DataObjectId("test"), zooms, Some(file.toString), None, compressTiles = compressTiles, tempCalculationPath = tempPath)
    val metrics = dataObject.writeSparkDataFrame(points, Seq(), isRecursiveInput = false, None)(null) // context is only needed for upload
    (new PMTilesTestReader(Files.readAllBytes(file)), metrics)
  }

  private def countFeatures(tiles: Seq[(Long, Array[Byte])]): Seq[(Long, Long)] =
    tiles.map { case (id, data) => (id, new VectorTileCodec().decode(data).getLayers.asScala.map(_.count().toLong).sum) }

  test("Write all features of every zoom level") {
    val dir = Files.createTempDirectory("pmtiles")
    val (reader, metrics) = write(dir)
    val tiles = reader.tiles
    val firstIdZoom18 = PMTilesWriter.tileId(18, 0, 0)
    val (zoom15, zoom18) = countFeatures(tiles).partition(_._1 < firstIdZoom18)
    assert(zoom15.map(_._2).sum == nbOfPoints / 10)
    assert(zoom18.map(_._2).sum == nbOfPoints)
    assert(tiles.map(_._1) == tiles.map(_._1).distinct.sorted)
    assert(metrics("nbOfTiles") == tiles.size)
    assert(reader.metadata.contains("\"zoom\"") && !reader.metadata.contains("\"geometry\""))
    assert(Files.list(dir).iterator().asScala.map(_.getFileName.toString).toSeq == Seq("test.pmtiles"), "temporary files must be deleted")
  }

  test("Compressed tiles have the same content, using a given temporary path") {
    val dir = Files.createTempDirectory("pmtiles")
    val tempDir = Files.createTempDirectory("pmtiles-temp")
    val existingFile = Files.createFile(tempDir.resolve("other"))
    val (reader, _) = write(dir, compressTiles = true, tempPath = Some(tempDir.toString))
    assert(reader.tileCompression == 2)
    val tiles = reader.tiles.map { case (id, data) => (id, PMTilesTestReader.gunzip(data)) }
    assert(countFeatures(tiles) == countFeatures(write(dir)._1.tiles))
    assert(Files.list(tempDir).iterator().asScala.toSeq == Seq(existingFile), "only own temporary files must be deleted")
  }

  test("Write directly to a Hadoop path without local file") {
    implicit val instanceRegistry: InstanceRegistry = new InstanceRegistry
    val dir = Files.createTempDirectory("pmtiles")
    val file = dir.resolve("direct.pmtiles")
    val dataObject = PMTilesDataObject(DataObjectId("test"), zooms, path = Some(file.toUri.toString))
    dataObject.writeSparkDataFrame(points, Seq(), isRecursiveInput = false, None)(null)
    assert(countFeatures(new PMTilesTestReader(Files.readAllBytes(file)).tiles) == countFeatures(write(Files.createTempDirectory("pmtiles"))._1.tiles))
  }

  test("Tile coordinates and attributes are correct") {
    val dir = Files.createTempDirectory("pmtiles")
    val lon = 7.4
    val latRad = Math.toRadians(46.95)
    // standard slippy map formula
    val n = 1 << 18
    val (xExact, yExact) = ((lon + 180) / 360 * n, (1 - Math.log(Math.tan(latRad) + 1 / Math.cos(latRad)) / Math.PI) / 2 * n)
    val data = write(dir)._1.tiles.toMap.apply(PMTilesWriter.tileId(18, xExact.toLong, yExact.toLong))
    val feature = new VectorTileCodec().decode(data).getLayers.asScala.head.getFeatures.iterator().asScala.find(_.getAttributes.get("name") == "a").get
    assert(feature.getAttributes.keySet().asScala == Set("zoom", "name", "tags"))
    val features = new VectorTileCodec().decode(data).getLayers.asScala.head.getFeatures.iterator().asScala.toSeq
    val expected = (Math.round((xExact - xExact.toLong) * 4096), Math.round((yExact - yExact.toLong) * 4096))
    assert(features.map(_.getGeometry.getCoordinate).exists(c => Math.abs(c.x - expected._1) <= 1 && Math.abs(c.y - expected._2) <= 1), s"expected $expected")
  }
}
