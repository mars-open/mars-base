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

import net.mars.open.pp.utils.GeometryCalcUtils.convert4326to3857
import net.mars.open.pp.utils.SparkUtils.jsonifyComplexDataTypes
import com.fasterxml.jackson.databind.ObjectMapper
import com.typesafe.config.Config
import io.smartdatalake.config.SdlConfigObject.DataObjectId
import io.smartdatalake.config.{FromConfigFactory, InstanceRegistry}
import io.smartdatalake.definitions.SaveModeOptions
import io.smartdatalake.util.hdfs.{HdfsUtil, PartitionValues, SparkHdfsUtil}
import io.smartdatalake.workflow.ActionPipelineContext
import io.smartdatalake.workflow.action.ActionSubFeedsImpl.MetricsMap
import io.smartdatalake.workflow.dataobject.spark.CanWriteSparkDataFrame
import io.smartdatalake.workflow.dataobject.{DataObject, DataObjectMetadata}
import io.tileverse.geom.{Coordinate => TLCoordinate}
import io.tileverse.tiling.matrix.{DefaultTileMatrixSets, TileMatrix}
import io.tileverse.vectortile.mvt.{VectorTileBuilder, VectorTileCodec}
import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.{FSDataOutputStream, FileSystem, Path, StreamCapabilities}
import org.apache.spark.TaskContext
import org.apache.spark.sql.functions._
import org.apache.spark.sql.{DataFrame, Row, SparkSession}
import org.apache.spark.util.SerializableConfiguration
import org.locationtech.jts.geom.Geometry
import org.locationtech.jts.geom.util.AffineTransformation

import java.io.{BufferedInputStream, BufferedOutputStream, DataInputStream, File, OutputStream}
import java.nio.file.Files
import java.util.UUID
import scala.collection.concurrent.TrieMap
import scala.collection.mutable
import scala.util.{Try, Using}

/**
 * Creates a PMTile files containing Vector Tiles for the geometries of the DataFrame.
 * Each record is treated as feature and needs a geometry column.
 * The DataFrame
 * - needs a column with name "geometry", having a Sedona Geometry DataType
 * - needs a column with name "layer", containing the layer name for this feature
 * - can have a column with name "id" with type "long", used as feature id
 *
 * Note that geometries are expected in WGS84 / EPSG:4326 coordinate reference system.
 *
 * @param compressTiles if true tiles are compressed using gzip.
 *                      Unfortunately this doesnt seem to work with maplibre online, but it works when accessing a local file (pmtiles.io viewer)*
 * @param localPath local file to write the archive to.
 * @param path Hadoop path (e.g. s3a://...) to write the archive to directly, without a local copy.
 *             At least one of localPath and path must be set; if both are set, the archive is written to both at the same time.
 * @param tempCalculationPath path for temporary files with encoded tiles, by default the folder of localPath or the local temp directory.
 *                            Must be accessible by all executors, e.g. it is required on a cluster.
 */
case class PMTilesDataObject(
                              id: DataObjectId,
                              zoomAndFilter: Map[String, String],
                              localPath: Option[String] = None,
                              path: Option[String] = None,
                              colsToIgnore: Seq[String] = Seq(),
                              compressTiles: Boolean = false,
                              tempCalculationPath: Option[String] = None,
                              metadata: Option[DataObjectMetadata] = None
                            )(@transient implicit val instanceRegistry: InstanceRegistry)
  extends DataObject with CanWriteSparkDataFrame {

  require(localPath.isDefined || path.isDefined, s"($id) localPath or path must be set")

  val hadoopPath: Option[Path] = path.map(HdfsUtil.prefixHadoopPath(_, None))

  override def writeSparkDataFrame(df: DataFrame, partitionValues: Seq[PartitionValues], isRecursiveInput: Boolean, saveModeOptions: Option[SaveModeOptions])(implicit context: ActionPipelineContext): MetricsMap = {
    implicit val session: SparkSession = df.sparkSession

    assert(df.columns.contains("geometry"))
    assert(df.columns.contains("layer"))
    assert(session.sparkContext.isLocal || tempCalculationPath.isDefined, s"($id) tempCalculationPath must be set to a path accessible by all executors when running on a cluster")

    val localFile = localPath.map(new File(_).getAbsoluteFile)
    localFile.foreach(f => Files.createDirectories(f.getParentFile.toPath))
    val fileName = localFile.map(_.getName).orElse(hadoopPath.map(_.getName)).get
    val tempPath = new Path(
      tempCalculationPath.map(new Path(_))
        .getOrElse(new Path(localFile.map(_.getParentFile).getOrElse(new File(System.getProperty("java.io.tmpdir"))).toURI)),
      s".$fileName-${UUID.randomUUID()}"
    )
    val tempFilesystem = SparkHdfsUtil.getHadoopFsFromSpark(tempPath)
    val targets = (localFile.map(_.toString) ++ hadoopPath.map(_.toString)).mkString(" and ")

    // encode tiles in parallel, then merge them directly into the target files
    val nbOfTiles = try {
      val parts = logDuration(s"encoding tiles to $tempPath")(encodeTiles(df, tempPath))
      logDuration(s"writing pmtiles file to $targets")(mergeTiles(parts, tempFilesystem, localFile, createMetadata(df)))
      parts.map(_.tileIds.length).sum
    } finally tempFilesystem.delete(tempPath, true)

    Map("nbOfTiles" -> nbOfTiles)
  }

  private def logDuration[T](description: String)(code: => T): T = {
    logger.info(s"($id) Start $description")
    val start = System.nanoTime()
    val result = code
    logger.info(f"($id) Finished $description in ${(System.nanoTime() - start) / 1e9}%.1fs")
    result
  }

  /**
   * Encode tiles in parallel. Every Spark task writes a temporary file with the data of its tiles, sorted by tile id.
   * @return index of the temporary files
   */
  private def encodeTiles(df: DataFrame, tempPath: Path)(implicit session: SparkSession): Seq[TilePart] = {
    import session.implicits._

    // project only once per feature, and read the input only once for all zoom levels
    val udfProject = udf(convert4326to3857 _).asNondeterministic() // avoid merging expressions, which results in multiple executions
    val udfTileIds = udf(PMTilesDataObject.getTileIds _)
    val zooms = array_compact(array(zoomAndFilter.toSeq.map { case (zoom, filter) => when(expr(filter), lit(zoom.toInt)) }: _*))
    val dfTiled = jsonifyComplexDataTypes(df)
      .withColumn("_zooms", zooms)
      .where(size($"_zooms") > 0)
      .withColumn("geometry", udfProject($"geometry"))
      .withColumn("_tile", explode(udfTileIds($"geometry", $"_zooms")))
      .drop("_zooms")

    val encoder = TileEncoder(dfTiled.columns.toSeq, dfTiled.columns.toSeq.diff(nonFeatureAttributes :+ "_tile"), compressTiles)
    val hadoopConf = session.sparkContext.broadcast(new SerializableConfiguration(session.sessionState.newHadoopConf()))
    val tempPathStr = tempPath.toString
    dfTiled
      // setting the number explicitly avoids that AQE coalesces partitions by size, as encoding is limited by CPU
      .repartition(session.sessionState.conf.numShufflePartitions, $"_tile.id")
      .sortWithinPartitions($"_tile.id")
      .mapPartitions(rows => PMTilesDataObject.writeTilePart(encoder.encode(rows), new Path(tempPathStr), hadoopConf.value.value))
      .collect().toSeq
  }

  /** Merge the sorted temporary files into one PMTiles archive, streaming it to the local file and/or the Hadoop path. */
  private def mergeTiles(parts: Seq[TilePart], tempFilesystem: FileSystem, localFile: Option[File], metadata: String)(implicit
      session: SparkSession
  ): Unit = {
    val order = PMTilesDataObject.mergeOrder(parts.map(_.tileIds))
    // the tiles of every part are read sequentially
    val positions = new Array[Int](parts.size)
    val tileIds = new Array[Long](order.length)
    val lengths = new Array[Int](order.length)
    order.indices.foreach { i =>
      val part = order(i)
      tileIds(i) = parts(part).tileIds(positions(part))
      lengths(i) = parts(part).lengths(positions(part))
      positions(part) += 1
    }
    Using.Manager { use =>
      val inputs = parts.map(p => use(new DataInputStream(new BufferedInputStream(tempFilesystem.open(new Path(p.file)), 1 << 18))))
      val tiles = order.indices.iterator.map { i =>
        val data = new Array[Byte](lengths(i))
        inputs(order(i)).readFully(data)
        data
      }
      val localOut = localFile.map(f => use(Files.newOutputStream(f.toPath)))
      // not managed: closing commits the upload, so it is only closed on success and aborted on failure
      val hadoopOut = hadoopPath.map(p => SparkHdfsUtil.getHadoopFsFromSpark(p).create(p, true))
      try {
        val out = new BufferedOutputStream(PMTilesDataObject.teeOutputStream(localOut.toSeq ++ hadoopOut.toSeq), 1 << 20)
        val zooms = zoomAndFilter.keys.map(_.toInt)
        PMTilesWriter.write(out, tileIds, lengths, tiles, zooms.min, zooms.max, metadata, compressTiles)
        out.flush()
        hadoopOut.foreach(_.close())
      } catch {
        case e: Throwable =>
          hadoopOut.foreach(abortOrClose)
          throw e
      }
    }.get
  }

  /** Abort an upload, so that a partial archive doesn't replace an existing one. Not all filesystems support it, e.g. local ones. */
  private def abortOrClose(out: FSDataOutputStream): Unit =
    Try(if (out.hasCapability(StreamCapabilities.ABORTABLE_STREAM)) out.abort() else out.close())
      .failed.foreach(e => logger.warn(s"($id) Could not abort writing to ${hadoopPath.get}: $e"))

  /** Create the metadata, describing the attributes of the features by using the column comments. */
  private def createMetadata(df: DataFrame): String = {
    val mapper = new ObjectMapper()
    val root = mapper.createObjectNode()
    val fields = root.putArray("vector_layers").addObject().put("id", "pps").putObject("fields")
    df.schema.filterNot(f => nonFeatureAttributes.contains(f.name))
      .foreach(f => fields.put(f.name, f.getComment().getOrElse(f.name)))
    mapper.writeValueAsString(root)
  }

  val nonFeatureAttributes: Seq[String] = Seq("geometry", "layer", "id") ++ colsToIgnore
}

object PMTilesDataObject extends FromConfigFactory[DataObject] {
  override def fromConfig(config: Config)(implicit instanceRegistry: InstanceRegistry): PMTilesDataObject = {
    extract[PMTilesDataObject](config)
  }

  /** Tile matrix of a zoom level, used to convert between "web mercator" (EPSG:3857) and tile coordinates. */
  def getPmTileMatrix(zoom: Int): TileMatrix = _pmTileMatrices.getOrElseUpdate(zoom,
    DefaultTileMatrixSets.WORLD_EPSG3857.getTileMatrix(zoom)
  )
  @transient private lazy val _pmTileMatrices = TrieMap[Int, TileMatrix]() // used by parallel tasks

  /**
   * Get the tiles containing the first coordinate of the geometry.
   * @param geom geometry object using EPSG 3857 coordinates
   */
  private[pp] def getTileIds(geom: Geometry, zooms: Seq[Int]): Seq[TileId] = {
    val coord = geom.getCoordinate
    zooms.map { zoom =>
      val tile = getPmTileMatrix(zoom).coordinateToTile(new TLCoordinate(coord.x, coord.y)).get()
      TileId(PMTilesWriter.tileId(zoom, tile.x(), tile.y()), zoom, tile.x(), tile.y())
    }
  }

  /** Write tiles into one temporary file. The name is unique per task attempt, so that retried tasks don't interfere. */
  private def writeTilePart(tiles: Iterator[(Long, Array[Byte])], tempPath: Path, hadoopConf: Configuration): Iterator[TilePart] = {
    if (tiles.isEmpty) Iterator.empty
    else {
      val file = new Path(tempPath, s"part-${TaskContext.getPartitionId()}-${TaskContext.get().taskAttemptId()}.bin")
      val (tileIds, lengths) = (Array.newBuilder[Long], Array.newBuilder[Int])
      Using.resource(new BufferedOutputStream(file.getFileSystem(hadoopConf).create(file, true), 1 << 18)) { out =>
        tiles.foreach { case (tileId, data) =>
          out.write(data)
          tileIds += tileId
          lengths += data.length
        }
      }
      Iterator.single(TilePart(file.toString, tileIds.result(), lengths.result()))
    }
  }

  /** Stream writing to all given streams. Closing it doesn't close them. */
  private def teeOutputStream(outputs: Seq[OutputStream]): OutputStream = new OutputStream {
    override def write(b: Int): Unit = outputs.foreach(_.write(b))
    override def write(b: Array[Byte], off: Int, len: Int): Unit = outputs.foreach(_.write(b, off, len))
    override def flush(): Unit = outputs.foreach(_.flush())
  }

  /**
   * Calculate the order to merge lists of sorted tile ids.
   * @return index of the list to take the next tile id from
   */
  private[pp] def mergeOrder(sortedTileIds: Seq[Array[Long]]): Array[Int] = {
    val lists = sortedTileIds.toIndexedSeq
    val positions = new Array[Int](lists.size)
    val queue = mutable.PriorityQueue.empty[(Long, Int)](Ordering.by[(Long, Int), Long](_._1).reverse)
    lists.indices.filter(lists(_).nonEmpty).foreach(l => queue.enqueue((lists(l).head, l)))
    Array.fill(lists.map(_.length).sum) {
      val (_, l) = queue.dequeue()
      positions(l) += 1
      if (positions(l) < lists(l).length) queue.enqueue((lists(l)(positions(l)), l))
      l
    }
  }
}

/** Coordinates of a tile, and its id as defined by PMTiles. */
case class TileId(id: Long, z: Int, x: Long, y: Long)

/** Index of a temporary file with encoded tiles, sorted by tile id. */
private[pp] case class TilePart(file: String, tileIds: Array[Long], lengths: Array[Int])

/**
 * Encodes features as Mapbox Vector Tiles (MVT).
 * @param columns all columns of the rows to encode, including geometry (EPSG:3857), layer and _tile
 * @param attributes columns to add as attributes to the features
 */
private[pp] case class TileEncoder(columns: Seq[String], attributes: Seq[String], compressTiles: Boolean) {

  private val extent = 4096.0
  private val geometryIdx = columns.indexOf("geometry")
  private val layerIdx = columns.indexOf("layer")
  private val tileIdx = columns.indexOf("_tile")
  private val idIdx = Some(columns.indexOf("id")).filter(_ >= 0)
  private val attributeIdxs = attributes.map(a => (a, columns.indexOf(a))).toArray

  /**
   * Encode tiles, keeping only the features of one tile in memory.
   * @param rows features sorted by tile id
   * @return tile id and encoded tile
   */
  def encode(rows: Iterator[Row]): Iterator[(Long, Array[Byte])] = {
    val features = rows.buffered
    new Iterator[(Long, Array[Byte])] {
      override def hasNext: Boolean = features.hasNext
      override def next(): (Long, Array[Byte]) = {
        val tile = features.head.getStruct(tileIdx)
        val tileId = tile.getLong(0)
        val tileFeatures = mutable.ArrayBuffer[Row]()
        while (features.hasNext && features.head.getStruct(tileIdx).getLong(0) == tileId) tileFeatures += features.next()
        (tileId, encodeTile(tileFeatures.toSeq, tile.getInt(1), tile.getLong(2), tile.getLong(3)))
      }
    }
  }

  private def encodeTile(features: Seq[Row], z: Int, x: Long, y: Long): Array[Byte] = {
    val builder = new VectorTileBuilder()
    val tileBounds = PMTilesDataObject.getPmTileMatrix(z).tile(x, y).get().extent()
    val scaleX = extent / (tileBounds.maxX - tileBounds.minX)
    val scaleY = extent / (tileBounds.maxY - tileBounds.minY)
    // move to tile origin, scale to tile extent and flip y-axis
    val toTileCoordinates = new AffineTransformation()
      .translate(-tileBounds.minX, -tileBounds.minY)
      .scale(scaleX, -scaleY)
      .translate(0, extent)

    features.groupBy(_.getString(layerIdx)).foreach { case (layerName, layerFeatures) =>
      val layer = builder.layer().name(layerName)
      layerFeatures.foreach { row =>
        val feature = layer.feature().geometry(toTileCoordinates.transform(row.getAs[Geometry](geometryIdx)))
        idIdx.foreach(i => feature.id(row.getLong(i)))
        attributeIdxs.foreach { case (name, i) => feature.attribute(name, row.get(i)) }
        feature.build()
      }
      layer.build()
    }

    val data = new VectorTileCodec().encode(builder.build())
    if (compressTiles) PMTilesWriter.gzip(data) else data
  }
}
