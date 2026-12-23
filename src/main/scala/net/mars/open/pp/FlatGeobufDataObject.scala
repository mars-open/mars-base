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

import net.mars.open.pp.utils.SparkUtils.jsonifyComplexDataTypes
import net.mars.open.pp.utils.TargetOutput
import com.typesafe.config.Config
import io.smartdatalake.config.SdlConfigObject.DataObjectId
import io.smartdatalake.config.{FromConfigFactory, InstanceRegistry}
import io.smartdatalake.definitions.SaveModeOptions
import io.smartdatalake.util.hdfs.{HdfsUtil, PartitionValues}
import io.smartdatalake.workflow.ActionPipelineContext
import io.smartdatalake.workflow.action.ActionSubFeedsImpl.MetricsMap
import io.smartdatalake.workflow.dataobject.spark.CanWriteSparkDataFrame
import io.smartdatalake.workflow.dataobject.{DataObject, DataObjectMetadata}
import org.apache.hadoop.fs.Path
import org.apache.spark.sql.types._
import org.apache.spark.sql.{DataFrame, SparkSession}
import com.google.flatbuffers.FlatBufferBuilder
import org.geotools.data.flatgeobuf.{FeatureConversions, HeaderMetaUtil}
import org.geotools.feature.simple.{SimpleFeatureBuilder, SimpleFeatureTypeBuilder}
import org.geotools.referencing.crs.DefaultGeographicCRS
import org.locationtech.jts.geom.Geometry
import org.wololo.flatgeobuf.PackedRTree.FeatureItem
import org.wololo.flatgeobuf.{Constants, HeaderMeta, NodeItem, PackedRTree}

import java.io.{ByteArrayOutputStream, File}
import scala.jdk.CollectionConverters.{CollectionHasAsScala, IteratorHasAsScala, SeqHasAsJava}

/**
 * Creates a FlatGeobuf file containing the geometries of the DataFrame.
 * Each record is treated as feature and needs a geometry column.
 * The DataFrame
 * - needs a column with name "geometry", having a Sedona Geometry DataType
 * - can have a column with name "id" with type "long", used as feature id
 *
 * Note that geometries are expected in WGS84 / EPSG:4326 coordinate reference system.
 *
 * The file is written like GDAL does: header with envelope, packed Hilbert R-tree spatial index, Hilbert-sorted features.
 * GeoTools' FlatGeobufDataStore writes neither envelope nor index; without the envelope the header might not be 8-byte aligned,
 * and JS clients then fail with "start offset of Float64Array should be a multiple of 8" (see flatgeobuf PR #500 for the .NET fix).
 *
 * The file is streamed to localPath and/or path at the same time; at least one of them must be set.
 * A failed write aborts the upload to path, if the filesystem supports it.
 *
 * @param localPath local file to write to.
 * @param path Hadoop path to write to, e.g. on S3.
 * @param indexNodeSize node size of the packed R-tree spatial index, 0 to write no index.
 */
case class FlatGeobufDataObject(
                                 id: DataObjectId,
                                 localPath: Option[String] = None,
                                 path: Option[String] = None,
                                 geometryType: String = "LineString",
                                 geometryColName: String = "geometry",
                                 idColName: Option[String] = None,
                                 colsToIgnore: Seq[String] = Seq(),
                                 indexNodeSize: Int = 16,
                                 metadata: Option[DataObjectMetadata] = None
                               )(@transient implicit val instanceRegistry: InstanceRegistry)
  extends DataObject with CanWriteSparkDataFrame {

  val geometryClassName: String = if (geometryType.contains(".")) geometryType else s"org.locationtech.jts.geom.$geometryType"
  val geometryClass: Class[_] = getClass.getClassLoader.loadClass(geometryClassName)

  require(localPath.isDefined || path.isDefined, s"($id) localPath or path must be set")
  require(localPath.forall(_.endsWith(".fgb")), s"($id) localPath needs to end with '.fgb'")
  require(path.forall(_.endsWith(".fgb")), s"($id) path needs to end with '.fgb'")
  val hadoopPath: Option[Path] = path.map(HdfsUtil.prefixHadoopPath(_, None))

  val nonFeatureAttributes: Set[String] = Set(geometryColName) ++ idColName.toSet ++ colsToIgnore
  val featureName: String = localPath.orElse(path).get.stripSuffix(".fgb").split("[/\\\\]").last

  override def writeSparkDataFrame(df: DataFrame, partitionValues: Seq[PartitionValues], isRecursiveInput: Boolean, saveModeOptions: Option[SaveModeOptions])(implicit context: ActionPipelineContext): MetricsMap = {
    implicit val session: SparkSession = df.sparkSession

    assert(df.columns.contains(geometryColName))

    val dfSimplified = jsonifyComplexDataTypes(df)

    // Build FeatureType from schema
    val sftBuilder = new SimpleFeatureTypeBuilder()
    sftBuilder.setName(featureName)
    sftBuilder.setCRS(DefaultGeographicCRS.WGS84)
    //def replaceM1(n: Int) = if (n == -1) 99999 else n
    dfSimplified.schema
      .filterNot(f => nonFeatureAttributes.contains(f.name))
      //.sortWith{case (a,b) => replaceM1(colOrder.indexOf(a.name)) < replaceM1(colOrder.indexOf(b.name)) }
      .foreach { field =>
        field.dataType match {
          case StringType if field.name.startsWith("uuid") => sftBuilder.add(field.name, classOf[String])
          case StringType => sftBuilder.add(field.name, classOf[String])
          case ShortType => sftBuilder.add(field.name, classOf[java.lang.Short])
          case IntegerType => sftBuilder.add(field.name, classOf[java.lang.Integer])
          case LongType => sftBuilder.add(field.name, classOf[java.lang.Long])
          case DoubleType => sftBuilder.add(field.name, classOf[java.lang.Double])
          case FloatType => sftBuilder.add(field.name, classOf[java.lang.Float])
          case BooleanType => sftBuilder.add(field.name, classOf[java.lang.Boolean])
          case TimestampType => sftBuilder.add(field.name, classOf[java.sql.Timestamp])
          case DateType => sftBuilder.add(field.name, classOf[java.sql.Date])
          case _ => sftBuilder.add(field.name, classOf[String]) // Fallback
        }
    }
    sftBuilder.add(geometryColName, geometryClass)
    sftBuilder.setDefaultGeometry(geometryColName)
    val featureType = sftBuilder.buildFeatureType()
    val featureAttributes = featureType.getTypes.asScala.map(_.getName.toString).toSeq

    // Collect features and serialize each one to a size-prefixed FlatBuffer
    val headerMeta = HeaderMetaUtil.fromFeatureType(featureType, 0)
    val fbBuilder = new FlatBufferBuilder(16 * 1024)
    val features = dfSimplified.toLocalIterator().asScala.zipWithIndex.map { case (row, idx) =>
      val builder = new SimpleFeatureBuilder(featureType)
      featureAttributes.foreach(a => builder.add(row.getAs[Any](a)))
      val id = if (idColName.isDefined) row.getAs[Any](idColName.get) else idx
      val feature = builder.buildFeature(id.toString)
      val bytes = new ByteArrayOutputStream()
      FeatureConversions.serialize(feature, headerMeta, bytes, fbBuilder)
      fbBuilder.clear()
      val env = feature.getDefaultGeometry.asInstanceOf[Geometry].getEnvelopeInternal
      val item = new FeatureItem()
      item.nodeItem = new NodeItem(env.getMinX, env.getMinY, env.getMaxX, env.getMaxY)
      item.size = bytes.size()
      (item, bytes.toByteArray)
    }.toVector

    // Sort features along a Hilbert curve and assign their byte offsets, as GDAL does for the packed R-tree index
    val bytesByItem = features.toMap // FeatureItem has identity equality
    val items = new java.util.ArrayList[FeatureItem](features.map(_._1).asJava)
    val extent = if (features.nonEmpty) PackedRTree.calcExtent(items) else null
    if (features.nonEmpty) PackedRTree.hilbertSort(items, extent) // sorts in place
    val sortedItems = items.asScala.toVector
    sortedItems.foldLeft(0L) { case (offset, item) =>
      item.offset = offset
      item.nodeItem.offset = offset
      offset + item.size
    }

    // Header with envelope: its double vector makes FlatBuffers pad the header to 8 bytes, so all following feature
    // coordinates are 8-byte aligned (otherwise JS clients may fail with "start offset of Float64Array should be a multiple of 8").
    headerMeta.featuresCount = sortedItems.size
    if (sortedItems.nonEmpty) {
      headerMeta.envelope = extent.toEnvelope
      headerMeta.indexNodeSize = indexNodeSize
    }

    // stream to the local file and/or the Hadoop path
    val localFile = localPath.map(new File(_).getAbsoluteFile)
    logger.info(s"($id) Writing flatgeobuf file to ${(localFile.map(_.toString) ++ hadoopPath.map(_.toString)).mkString(" and ")}")
    TargetOutput.write(localFile, hadoopPath) { out =>
      out.write(Constants.MAGIC_BYTES)
      HeaderMeta.write(headerMeta, out, fbBuilder)
      if (sortedItems.nonEmpty && indexNodeSize > 0) new PackedRTree(sortedItems.asJava, indexNodeSize.toShort).write(out)
      sortedItems.foreach(item => out.write(bytesByItem(item)))
    }

    Map("nbOfGeometries" -> sortedItems.size)
  }
}

object FlatGeobufDataObject extends FromConfigFactory[DataObject] {
  override def fromConfig(config: Config)(implicit instanceRegistry: InstanceRegistry): FlatGeobufDataObject = {
    extract[FlatGeobufDataObject](config)
  }
}