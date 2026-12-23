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
import org.apache.spark.sql.SparkSession

import java.io.File

/**
 * Benchmark for writing Positionpoints with [[PMTilesDataObject]]. This is not a unit test, start its main method manually.
 *
 *   - `prepare <slvPath> <inputPath> [<filter>]` creates the input from the local CH silver tables, see action load-gld-ch-pp-pmtiles.
 *   - `subset <inputPath> <subsetPath> <filter>` extracts a part of the prepared input, e.g. a region.
 *   - `run <inputPath> <outputFile> <tempPath or -> <repetitions>` writes the PMTiles file and prints duration and tiles per second.
 *     To compare memory requirements, limit the heap size of the JVM (-Xmx).
 *
 * The number of cores is set by system property `benchmark.cores` (default 4). Nothing is uploaded.
 */
object PMTilesBenchmark {

  /** Start the benchmark, see above for arguments. */
  def main(args: Array[String]): Unit = {
    val cores = sys.props.getOrElse("benchmark.cores", "4")
    implicit val session: SparkSession = SparkSession
      .builder()
      .master(s"local[$cores]")
      .config("spark.sql.extensions", "org.apache.sedona.sql.SedonaSqlExtensions,io.delta.sql.DeltaSparkSessionExtension")
      .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
      .config("spark.local.dir", sys.props.getOrElse("benchmark.localDir", System.getProperty("java.io.tmpdir")))
      .config("spark.ui.enabled", "false")
      .getOrCreate()
    try args.toSeq match {
        case Seq("prepare", slvPath, inputPath, filter @ _*) => prepare(slvPath, inputPath, filter.headOption.getOrElse("true"))
        case Seq("subset", inputPath, subsetPath, filter) =>
          session.read.parquet(inputPath).where(filter).write.mode("overwrite").parquet(subsetPath)
          println(s"BENCHMARK extracted ${session.read.parquet(subsetPath).count()} features")
        case Seq("run", inputPath, outputFile, tempPath, repetitions) =>
          (1 to repetitions.toInt).foreach(i => run(i, cores, inputPath, outputFile, Some(tempPath).filter(_ != "-")))
        case _ => throw new IllegalArgumentException("Unknown arguments, see documentation of PMTilesBenchmark")
      }
    finally session.stop()
  }

  private def prepare(slvPath: String, inputPath: String, filter: String)(implicit session: SparkSession): Unit = {
    Seq("pp", "ch_pp_mapping_tlm3d", "tlm3d_pp").foreach(t => session.read.format("delta").load(s"$slvPath/$t").createOrReplaceTempView(t))
    session.sql(s"""
      select ST_PointZ(pp.lng, pp.lat, pp.z) as geometry, pp.id_positionpoint, pp.token, pp.zoom,
        ppm.uuid_edge, ppm.position, ppm.direction, org.azimuth,
        org.radius * ppm.direction as radius, org.grade * ppm.direction as grade, org.tags, 'pps' as layer
      from pp
      join ch_pp_mapping_tlm3d ppm using (id_positionpoint, zoom)
      left join tlm3d_pp org using (uuid_edge, edge_idx)
      where $filter
    """).write.mode("overwrite").parquet(inputPath)
    println(s"BENCHMARK prepared ${session.read.parquet(inputPath).count()} features")
  }

  private def run(i: Int, cores: String, inputPath: String, outputFile: String, tempPath: Option[String])(implicit session: SparkSession): Unit = {
    implicit val instanceRegistry: InstanceRegistry = new InstanceRegistry
    val dataObject = PMTilesDataObject(
      DataObjectId("benchmark"), zoomAndFilter = Map("15" -> "zoom <= 1", "18" -> "zoom <= 2", "21" -> "zoom <= 3"),
      localPath = outputFile, path = None, tempCalculationPath = tempPath
    )
    val start = System.nanoTime()
    // the context is only needed for the upload, which is disabled
    val metrics = dataObject.writeSparkDataFrame(session.read.parquet(inputPath), Seq(), isRecursiveInput = false, None)(null)
    val seconds = (System.nanoTime() - start) / 1e9
    val tiles = metrics("nbOfTiles").toString.toLong
    println(f"BENCHMARK run=$i cores=$cores temp=${tempPath.isDefined} seconds=$seconds%.1f tiles=$tiles tilesPerSecond=${tiles / seconds}%.0f " +
      f"maxHeapMb=${Runtime.getRuntime.maxMemory / 1024 / 1024} fileMb=${new File(outputFile).length / 1024 / 1024} metrics=$metrics")
  }
}
