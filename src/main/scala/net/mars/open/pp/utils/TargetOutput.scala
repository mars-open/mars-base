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
package net.mars.open.pp.utils

import io.smartdatalake.util.hdfs.SparkHdfsUtil
import io.smartdatalake.util.misc.SmartDataLakeLogger
import org.apache.hadoop.fs.{FSDataOutputStream, Path, StreamCapabilities}
import org.apache.spark.sql.SparkSession

import java.io.{BufferedOutputStream, File, OutputStream}
import java.nio.file.Files
import scala.util.{Try, Using}

/** Streams a file to a local file and/or a Hadoop path (e.g. S3) at the same time. */
object TargetOutput extends SmartDataLakeLogger {

  /**
   * Write to all given targets with one stream. The Hadoop upload is aborted if writing fails,
   * so that a partial file doesn't replace an existing one.
   * @param write writes the content; flushing and closing the stream is done here.
   */
  def write(localFile: Option[File], hadoopPath: Option[Path], bufferSize: Int = 1 << 20)(write: OutputStream => Unit)(implicit session: SparkSession): Unit = {
    require(localFile.isDefined || hadoopPath.isDefined, "localFile or hadoopPath must be set")
    localFile.foreach(f => Files.createDirectories(f.getAbsoluteFile.getParentFile.toPath))
    Using.Manager { use =>
      val localOut = localFile.map(f => use(Files.newOutputStream(f.toPath)))
      // not managed: closing commits the upload, so it is only closed on success and aborted on failure
      val hadoopOut = hadoopPath.map(p => SparkHdfsUtil.getHadoopFsFromSpark(p).create(p, true))
      try {
        val out = new BufferedOutputStream(tee(localOut.toSeq ++ hadoopOut.toSeq), bufferSize)
        write(out)
        out.flush()
        hadoopOut.foreach(_.close())
      } catch {
        case e: Throwable =>
          hadoopOut.foreach(abortOrClose(_, hadoopPath.get))
          throw e
      }
    }.get
  }

  /** Abort an upload. Not all filesystems support it, e.g. local ones. */
  private def abortOrClose(out: FSDataOutputStream, path: Path): Unit =
    Try(if (out.hasCapability(StreamCapabilities.ABORTABLE_STREAM)) out.abort() else out.close())
      .failed.foreach(e => logger.warn(s"Could not abort writing to $path: $e"))

  /** Stream writing to all given streams. Closing it doesn't close them. */
  private def tee(outputs: Seq[OutputStream]): OutputStream = new OutputStream {
    override def write(b: Int): Unit = outputs.foreach(_.write(b))
    override def write(b: Array[Byte], off: Int, len: Int): Unit = outputs.foreach(_.write(b, off, len))
    override def flush(): Unit = outputs.foreach(_.flush())
  }
}
