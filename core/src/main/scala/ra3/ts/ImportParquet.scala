package ra3.ts

import ra3.*
import _root_.parquet.{
  Parquet,
  ParquetReader,
  ReadColumn,
  AssembledColumn,
  AssembledTable
}
import tasks.*
import tasks.jsonitersupport.*
import com.github.plokhotnyuk.jsoniter_scala.macros.*
import com.github.plokhotnyuk.jsoniter_scala.core.*
import cats.effect.IO

private[ra3] case class ImportParquet(
    file: SharedFile,
    name: String,
    maxSegmentLength: Int
)
private[ra3] object ImportParquet {

  def queue(
      file: SharedFile,
      name: String,
      maxSegmentLength: Int
  )(implicit
      tsc: ExtendedTaskSystemComponents
  ): IO[Table] = {
    IO {
      scribe.debug(s"Queueing ImportParquet of ${file.name}")
    } *> task(
      ImportParquet(file, name, maxSegmentLength)
    )(
      ResourceRequest(
        cpu = (1, 1),
        memory = (file.byteSize / 1000000L).toInt * 8 + 500,
        scratch = 0,
        gpu = 0
      )
    )
  }

  private def tagFor(rc: ReadColumn): ColumnTag = rc.ptype match {
    case ParquetReader.TYPE_INT32 => ColumnTag.I32
    case ParquetReader.TYPE_INT64
        if rc.convertedType == ParquetReader.CONV_TIMESTAMP_MILLIS =>
      ColumnTag.Instant
    case ParquetReader.TYPE_INT64 => ColumnTag.I64
    case ParquetReader.TYPE_DOUBLE | ParquetReader.TYPE_FLOAT => ColumnTag.F64
    case ParquetReader.TYPE_BYTE_ARRAY => ColumnTag.StringTag
    case other =>
      throw new RuntimeException(s"unsupported parquet physical type $other")
  }

  private def sliceToSegment(
      rc: ReadColumn,
      path: LogicalPath,
      from: Int,
      to: Int
  )(implicit tsc: ComputationEnvironment): IO[Segment] = {
    val len = to - from
    rc match {
      case c: ReadColumn.Ints =>
        val arr = Array.tabulate(len)(k =>
          if (c.nulls(from + k)) Int.MinValue else c.values(from + k)
        )
        ColumnTag.I32.toSegment(BufferInt(arr), path)
      case c: ReadColumn.Longs
          if c.convertedType == ParquetReader.CONV_TIMESTAMP_MILLIS =>
        val arr = Array.tabulate(len)(k =>
          if (c.nulls(from + k)) Long.MinValue else c.values(from + k)
        )
        ColumnTag.Instant.toSegment(BufferInstant(arr), path)
      case c: ReadColumn.Longs =>
        val arr = Array.tabulate(len)(k =>
          if (c.nulls(from + k)) Long.MinValue else c.values(from + k)
        )
        ColumnTag.I64.toSegment(BufferLong(arr), path)
      case c: ReadColumn.Doubles =>
        val arr = Array.tabulate(len)(k =>
          if (c.nulls(from + k)) Double.NaN else c.values(from + k)
        )
        ColumnTag.F64.toSegment(BufferDouble(arr), path)
      case c: ReadColumn.Strings =>
        val arr = Array.tabulate[CharSequence](len)(k =>
          if (c.nulls(from + k)) BufferString.missing
          else (c.values(from + k): CharSequence)
        )
        ColumnTag.StringTag.toSegment(BufferString(arr), path)
    }
  }

  private def buildColumn(
      rc: ReadColumn,
      name: String,
      colIdx: Int,
      maxSegmentLength: Int,
      numRows: Int
  )(implicit tsc: ComputationEnvironment): IO[TaggedColumn] = {
    val tag = tagFor(rc)
    val numSeg =
      if (numRows == 0) 1 else (numRows + maxSegmentLength - 1) / maxSegmentLength
    val segIOs = (0 until numSeg).toList.map { segIdx =>
      val from = segIdx * maxSegmentLength
      val to = math.min(numRows, from + maxSegmentLength)
      sliceToSegment(rc, LogicalPath(name, None, segIdx, colIdx), from, to)
    }
    IO.parSequenceN(32)(segIOs).map { segs =>
      tag.makeTaggedColumn(
        tag.makeColumn(segs.map(_.asInstanceOf[tag.SegmentType]).toVector)
      )
    }
  }

  private def doit(
      file: SharedFile,
      name: String,
      maxSegmentLength: Int
  )(implicit tsc: ComputationEnvironment): IO[Table] = {
    file.bytes.flatMap { byteVector =>
      val bytes = byteVector.toArray
      val footer = Parquet.readFooter(bytes)
      val leaves = Parquet.leaves(Parquet.buildTree(footer.schema))
      val listLeavesByRoot = leaves.filter(_.maxRep >= 1).groupBy(_.path.head)
      val canNest = listLeavesByRoot.forall { case (_, ls) =>
        ls.length == 1 && ls.forall(_.maxRep == 1)
      }
      if (canNest)
        buildTable(Parquet.assembleNested(bytes), name, maxSegmentLength)
      else
        buildTableFlat(Parquet.assembleAuto(bytes), name, maxSegmentLength)
    }.logElapsed
  }

  private[ra3] def buildTableFlat(
      cols: Vector[ReadColumn],
      name: String,
      maxSegmentLength: Int
  )(implicit tsc: ComputationEnvironment): IO[Table] = {
    val numRows = cols.headOption.map(_.length).getOrElse(0)
    IO.parSequenceN(math.min(32, math.max(1, cols.size)))(
      cols.zipWithIndex.toList.map { case (rc, colIdx) =>
        buildColumn(rc, name, colIdx, maxSegmentLength, numRows)
      }
    ).map { taggedCols =>
      Table(taggedCols.toVector, cols.map(_.name).toVector, name, None)
    }
  }

  private[ra3] def buildTable(
      assembled: AssembledTable,
      name: String,
      maxSegmentLength: Int
  )(implicit tsc: ComputationEnvironment): IO[Table] = {
    val numRows = assembled.numRows
    IO.parSequenceN(math.min(32, math.max(1, assembled.columns.size)))(
      assembled.columns.zipWithIndex.toList.map { case (col, colIdx) =>
        col match {
          case AssembledColumn.Flat(rc) =>
            buildColumn(rc, name, colIdx, maxSegmentLength, numRows)
          case l: AssembledColumn.Listed =>
            buildListColumn(l, name, colIdx, maxSegmentLength, numRows)
        }
      }
    ).map { taggedCols =>
      Table(
        taggedCols.toVector,
        assembled.columns.map(_.name).toVector,
        name,
        None
      )
    }
  }

  private def buildListColumn(
      listed: AssembledColumn.Listed,
      name: String,
      colIdx: Int,
      maxSegmentLength: Int,
      numRows: Int
  )(implicit tsc: ComputationEnvironment): IO[TaggedColumn] = {
    val encoded = jsonEncodeList(listed, numRows)
    val numSeg =
      if (numRows == 0) 1
      else (numRows + maxSegmentLength - 1) / maxSegmentLength
    val segIOs = (0 until numSeg).toList.map { segIdx =>
      val from = segIdx * maxSegmentLength
      val to = math.min(numRows, from + maxSegmentLength)
      val slice = java.util.Arrays.copyOfRange(encoded, from, to)
      ColumnTag.StringTag.toSegment(
        BufferString(slice),
        LogicalPath(name, None, segIdx, colIdx)
      )
    }
    IO.parSequenceN(32)(segIOs).map { segs =>
      ColumnTag.StringTag.makeTaggedColumn(
        ColumnTag.StringTag.makeColumn(segs.toVector)
      )
    }
  }

  private[ra3] def jsonEncodeList(
      listed: AssembledColumn.Listed,
      numRows: Int
  ): Array[CharSequence] = {
    val out = Array.ofDim[CharSequence](numRows)
    val offsets = listed.offsets
    val present = listed.present
    val child = listed.child
    var p = 0
    while (p < numRows) {
      if (!present(p)) out(p) = BufferString.missing
      else {
        val sb = new java.lang.StringBuilder()
        sb.append('[')
        var k = offsets(p)
        val end = offsets(p + 1)
        var first = true
        while (k < end) {
          if (!first) sb.append(',')
          first = false
          appendElem(sb, child, k)
          k += 1
        }
        sb.append(']')
        out(p) = sb.toString
      }
      p += 1
    }
    out
  }

  private def appendElem(
      sb: java.lang.StringBuilder,
      child: ReadColumn,
      i: Int
  ): Unit = child match {
    case c: ReadColumn.Ints =>
      if (c.nulls(i)) sb.append("null") else sb.append(c.values(i))
    case c: ReadColumn.Longs =>
      if (c.nulls(i)) sb.append("null") else sb.append(c.values(i))
    case c: ReadColumn.Doubles =>
      val v = c.values(i)
      if (c.nulls(i) || v.isNaN || v.isInfinite) sb.append("null")
      else sb.append(v)
    case c: ReadColumn.Strings =>
      if (c.nulls(i)) sb.append("null") else appendJsonString(sb, c.values(i))
  }

  private def appendJsonString(
      sb: java.lang.StringBuilder,
      s: String
  ): Unit = {
    sb.append('"')
    var i = 0
    while (i < s.length) {
      val ch = s.charAt(i)
      ch match {
        case '"'  => sb.append("\\\"")
        case '\\' => sb.append("\\\\")
        case '\n' => sb.append("\\n")
        case '\r' => sb.append("\\r")
        case '\t' => sb.append("\\t")
        case '\b' => sb.append("\\b")
        case '\f' => sb.append("\\f")
        case _ if ch < ' ' =>
          sb.append("\\u")
          val hex = Integer.toHexString(ch.toInt)
          var z = hex.length
          while (z < 4) { sb.append('0'); z += 1 }
          sb.append(hex)
        case _ => sb.append(ch)
      }
      i += 1
    }
    sb.append('"')
  }

  // $COVERAGE-OFF$
  implicit val codec: JsonValueCodec[ImportParquet] = JsonCodecMaker.make
  implicit val codecOut: JsonValueCodec[Table] = JsonCodecMaker.make
  // $COVERAGE-ON$
  val task = Task[ImportParquet, Table]("ImportParquet", 1) { case input =>
    implicit ce =>
      doit(input.file, input.name, input.maxSegmentLength)
  }
}
