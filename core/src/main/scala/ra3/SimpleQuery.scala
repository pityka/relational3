package ra3

import tasks.ParentTask
import tasks.ExtendedTaskSystemComponents
import tasks.tsParent
import tasks.jsonitersupport.*
import com.github.plokhotnyuk.jsoniter_scala.macros.*
import com.github.plokhotnyuk.jsoniter_scala.core.*
import cats.effect.IO

private[ra3] object SimpleQuery {

  private[ra3] case class WhereInput(
      self: Table,
      program: ra3.lang.runtime.Expr,
      limit: Option[Int]
  )
  private[ra3] object WhereInput {
    implicit val codec: JsonValueCodec[WhereInput] = JsonCodecMaker.make
  }

  private[ra3] case class CountInput(
      self: Table,
      program: ra3.lang.runtime.Expr
  )
  private[ra3] object CountInput {
    implicit val codec: JsonValueCodec[CountInput] = JsonCodecMaker.make
  }

  private def whereImpl(
      self: Table,
      program: ra3.lang.runtime.Expr,
      limit: Option[Int]
  )(implicit
      tsc: ExtendedTaskSystemComponents
  ): IO[Table] = {
    val nSegments = self.columns.head.segments.size
    ts.MakeUniqueId
      .queue(self, "where-" + program.hash, Nil)
      .flatMap { name =>
        def runSegment(
            segmentIdx: Int
        ): IO[Seq[(TaggedSegment, String)]] =
          ts.SimpleQuery.queue(
            input = self.columns
              .map(c => (c.tag.makeTaggedSegment(c.segments(segmentIdx))))
              .zipWithIndex
              .map { case (s, columnIdx) =>
                ra3.ts.TypedSegmentWithName(
                  tag = s.tag,
                  segment = List(s.segment),
                  tableUniqueId = self.uniqueId,
                  columnName = self.colNames(columnIdx),
                  columnIdx = columnIdx
                )
              },
            predicate = program,
            outputPath = LogicalPath(name, None, segmentIdx, 0),
            groupMap = None
          )

        def assemble(
            perSegment: List[Seq[(TaggedSegment, String)]],
            uniqueId: String,
            partitions: Option[PartitionData]
        ): Table = {
          val columns = perSegment.transpose.map { segmentsOfColumn =>
            val tag = segmentsOfColumn.head._1.tag
            val col =
              tag.makeTaggedColumn(
                tag.makeColumn(
                  segmentsOfColumn
                    .map(_._1)
                    .toVector
                    .asInstanceOf[Vector[tag.SegmentType]]
                )
              )
            (col, segmentsOfColumn.head._2)
          }
          Table(
            columns.map(_._1).toVector,
            columns.map(_._2).toVector,
            uniqueId,
            partitions
          )
        }

        limit match {
          case None =>
            IO.parTraverseN(math.min(32, nSegments))(
              (0 until nSegments).toList
            )(runSegment)
              .map(perSegment => assemble(perSegment, name, self.partitions))
          case Some(requestedLimit) =>
            val limitedName = name + "-limit-" + requestedLimit
            def truncate(
                segmentIdx: Int,
                cols: Seq[(TaggedSegment, String)],
                rowsToKeep: Int
            ): IO[Seq[(TaggedSegment, String)]] =
              IO.parTraverseN(math.min(32, cols.size))(
                cols.zipWithIndex.toList
              ) { case ((taggedSegment, columnName), columnIdx) =>
                taggedSegment.tag
                  .buffer(taggedSegment.segment)
                  .map(buffer =>
                    taggedSegment.tag.take(buffer, Slice(0, rowsToKeep))
                  )
                  .flatMap(truncated =>
                    ra3.ts.MakeSegmentFromBuffer
                      .queue(
                        truncated,
                        LogicalPath(limitedName, None, segmentIdx, columnIdx)
                      )
                      .map(segment =>
                        (
                          taggedSegment.tag.makeTaggedSegment(
                            segment.asInstanceOf[taggedSegment.tag.SegmentType]
                          ): TaggedSegment,
                          columnName
                        )
                      )
                  )
              }
            def collect(
                remaining: Long,
                segmentIdx: Int,
                acc: List[Seq[(TaggedSegment, String)]]
            ): IO[List[Seq[(TaggedSegment, String)]]] =
              if (segmentIdx >= nSegments || (remaining <= 0L && acc.nonEmpty))
                IO.pure(acc.reverse)
              else
                runSegment(segmentIdx).flatMap { cols =>
                  val producedRows =
                    cols.headOption
                      .map(_._1.segment.numElems.toLong)
                      .getOrElse(0L)
                  if (producedRows <= remaining)
                    collect(
                      remaining - producedRows,
                      segmentIdx + 1,
                      cols :: acc
                    )
                  else
                    truncate(
                      segmentIdx,
                      cols,
                      math.max(0L, remaining).toInt
                    ).map(truncated => (truncated :: acc).reverse)
                }
            collect(requestedLimit.toLong, 0, Nil)
              .map(perSegment => assemble(perSegment, limitedName, None))
        }
      }
      .logElapsed
  }

  private def countImpl(self: Table, program: ra3.lang.runtime.Expr)(implicit
      tsc: ExtendedTaskSystemComponents
  ): IO[Table] = {
    val nSegments = self.columns.head.segments.size
    ts.MakeUniqueId
      .queue(self, "simple-count-" + program.hash, Nil)
      .flatMap { name =>
        IO.parTraverseN(math.min(32, nSegments))(
          (0 until nSegments).toList
        ) { segmentIdx =>
          ts.SimpleQueryCount.queue(
            input = self.columns
              .map(v => v.tag -> v.segments(segmentIdx))
              .zipWithIndex
              .map { case ((tag, s), columnIdx) =>
                tag -> ra3.ts.SegmentWithName(
                  segment = List(s),
                  tableUniqueId = self.uniqueId,
                  columnName = self.colNames(columnIdx),
                  columnIdx = columnIdx
                )
              },
            predicate = program,
            groupMap = None
          )
        }.map(_.map(_.toLong).foldLeft(0L)(_ + _))
          .flatMap { count =>
            ra3.ColumnTag.I64
              .makeColumnFromSeq(name, 0)(List(List(count)))
              .map { column =>
                Table(
                  columns = Vector(ra3.ColumnTag.I64.makeTaggedColumn(column)),
                  colNames = Vector("count"),
                  uniqueId = name,
                  partitions = None
                )
              }
          }
      }
      .logElapsed
  }

  val whereTask =
    ParentTask[WhereInput, Table]("simpleQueryWhere", 1) { input =>
      implicit cxt => whereImpl(input.self, input.program, input.limit)
    }

  val countTask =
    ParentTask[CountInput, Table]("simpleQueryCount", 1) { input =>
      implicit cxt => countImpl(input.self, input.program)
    }

  def simpleQuery(
      self: Table,
      program: ra3.lang.runtime.Expr,
      limit: Option[Int]
  )(implicit
      tsc: ExtendedTaskSystemComponents
  ): IO[Table] =
    whereTask(WhereInput(self, program, limit))

  def simpleQueryCount(self: Table, program: ra3.lang.runtime.Expr)(implicit
      tsc: ExtendedTaskSystemComponents
  ): IO[Table] =
    countTask(CountInput(self, program))
}
