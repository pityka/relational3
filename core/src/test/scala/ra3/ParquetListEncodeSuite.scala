package ra3

import _root_.parquet.{ReadColumn, AssembledColumn, ParquetReader}

class ParquetListEncodeSuite extends munit.FunSuite {

  private def enc(listed: AssembledColumn.Listed, numRows: Int): List[String] =
    ra3.ts.ImportParquet
      .jsonEncodeList(listed, numRows)
      .toList
      .map(_.toString)

  test("int lists encode values, empty list, and null list") {
    val child =
      ReadColumn.Ints("x", -1, Array(10, 20, 30, 40), Array.fill(4)(false))
    val listed = AssembledColumn.Listed(
      "xs",
      Array(0, 3, 3, 4, 4),
      Array(true, true, true, false),
      child
    )
    assertEquals(
      enc(listed, 4),
      List("[10,20,30]", "[]", "[40]", BufferString.missing.toString)
    )
  }

  test("double lists encode NaN and null elements as JSON null") {
    val child = ReadColumn.Doubles(
      "x",
      ParquetReader.TYPE_DOUBLE,
      -1,
      Array(1.5, Double.NaN, 3.5, 0.0),
      Array(false, false, false, true)
    )
    val listed = AssembledColumn.Listed("xs", Array(0, 4), Array(true), child)
    assertEquals(enc(listed, 1), List("[1.5,null,3.5,null]"))
  }

  test("string lists are JSON-escaped and null element becomes JSON null") {
    val child = ReadColumn.Strings(
      "x",
      -1,
      Array("a\"b", "c,d", "e\nf", null),
      Array(false, false, false, true)
    )
    val listed = AssembledColumn.Listed("xs", Array(0, 4), Array(true), child)
    assertEquals(enc(listed, 1), List("""["a\"b","c,d","e\nf",null]"""))
  }
}
