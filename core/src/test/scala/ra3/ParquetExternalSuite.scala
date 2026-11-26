package ra3

import cats.effect.unsafe.implicits.global
import tasks.*

class ParquetExternalSuite extends munit.FunSuite with WithTempTaskSystem {

  val zstdB64 =
    "UEFSMRUAFSAVMiwVBhUAFQYVBgAAKLUv/SAQgQAABAAAAAQBAgABAAAAAgAAABUAFToVTCwVBhUAFQYVBgAAKLUv/SAd6QAABgAAAAIBAgACAQUAAABhcHBsZQYAAABjaGVycnkVABU8FUgsFQYVABUGFQYAACi1L/0gHt0AAKACAAAABgEA+D8ABEAAAAAAAAAMQAIAQMYFjBUCGUw1ABgNZHVja2RiX3NjaGVtYRUGABUCJQIYAWklIgAVDCUCGAFzJQAAFQolAhgBZAAWBhkcGTwmABwVAhkVABkYAWkVDBYGFkIWVCYIPBgEAgAAABgEAQAAABYCKAQCAAAAGAQBAAAAAAAAJgAcFQwZFQAZGAFzFQwWBhZcFm4mXDwYBmNoZXJyeRgFYXBwbGUWAigGY2hlcnJ5GAVhcHBsZQAAACYAHBUKGRUAGRgBZBUMFgYWXhZqJsoBPBgIAAAAAAAADEAYCAAAAAAAAPg/FgAoCAAAAAAAAAxAGAgAAAAAAAD4PwAAABaAjAcWBiYIACgGRHVja0RCAP8AAABQQVIx"

  val gzipB64 =
    "UEFSMRUAFSAVQiwVBhUAFQYVBgAAH4sIAAAAAAAA/2NhYGBgYWRiYATSTEAMAEX7VJgQAAAAFQAVOhVaLBUGFQAVBhUGAAAfiwgAAAAAAAD/Y2NgYGBiZAJiViArsaAgJ5UNyEjOSC0qqgQASCAtOx0AAAAVABU8FUwsFQYVABUGFQYAAB+LCAAAAAAAAP9jYmBgYGNkAIMf9hCaxQFC8zgAAGxcomAeAAAAFQIZTDUAGA1kdWNrZGJfc2NoZW1hFQYAFQIlAhgBaSUiABUMJQIYAXMlAAAVCiUCGAFkABYGGRwZPCYAHBUCGRUAGRgBaRUEFgYWQhZkJgg8GAQCAAAAGAQBAAAAFgIoBAIAAAAYBAEAAAAAAAAmABwVDBkVABkYAXMVBBYGFlwWfCZsPBgGY2hlcnJ5GAVhcHBsZRYCKAZjaGVycnkYBWFwcGxlAAAAJgAcFQoZFQAZGAFkFQQWBhZeFm4m6AE8GAgAAAAAAAAMQBgIAAAAAAAA+D8WACgIAAAAAAAADEAYCAAAAAAAAPg/AAAAFoCMBxYGJggAKAZEdWNrREIA/wAAAFBBUjE="

  val floatB64 =
    "UEFSMRUAFSwVMCwVCBUAFQYVBgAAFlQGAAAABAECAAIBAADAPwAAEEAAAGDAFQAVLBUwLBUIFQAVBhUGAAAWVAIAAAAIAQoAAAAUAAAAHgAAACgAAAAVAhk8NQAYDWR1Y2tkYl9zY2hlbWEVBAAVCCUCGAFmABUCJQIYAWclIgAWCBkcGSwmABwVCBkVABkYAWYVAhYIFk4WUiYIPBgEAAAQQBgEAABgwBYCKAQAABBAGAQAAGDAAAAAJgAcFQIZFQAZGAFnFQIWCBZOFlImWjwYBCgAAAAYBAoAAAAWACgEKAAAABgECgAAAAAAABaAiAIWCCYIACgGRHVja0RCAKoAAABQQVIx"

  val structB64 =
    "UEFSMRUAFSQVKCwVBhUAFQYVBgAAEkQCAAAABgEBAAAAAgAAAAMAAAAVABUwFTQsFQYVABUGFQYAABhcBAAAAAQCAgEFAAAAYWxpY2UDAAAAYm9iFQAVIBUkLBUGFQAVBhUGAAAQPAQAAAAEAgIBHgAAABkAAAAVAhlcNQAYDWR1Y2tkYl9zY2hlbWEVBAAVAiUCGAJpZCUiADUCGAN1c3IVBAAVDCUCGARuYW1lJQAAFQIlAhgDYWdlJSIAFgYZHBk8JgAcFQIZFQAZGAJpZBUCFgYWRhZKJgg8GAQDAAAAGAQBAAAAFgAoBAMAAAAYBAEAAAAAAAAmABwVDBkVABkoA3VzcgRuYW1lFQIWBhZSFlYmUjwYA2JvYhgFYWxpY2UWAigDYm9iGAVhbGljZQAAACYAHBUCGRUAGSgDdXNyA2FnZRUCFgYWQhZGJqgBPBgEHgAAABgEGQAAABYCKAQeAAAAGAQZAAAAAAAAFoCQBhYGJggAKAZEdWNrREIACQEAAFBBUjE="

  val nestedB64 =
    "UEFSMRUAFSwVMCwVCBUAFQYVBgAAFlQCAAAACAEBAAAAAgAAAAMAAAAEAAAAFQAVaBViLBUOFQAVBhUGAAA0aAgAAAACAAIBBgAEAQYAAAAGBAIBBgQBAAAAdQEFAGEBBQUKKHgBAAAAeQEAAABxFQAVcBVyLBUOFQAVBhUGAAA4bAgAAAACAAIBBgAEAQYAAAAGBAIBBgQCAAAAaGkBBlx5bwMAAABieWUBAAAAegEAAAB3AQAAAHIVAhl8NQAYDWR1Y2tkYl9zY2hlbWEVBAAVAiUCGAJpZCUiADUCGARtc2dzFQIVBgA1BBgEbGlzdBUCADUCGAdlbGVtZW50FQQAFQwlAhgEcm9sZSUAABUMJQIYB2NvbnRlbnQlAAAWCBkcGTwmABwVAhkVABkYAmlkFQIWCBZOFlImCDwYBAQAAAAYBAEAAAAWACgEBAAAABgEAQAAAAAAACYAHBUMGRUAGUgEbXNncwRsaXN0B2VsZW1lbnQEcm9sZRUCFg4WigEWhAEmWjwYAXkYAWE4AXkYAWEAAAAmABwVDBkVABlIBG1zZ3MEbGlzdAdlbGVtZW50B2NvbnRlbnQVAhYOFpIBFpQBJt4BPBgBehgDYnllOAF6GANieWUAAAAWgJQNFggmCAAoBkR1Y2tEQgA1AQAAUEFSMQ=="

  val listB64 =
    "UEFSMRUAFSwVMCwVCBUAFQYVBgAAFlQCAAAACAEBAAAAAgAAAAMAAAAEAAAAFQAV9AEVVCwVDBUAFQYVBgAAehghAAAAQQYAdgEAAEEBJQR/DHYlAH4BADwKAAAAFAAAAB4AAAAoAAAAFQAV8gEVUiwVChUAFQYVBgAAeRghAAAAQQIAdgEAAEEBJQQfA3YlAH4BADgBAAAAYQEAAABiAQAAAGMVAhmMNQAYDWR1Y2tkYl9zY2hlbWEVBgAVAiUCGAJpZCUiADUCGAJ4cxUCFQYANQQYBGxpc3QVAgAVAiUCGAdlbGVtZW50JSIANQIYAnNzFQIVBgA1BBgEbGlzdBUCABUMJQIYB2VsZW1lbnQlAAAWCBkcGTwmABwVAhkVABkYAmlkFQIWCBZOFlImCDwYBAQAAAAYBAEAAAAWACgEBAAAABgEAQAAABERABkcFQAVABUCAAAAJgAcFQIZFQAZOAJ4cwRsaXN0B2VsZW1lbnQVAhYMFpgCFngmWjwYBCgAAAAYBAoAAAAWBCgEKAAAABgECgAAABERABkcFQAVABUCAAAAJgAcFQwZFQAZOAJzcwRsaXN0B2VsZW1lbnQVAhYKFpYCFnYm0gE8GAFjGAFhFgQoAWMYAWEREQAZHBUAFQAVAgAAABb8BBYIJggWwAIAKChEdWNrREIgdmVyc2lvbiB2Mi4wLjEgKGJ1aWxkIDhkNzgxMTRlOTApGTwcAAAcAAAcAAAAhwEAAFBBUjE="

  private def readFixture(b64: String)(implicit
      tsc: ExtendedTaskSystemComponents
  ): Table = {
    val bytes = java.util.Base64.getDecoder.decode(b64)
    val tmp = java.io.File.createTempFile("ra3pqfix", ".parquet")
    java.nio.file.Files.write(tmp.toPath, bytes)
    val sf =
      SharedFile(tasks.util.Uri("file://" + tmp.getAbsolutePath)).unsafeRunSync()
    ra3.importParquet(sf, "ext", 1000).unsafeRunSync()
  }

  List(("zstd", zstdB64), ("gzip", gzipB64)).foreach { case (codec, b64) =>
    test(s"import external duckdb $codec dictionary-encoded parquet") {
      withTempTaskSystem { implicit tsc =>
        val t = readFixture(b64)
        val bt = t.bufferStream.compile.toList.unsafeRunSync().head
        assertEquals(t.colNames.toList, List("i", "s", "d"))
        assertEquals(
          bt.columns(1).toSeq.map(_.toString),
          List("apple", BufferString.missing.toString, "cherry")
        )
        assertEquals(
          bt.columns(2).toSeq.map(_.toString),
          List("1.5", "2.5", "3.5")
        )
        assert(!bt.columns(0).isMissing(0))
        assert(bt.columns(0).isMissing(2))
      }
    }
  }

  test("FLOAT columns widen to F64 (import and scan)") {
    withTempTaskSystem { implicit tsc =>
      val bytes = java.util.Base64.getDecoder.decode(floatB64)
      val tmp = java.io.File.createTempFile("ra3pqflt", ".parquet")
      java.nio.file.Files.write(tmp.toPath, bytes)
      val sf =
        SharedFile(tasks.util.Uri("file://" + tmp.getAbsolutePath)).unsafeRunSync()

      def check(t: Table): Unit = {
        assertEquals(t.colNames.toList, List("f", "g"))
        val bt = t.bufferStream.compile.toList.unsafeRunSync().head
        val f = bt.columns(0)
        assert(!f.isMissing(0))
        assertEquals(f.toSeq(0).asInstanceOf[Double], 1.5)
        assertEquals(f.toSeq(1).asInstanceOf[Double], 2.25)
        assert(f.isMissing(2))
        assertEquals(f.toSeq(3).asInstanceOf[Double], -3.5)
        assertEquals(
          bt.columns(1).toSeq.map(_.toString),
          List("10", "20", "30", "40")
        )
      }

      check(ra3.importParquet(sf, "flt_i", 100).unsafeRunSync())
      check(ra3.scanParquet(sf, "flt_s").unsafeRunSync())
    }
  }

  test("importParquet flattens a struct column into dotted columns") {
    withTempTaskSystem { implicit tsc =>
      val bytes = java.util.Base64.getDecoder.decode(structB64)
      val tmp = java.io.File.createTempFile("ra3pqstruct", ".parquet")
      java.nio.file.Files.write(tmp.toPath, bytes)
      val sf =
        SharedFile(tasks.util.Uri("file://" + tmp.getAbsolutePath)).unsafeRunSync()

      def check(t: Table): Unit = {
        assertEquals(t.numRows, 3L)
        assertEquals(t.colNames.toList, List("id", "usr.name", "usr.age"))
        val bt = t.bufferStream.compile.toList.unsafeRunSync().head
        assertEquals(bt.columns(0).toSeq.map(_.toString), List("1", "2", "3"))
        assertEquals(
          bt.columns(1).toSeq.map(_.toString),
          List("alice", "bob", BufferString.missing.toString)
        )
        assert(!bt.columns(2).isMissing(0))
        assertEquals(bt.columns(2).toSeq(0).asInstanceOf[Int], 30)
        assert(bt.columns(2).isMissing(2))
      }

      check(ra3.importParquet(sf, "st_i", 100).unsafeRunSync())
      check(ra3.scanParquet(sf, "st_s").unsafeRunSync())
    }
  }

  test("importParquet auto-unnests a list-of-structs column") {
    withTempTaskSystem { implicit tsc =>
      val bytes = java.util.Base64.getDecoder.decode(nestedB64)
      val tmp = java.io.File.createTempFile("ra3pqnest", ".parquet")
      java.nio.file.Files.write(tmp.toPath, bytes)
      val sf =
        SharedFile(tasks.util.Uri("file://" + tmp.getAbsolutePath)).unsafeRunSync()

      val t = ra3.importParquet(sf, "un", 100).unsafeRunSync()
      assertEquals(t.numRows, 6L)
      assertEquals(t.colNames.toList, List("id", "role", "content"))
      val bt = t.bufferStream.compile.toList.unsafeRunSync().head
      assertEquals(
        bt.columns(0).toSeq.map(_.toString),
        List("1", "1", "2", "4", "4", "4")
      )
      assertEquals(
        bt.columns(1).toSeq.map(_.toString),
        List("u", "a", "u", "x", "y", "q")
      )
      assertEquals(
        bt.columns(2).toSeq.map(_.toString),
        List("hi", "yo", "bye", "z", "w", "r")
      )
    }
  }

  test("importParquet keeps list-of-primitive columns as JSON without exploding") {
    withTempTaskSystem { implicit tsc =>
      val t = readFixture(listB64)
      assertEquals(t.numRows, 4L)
      assertEquals(t.colNames.toList, List("id", "xs", "ss"))
      val bt = t.bufferStream.compile.toList.unsafeRunSync().head
      assertEquals(
        bt.columns(0).toSeq.map(_.toString),
        List("1", "2", "3", "4")
      )
      assertEquals(
        bt.columns(1).toSeq.map(_.toString),
        List("[10,20,30]", "[]", BufferString.missing.toString, "[40]")
      )
      assertEquals(
        bt.columns(2).toSeq.map(_.toString),
        List(
          """["a","b"]""",
          "[]",
          BufferString.missing.toString,
          """["c"]"""
        )
      )
    }
  }
}
