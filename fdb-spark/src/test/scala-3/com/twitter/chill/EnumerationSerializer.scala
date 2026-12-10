package com.twitter.chill

import com.esotericsoftware.kryo.io.{ Input, Output }
import com.esotericsoftware.kryo.{ Kryo, Serializer => KSerializer }
import scala.collection.mutable.{ Map => MMap }

/**
 * Test-only Scala 3.8+ compatibility shim for upstream
 * com.twitter:chill_2.13:0.10.0.
 *
 * Scala 3.8+ compiles scala-library with Scala 3, exposing `outerEnum()`
 * instead of the Scala 2-mangled `scala$Enumeration$$outerEnum()` that Chill
 * 0.10.0 reflects on during Spark `KryoSerializer` initialization. Keeping this
 * shim under `src/test/scala-3` lets Scala 3 tests exercise `KryoSerializer`
 * without altering `fdb-spark`'s published artifact or requiring a private
 * Chill dependency.
 */
class EnumerationSerializer extends KSerializer[Enumeration#Value] {
  private val enumMethod  = "scala$Enumeration$$outerEnum"
  private val outerMethod =
    try classOf[Enumeration#Value].getMethod(enumMethod)
    catch {
      case _: NoSuchMethodException => classOf[Enumeration#Value].getMethod("outerEnum")
    }

  private val enumMap = MMap[Enumeration#Value, Enumeration]()

  private def enumOf(v: Enumeration#Value): Enumeration =
    enumMap.synchronized {
      enumMap.getOrElseUpdate(
        v,
        outerMethod
          .invoke(v)
          .asInstanceOf[scala.Enumeration]
      )
    }

  override def write(kser: Kryo, out: Output, obj: Enumeration#Value): Unit = {
    val enumeration = enumOf(obj)
    kser.writeClassAndObject(out, enumeration)
    out.writeInt(obj.id)
  }

  override def read(kser: Kryo, in: Input, cls: Class[Enumeration#Value]): Enumeration#Value = {
    val enumeration = kser.readClassAndObject(in).asInstanceOf[Enumeration]
    enumeration(in.readInt()).asInstanceOf[Enumeration#Value]
  }
}
