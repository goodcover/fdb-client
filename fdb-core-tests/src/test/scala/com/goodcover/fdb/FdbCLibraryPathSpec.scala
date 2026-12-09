package com.goodcover.fdb

import zio.Scope
import zio.test.*

object FdbCLibraryPathSpec extends ZIOSpecDefault {

  override def spec: Spec[TestEnvironment & Scope, Any] = suite("FdbPool.resolveFdbCLibraryPath")(
    test("prefers non-empty env path over config and system property when getFromEnv is true") {
      val resolved = FdbPool.resolveFdbCLibraryPath(
        configPath = Some("/cfg/libfdb_c.dylib"),
        getFromEnv = true,
        envPath = Some("/env/libfdb_c.dylib"),
        existingProperty = Some("/prop/libfdb_c.dylib"),
        osName = "Mac OS X",
        defaultMacLibraryExists = true,
      )
      assertTrue(resolved == Some("/env/libfdb_c.dylib"))
    },
    test("ignores blank env path instead of clobbering config or property") {
      val fromConfig = FdbPool.resolveFdbCLibraryPath(
        configPath = Some("/cfg/libfdb_c.dylib"),
        getFromEnv = true,
        envPath = Some("   "),
        existingProperty = None,
        osName = "Mac OS X",
        defaultMacLibraryExists = true,
      )
      val fromProp   = FdbPool.resolveFdbCLibraryPath(
        configPath = None,
        getFromEnv = true,
        envPath = Some(""),
        existingProperty = Some("/prop/libfdb_c.dylib"),
        osName = "Mac OS X",
        defaultMacLibraryExists = true,
      )
      assertTrue(
        fromConfig == Some("/cfg/libfdb_c.dylib"),
        fromProp == Some("/prop/libfdb_c.dylib"),
      )
    },
    test("ignores env path when getFromEnv is false") {
      val resolved = FdbPool.resolveFdbCLibraryPath(
        configPath = Some("/cfg/libfdb_c.so"),
        getFromEnv = false,
        envPath = Some("/env/libfdb_c.so"),
        existingProperty = None,
        osName = "Linux",
        defaultMacLibraryExists = false,
      )
      assertTrue(resolved == Some("/cfg/libfdb_c.so"))
    },
    test("falls back to /usr/local/lib/libfdb_c.dylib on macOS when nothing is configured and file exists") {
      val onMacOsX = FdbPool.resolveFdbCLibraryPath(
        configPath = None,
        getFromEnv = true,
        envPath = Some(""),
        existingProperty = Some(""),
        osName = "Mac OS X",
        defaultMacLibraryExists = true,
      )
      val onDarwin = FdbPool.resolveFdbCLibraryPath(
        configPath = None,
        getFromEnv = true,
        envPath = None,
        existingProperty = None,
        osName = "Darwin",
        defaultMacLibraryExists = true,
      )
      assertTrue(
        onMacOsX == Some(FdbPool.DefaultMacOsFdbCLibraryPath),
        onDarwin == Some(FdbPool.DefaultMacOsFdbCLibraryPath),
      )
    },
    test("returns None on macOS when default file does not exist") {
      val resolved = FdbPool.resolveFdbCLibraryPath(
        configPath = None,
        getFromEnv = true,
        envPath = None,
        existingProperty = None,
        osName = "Mac OS X",
        defaultMacLibraryExists = false,
      )
      assertTrue(resolved.isEmpty)
    },
    test("does not apply macOS fallback on Linux") {
      var checked  = false
      val resolved = FdbPool.resolveFdbCLibraryPath(
        configPath = None,
        getFromEnv = true,
        envPath = Some(""),
        existingProperty = None,
        osName = "Linux",
        defaultMacLibraryExists = {
          checked = true
          true
        },
      )
      assertTrue(resolved.isEmpty, !checked)
    },
  )

}
