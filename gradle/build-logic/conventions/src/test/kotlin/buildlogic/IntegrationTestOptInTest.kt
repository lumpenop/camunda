package buildlogic

import java.io.IOException
import java.nio.file.FileVisitResult
import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.SimpleFileVisitor
import java.nio.file.attribute.BasicFileAttributes
import kotlin.io.path.name
import kotlin.io.path.readText
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test

/**
 * Guards the Maven/Gradle test split after `it` became opt-in.
 *
 * Maven's Surefire/Failsafe split applies to every module: a class named `IT*`, `*IT` or `*ITCase`
 * runs under Failsafe without touching the pom. In Gradle only modules that apply
 * `buildlogic.integration-test-conventions` (or the IT-only module variant) register `it`, so a
 * module that adds its first IT-named class without opting in would silently run it in `test` — or
 * never run it at all. This check fails the build-logic test suite, which CI runs, when that drift
 * appears.
 */
class IntegrationTestOptInTest {
  private val optInPlugins =
    listOf(
      "buildlogic.integration-test-conventions",
      "buildlogic.integration-test-module-conventions",
    )

  private val skippedDirectories =
    setOf("build", ".git", ".gradle", ".idea", "node_modules", "target", ".claude")

  @Test
  fun `should opt into the it convention in every module that has IT-named tests`() {
    // given: every module build file in the repository
    val repoRoot = repoRoot()
    val violations = mutableListOf<String>()

    moduleBuildFiles(repoRoot).forEach { buildFile ->
      val moduleDir = buildFile.parent
      val itClasses = itClasses(moduleDir)
      if (itClasses.isEmpty()) return@forEach

      // then: a module with IT-named tests must register `it` via one of the opt-in plugins
      val buildText = buildFile.readText()
      if (optInPlugins.none { plugin -> buildText.contains(plugin) }) {
        val classes = itClasses.joinToString { path -> moduleDir.relativize(path).toString() }
        violations +=
          "${repoRoot.relativize(moduleDir)} has IT-named tests ($classes) but does not apply " +
            optInPlugins.joinToString(" or ")
      }
    }

    assertTrue(
      violations.isEmpty(),
      "Modules with IT-named tests must opt into the Gradle `it` task:\n" +
        violations.joinToString("\n"),
    )
  }

  private fun repoRoot(): Path {
    var current: Path? = Path.of("").toAbsolutePath()
    while (current != null) {
      val settings = current.resolve("settings.gradle.kts")
      if (
        Files.isRegularFile(settings) &&
          settings.readText().contains("rootProject.name = \"camunda-8-root\"")
      ) {
        return current
      }
      current = current.parent
    }
    error("Could not locate the repository root from ${Path.of("").toAbsolutePath()}")
  }

  private fun moduleBuildFiles(repoRoot: Path): List<Path> {
    val buildFiles = mutableListOf<Path>()
    Files.walkFileTree(
      repoRoot,
      object : SimpleFileVisitor<Path>() {
        override fun preVisitDirectory(dir: Path, attrs: BasicFileAttributes): FileVisitResult {
          if (dir.name in skippedDirectories) return FileVisitResult.SKIP_SUBTREE
          return FileVisitResult.CONTINUE
        }

        override fun visitFile(file: Path, attrs: BasicFileAttributes): FileVisitResult {
          if (file.name == "build.gradle.kts") buildFiles.add(file)
          return FileVisitResult.CONTINUE
        }

        override fun visitFileFailed(file: Path, exc: IOException): FileVisitResult =
          FileVisitResult.CONTINUE
      },
    )
    return buildFiles
  }

  private fun itClasses(moduleDir: Path): List<Path> {
    val testSources = moduleDir.resolve("src/test/java")
    if (!Files.isDirectory(testSources)) return emptyList()
    return Files.walk(testSources).use { stream -> stream.filter(::isItClass).toList() }
  }

  private fun isItClass(path: Path): Boolean {
    val name = path.fileName?.toString() ?: return false
    return name.endsWith(".java") &&
      (name.startsWith("IT") || name.endsWith("IT.java") || name.endsWith("ITCase.java"))
  }
}
