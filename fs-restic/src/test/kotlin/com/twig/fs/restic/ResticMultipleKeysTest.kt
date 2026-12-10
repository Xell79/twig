package com.twig.fs.restic

import com.twig.core.FileSystem
import com.twig.core.FsException
import com.twig.core.XFile
import com.twig.fs.local.LocalFileSystem
import org.junit.Assert.assertEquals
import org.junit.Assert.assertThrows
import org.junit.Assume.assumeTrue
import org.junit.Rule
import org.junit.Test
import org.junit.rules.TemporaryFolder
import java.io.File

class ResticMultipleKeysTest {
    @get:Rule val temp = TemporaryFolder()

    private fun restic(repo: File, pass: String, vararg args: String) {
        val process = ProcessBuilder(listOf("timeout", "180s", "restic", "--repo", repo.path, "--no-cache") + args)
            .redirectErrorStream(true).apply {
                environment().keys.removeAll { it.startsWith("RESTIC_") || it.startsWith("RCLONE_") }
                environment()["RESTIC_PASSWORD"] = pass
            }.start()
        val output = process.inputStream.bufferedReader().use { it.readText() }
        check(process.waitFor() == 0) { "restic fixture command failed: $output" }
    }

    @Test fun opensWithAnyRepositoryKeyIncludingSpecialCharacters() {
        assumeTrue(runCatching { ProcessBuilder("timeout", "180s", "restic", "version").start().waitFor() == 0 }.getOrDefault(false))
        val repo = File(temp.root, "repo")
        restic(repo, "first-password", "init")
        val firstKey = File(repo, "keys").listFiles()!!.single().name
        val fixture = File(temp.root, "fixture.txt")
        fixture.writeText("second/=password\n")
        restic(repo, "first-password", "key", "add", "--new-password-file", fixture.path)
        val local = LocalFileSystem()
        val fs = object : FileSystem by local {
            override fun list(dir: XFile): List<XFile> = local.list(dir).let { files ->
                if (dir.path.endsWith("/keys")) files.sortedBy { it.name != firstKey } else files
            }
        }
        val root = XFile("file", repo.path, true)
        assertEquals(0, ResticRepo.open(fs, root, "first-password", TEST_ZSTD).snapshots.size)
        assertEquals(0, ResticRepo.open(fs, root, "second/=password", TEST_ZSTD).snapshots.size)
        assertThrows(Exception::class.java) { ResticRepo.open(fs, root, "wrong", TEST_ZSTD) }
    }

    @Test fun specialCharactersWorkWithSingleKey() {
        assumeTrue(runCatching { ProcessBuilder("timeout", "180s", "restic", "version").start().waitFor() == 0 }.getOrDefault(false))
        val repo = File(temp.root, "repo")
        restic(repo, "only/=password", "init")
        assertEquals(0, ResticRepo.open(LocalFileSystem(), XFile("file", repo.path, true), "only/=password", TEST_ZSTD).snapshots.size)
    }

    @Test fun listingErrorsRemainVisible() {
        val local = LocalFileSystem()
        val fs = object : FileSystem by local {
            override fun list(dir: XFile): List<XFile> = throw FsException("test access denied")
        }
        val error = assertThrows(FsException::class.java) {
            ResticRepo.open(fs, XFile("file", temp.root.path, true), "test", TEST_ZSTD)
        }
        org.junit.Assert.assertTrue(error.message!!.contains("test access denied"))
    }

    @Test fun unreadableOrCorruptFirstKeyDoesNotBlockNextKey() {
        val local = LocalFileSystem()
        val fixture = File(javaClass.classLoader.getResource("repo")!!.toURI())
        for (unreadable in listOf(true, false)) {
            val fs = object : FileSystem by local {
                override fun list(dir: XFile): List<XFile> = local.list(dir).let { files ->
                    if (dir.path.endsWith("/keys")) listOf(XFile("file", dir.path + "/broken", false)) + files else files
                }
                override fun openInput(file: XFile) = if (file.path.endsWith("/keys/broken")) {
                    if (unreadable) throw FsException("backend unavailable") else "bad json".byteInputStream()
                } else local.openInput(file)
            }
            val root = XFile("file", fixture.path, true)
            assertEquals(1, ResticRepo.open(fs, root, "test123", TEST_ZSTD).snapshots.size)
            val error = assertThrows(Exception::class.java) { ResticRepo.open(fs, root, "wrong", TEST_ZSTD) }
            org.junit.Assert.assertTrue(error.message != "restic: wrong password")
        }
    }
}
