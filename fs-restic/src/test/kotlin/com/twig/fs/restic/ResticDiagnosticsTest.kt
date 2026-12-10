package com.twig.fs.restic

import com.twig.core.FileSystem
import com.twig.core.FsException
import com.twig.core.XFile
import com.twig.fs.local.LocalFileSystem
import java.io.File
import org.junit.Assert.assertEquals
import org.junit.Assert.assertThrows
import org.junit.Assert.assertTrue
import org.junit.Test

class ResticDiagnosticsTest {
    private val local = LocalFileSystem()
    private val fixture = File(javaClass.classLoader.getResource("repo")!!.toURI())
    private val root = XFile("file", fixture.path, true)

    @Test fun snapshotReadFailureIsNotAnEmptyListing() {
        var broken = true
        val fs = object : FileSystem by local {
            override fun openInput(file: XFile) =
                if (broken && file.path.contains("/snapshots/")) throw FsException("private detail") else local.openInput(file)
        }
        val repo = ResticRepo.open(fs, root, "test123", TEST_ZSTD)
        assertThrows(FsException::class.java) { repo.snapshots }
        broken = false
        assertEquals(1, repo.snapshots.size)
    }

    @Test fun genuinelyEmptySnapshotsAreNotAnError() {
        val fs = object : FileSystem by local {
            override fun list(dir: XFile): List<XFile> =
                if (dir.path.endsWith("/snapshots")) emptyList() else local.list(dir)
        }
        val repo = ResticRepo.open(fs, root, "test123", TEST_ZSTD)
        assertTrue(repo.snapshots.isEmpty())
        assertTrue(!repo.snapshotsIncomplete)
    }

    @Test fun incompleteIndicatorDoesNotLoadSnapshots() {
        var snapshotLists = 0
        val fs = object : FileSystem by local {
            override fun list(dir: XFile): List<XFile> {
                if (dir.path.endsWith("/snapshots")) {
                    snapshotLists++
                    throw FsException("unexpected snapshot read")
                }
                return local.list(dir)
            }
        }
        val restic = ResticFileSystem(ResticRepo.open(fs, root, "test123", TEST_ZSTD), "restic-test")
        assertTrue(!restic.snapshotsIncomplete)
        assertEquals(null, restic.listedSnapshot("/latest"))
        assertEquals(0, snapshotLists)
    }

    @Test fun snapshotCancellationIsNotTreatedAsPartialSuccess() {
        val fs = object : FileSystem by local {
            override fun openInput(file: XFile) =
                if (file.path.contains("/snapshots/")) throw java.util.concurrent.CancellationException()
                else local.openInput(file)
        }
        val repo = ResticRepo.open(fs, root, "test123", TEST_ZSTD)
        assertThrows(java.util.concurrent.CancellationException::class.java) { repo.snapshots }
    }

    @Test fun brokenSnapshotKeepsReadableSnapshotsAndHidesLatest() {
        var broken = true
        val fs = object : FileSystem by local {
            override fun list(dir: XFile): List<XFile> {
                val files = local.list(dir)
                return if (dir.path.endsWith("/snapshots")) files + XFile("file", dir.path + "/broken", false) else files
            }
            override fun openInput(file: XFile) =
                if (file.path.endsWith("/snapshots/broken")) {
                    if (broken) throw FsException("private detail") else local.openInput(local.list(XFile("file", fixture.path + "/snapshots", true)).single())
                } else local.openInput(file)
        }
        val repo = ResticRepo.open(fs, root, "test123", TEST_ZSTD)
        val restic = ResticFileSystem(repo, "restic-test")
        assertTrue(!restic.snapshotsIncomplete)
        val listing = restic.list(restic.root())
        assertEquals(1, listing.size)
        assertTrue(repo.snapshotsIncomplete)
        assertEquals(null, repo.snapshotByShort("latest"))
        assertEquals(null, restic.stat("/latest"))
        assertEquals(null, restic.listedSnapshot("/latest"))
        assertTrue(restic.list(listing.single()).isNotEmpty())
        val failedFs = object : FileSystem by fs {
            override fun list(dir: XFile): List<XFile> =
                if (dir.path.endsWith("/snapshots")) throw FsException("private detail") else fs.list(dir)
        }
        // A separate repository verifies that a failed refresh does not discard a usable result.
        var rejectList = false
        val retryFs = object : FileSystem by fs {
            override fun list(dir: XFile) = if (rejectList) failedFs.list(dir) else fs.list(dir)
        }
        val retryRepo = ResticRepo.open(retryFs, root, "test123", TEST_ZSTD)
        val retryRestic = ResticFileSystem(retryRepo, "restic-retry")
        val oldList = retryRestic.list(retryRestic.root())
        rejectList = true
        assertThrows(FsException::class.java) { retryRestic.retryIncompleteSnapshots() }
        assertEquals(oldList, retryRestic.list(retryRestic.root()))
        assertTrue(retryRestic.snapshotsIncomplete)
        rejectList = false
        broken = false
        val recovered = retryRestic.retryIncompleteSnapshots()
        assertEquals(3, recovered.size)
        assertTrue(!retryRestic.snapshotsIncomplete)
        assertTrue(retryRepo.snapshotByShort("latest") != null)
        assertTrue(retryRestic.list(recovered.first { it.path == "/latest" }).isNotEmpty())
    }

    @Test fun configFailureIsSanitized() {
        val fs = object : FileSystem by local {
            override fun openInput(file: XFile) =
                if (file.path.endsWith("/config")) throw FsException("private detail") else local.openInput(file)
        }
        val error = assertThrows(FsException::class.java) { ResticRepo.open(fs, root, "test123", TEST_ZSTD) }
        assertEquals("restic: cannot read repository config", error.message)
        assertEquals(null, error.cause)
    }

    @Test fun safPackHandlesAreReusedAndFailedListingsRetry() {
        val paths = mutableMapOf("root" to fixture)
        val counts = mutableMapOf<String, Int>()
        var failData = true
        val fs = object : FileSystem by local {
            override fun list(dir: XFile): List<XFile> {
                val parent = paths.getValue(dir.path)
                counts[parent.path] = (counts[parent.path] ?: 0) + 1
                if (parent.name == "data" && failData) {
                    failData = false
                    throw FsException("temporary failure")
                }
                return parent.listFiles()!!.map { file ->
                    val token = "handle:${file.path}"
                    paths[token] = file
                    XFile("saf", token, file.isDirectory, displayName = file.name)
                }
            }
            override fun openInput(file: XFile) = paths.getValue(file.path).inputStream()
            override fun openRandom(file: XFile) = local.openRandom(XFile("file", paths.getValue(file.path).path, false))
        }
        val repo = ResticRepo.open(fs, XFile("saf", "root", true), "test123", TEST_ZSTD)
        val rootTree = repo.snapshots.single().treeId
        assertThrows(FsException::class.java) { repo.childrenOfTree(rootTree) }
        val tmp = repo.childrenOfTree(rootTree).first { it.isDir }
        val nested = repo.childrenOfTree(tmp.subtree!!).first { it.isDir }
        repo.childrenOfTree(nested.subtree!!)
        assertEquals(2, counts[File(fixture, "data").path])
        val prefixCounts = counts.filterKeys { File(it).parentFile == File(fixture, "data") }
        assertTrue(prefixCounts.isNotEmpty())
        assertTrue(prefixCounts.values.all { it == 1 })
    }

    @Test fun opaqueDocumentHandlesAreUsedInsteadOfConstructedPaths() {
        val paths = mutableMapOf("opaque-root" to fixture)
        val fs = object : FileSystem by local {
            override fun list(dir: XFile): List<XFile> = paths.getValue(dir.path).listFiles()!!.map { file ->
                val token = "opaque-${paths.size}"
                paths[token] = file
                XFile("saf", token, file.isDirectory, displayName = file.name)
            }
            override fun openInput(file: XFile) = paths.getValue(file.path).inputStream()
            override fun openRandom(file: XFile) = local.openRandom(XFile("file", paths.getValue(file.path).path, false))
        }
        val repo = ResticRepo.open(fs, XFile("saf", "opaque-root", true), "test123", TEST_ZSTD)
        assertEquals(1, repo.snapshots.size)
        assertTrue(repo.childrenOfTree(repo.snapshots.single().treeId).isNotEmpty())
    }
}
