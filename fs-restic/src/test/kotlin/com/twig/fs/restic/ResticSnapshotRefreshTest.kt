package com.twig.fs.restic

import com.twig.core.FileSystem
import com.twig.core.FsException
import com.twig.core.XFile
import com.twig.fs.local.LocalFileSystem
import java.io.File
import java.util.concurrent.CountDownLatch
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit
import org.junit.Assert.*
import org.junit.Test

class ResticSnapshotRefreshTest {
    private val local = LocalFileSystem()
    private val fixture = File(javaClass.classLoader.getResource("repo")!!.toURI())
    private val source = local.list(XFile("file", File(fixture, "snapshots").path, true)).single()
    private val a = "a".repeat(64)
    private val b = "b".repeat(64)
    private val c = "c".repeat(64)

    @Test fun refreshReusesAndRetriesAndDropsRemovedWithoutBlockingReaders() {
        var names = listOf(a, b)
        var failing = setOf(b)
        val reads = mutableMapOf<String, Int>()
        var entered: CountDownLatch? = null
        var release: CountDownLatch? = null
        val fs = object : FileSystem by local {
            override fun list(dir: XFile): List<XFile> = if (dir.path.endsWith("/snapshots")) {
                names.map { XFile("file", dir.path + "/" + it, false) }
            } else local.list(dir)
            override fun openInput(file: XFile): java.io.InputStream {
                if (file.name !in setOf(a, b, c)) return local.openInput(file)
                reads[file.name] = (reads[file.name] ?: 0) + 1
                entered?.countDown()
                release?.let { check(it.await(10, TimeUnit.SECONDS)) }
                if (file.name in failing) throw FsException("unavailable")
                return local.openInput(source)
            }
        }
        val repo = ResticRepo.open(fs, XFile("file", fixture.path, true), "test123", TEST_ZSTD)
        val restic = ResticFileSystem(repo, "restic-test")
        assertEquals(listOf("/aaaaaaaa"), restic.list(restic.root()).map { it.path })
        assertTrue(restic.snapshotsIncomplete)
        names = listOf(a, b, c)
        failing = setOf(c)
        restic.retryIncompleteSnapshots()
        assertEquals(1, reads[a])
        assertEquals(2, reads[b])
        names = listOf(a, c)
        failing = emptySet()
        entered = CountDownLatch(1)
        release = CountDownLatch(1)
        val pool = Executors.newSingleThreadExecutor()
        try {
            val refresh = pool.submit<List<XFile>> { restic.retryIncompleteSnapshots() }
            assertTrue(entered!!.await(10, TimeUnit.SECONDS))
            assertEquals(a, repo.snapshotByShort("aaaaaaaa")!!.id)
            assertNull(repo.snapshotByShort("latest"))
            assertNull(restic.listedSnapshot("/latest"))
            assertEquals(setOf("/aaaaaaaa", "/bbbbbbbb"), restic.list(restic.root()).map { it.path }.toSet())
            release!!.countDown()
            val result = refresh.get(10, TimeUnit.SECONDS)
            assertEquals(setOf("/latest", "/aaaaaaaa", "/cccccccc"), result.map { it.path }.toSet())
            assertFalse(restic.snapshotsIncomplete)
            assertEquals(repo.snapshotByShort("latest"), restic.listedSnapshot("/latest"))
            assertNull(repo.snapshotByShort("bbbbbbbb"))
            assertEquals(1, reads[a])
            assertEquals(2, reads[b])
            assertEquals(2, reads[c])
        } finally {
            release?.countDown()
            pool.shutdownNow()
        }
    }

    @Test fun safPartialAndEmptyRefreshDoNotInventLatest() {
        val paths = mutableMapOf("root" to fixture)
        var names: List<String>? = null
        val fs = object : FileSystem by local {
            override fun list(dir: XFile): List<XFile> {
                val parent = paths.getValue(dir.name)
                if (parent.name == "snapshots" && names != null) {
                    return names!!.map { name ->
                        paths[name] = File(parent, name)
                        XFile("saf", name, false, displayName = name)
                    }
                }
                return parent.listFiles()!!.map { child ->
                    paths[child.name] = child
                    XFile("saf", child.name, child.isDirectory, displayName = child.name)
                }
            }
            override fun openInput(file: XFile): java.io.InputStream {
                if (file.name == b) throw FsException("unavailable")
                return if (file.name == a) local.openInput(source) else paths.getValue(file.name).inputStream()
            }
        }
        names = listOf(a, b)
        val repo = ResticRepo.open(fs, XFile("saf", "root", true), "test123", TEST_ZSTD)
        var now = 1L
        repo.snapshotClock = { now }
        val restic = ResticFileSystem(repo, "restic-test")
        restic.list(restic.root())
        names = emptyList()
        assertTrue(restic.retryIncompleteSnapshots().isEmpty())
        assertTrue(restic.snapshotsIncomplete)
        assertNull(repo.snapshotByShort("aaaaaaaa"))
        assertNull(repo.snapshotByShort("latest"))
        now += ResticRepo.SAF_DELETE_CONFIRM_NANOS
        restic.retryIncompleteSnapshots()
        assertTrue(restic.snapshotsIncomplete)
        assertNull(restic.listedSnapshot("/latest"))
        names = listOf(a)
        restic.retryIncompleteSnapshots()
        assertTrue(restic.snapshotsIncomplete)
        assertNull(restic.listedSnapshot("/latest"))
        now += ResticRepo.SAF_DELETE_CONFIRM_NANOS
        restic.retryIncompleteSnapshots()
        assertFalse(restic.snapshotsIncomplete)
        assertNotNull(restic.listedSnapshot("/latest"))
    }

    @Test fun concurrentRefreshSharesSuccessAndFailure() {
        for (fail in listOf(false, true)) {
            val entered = CountDownLatch(1)
            val release = CountDownLatch(1)
            val count = java.util.concurrent.atomic.AtomicInteger()
            val refresh = java.util.concurrent.atomic.AtomicBoolean(false)
            val fs = object : FileSystem by local {
                override fun list(dir: XFile): List<XFile> {
                    if (!dir.path.endsWith("/snapshots")) return local.list(dir)
                    if (refresh.get()) {
                        count.incrementAndGet()
                        entered.countDown()
                        check(release.await(10, TimeUnit.SECONDS))
                        if (fail) throw FsException("unavailable")
                    }
                    return listOf(a, b).map { XFile("file", dir.path + "/" + it, false) }
                }
                override fun openInput(file: XFile): java.io.InputStream {
                    if (file.name == b && !refresh.get()) throw FsException("unavailable")
                    return if (file.name in setOf(a, b)) local.openInput(source) else local.openInput(file)
                }
            }
            val repo = ResticRepo.open(fs, XFile("file", fixture.path, true), "test123", TEST_ZSTD)
            val restic = ResticFileSystem(repo, "restic-test")
            restic.list(restic.root())
            refresh.set(true)
            val errors = java.util.concurrent.ConcurrentLinkedQueue<Throwable>()
            val first = Thread { runCatching { restic.retryIncompleteSnapshots() }.exceptionOrNull()?.let(errors::add) }
            val second = Thread { runCatching { restic.retryIncompleteSnapshots() }.exceptionOrNull()?.let(errors::add) }
            try {
                first.start()
                assertTrue(entered.await(10, TimeUnit.SECONDS))
                second.start()
                val deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10)
                while (second.state != Thread.State.BLOCKED && System.nanoTime() < deadline) Thread.yield()
                assertEquals(Thread.State.BLOCKED, second.state)
                assertEquals(a, repo.snapshotByShort("aaaaaaaa")!!.id)
                release.countDown()
                first.join(10000)
                second.join(10000)
                assertFalse(first.isAlive || second.isAlive)
                assertEquals(1, count.get())
                assertEquals(if (fail) 2 else 0, errors.size)
                assertEquals(fail, restic.snapshotsIncomplete)
                restic.applyListedRoot { rows ->
                    assertEquals(!fail, rows.any { it.path == "/latest" })
                    assertEquals(!fail, restic.listedSnapshot("/latest") != null)
                }
            } finally {
                release.countDown()
                first.join(10000)
                second.join(10000)
            }
        }
    }
}
