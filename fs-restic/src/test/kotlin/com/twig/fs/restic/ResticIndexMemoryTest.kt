package com.twig.fs.restic

import org.json.JSONObject
import org.junit.Assert.assertEquals
import org.junit.Assert.assertThrows
import org.junit.Test

class ResticIndexMemoryTest {
    @Test fun parsesLargeSyntheticIndexOnePackAtATime() {
        val packCount = 4000
        val blob = """{"id":"${"a".repeat(64)}","offset":123,"length":456}"""
        val pack = """{"id":"${"b".repeat(64)}","blobs":[$blob,$blob,$blob,$blob]}"""
        val json = """{"supersedes":["ignored"],"packs":[${List(packCount) { pack }.joinToString(",")}]}"""
        val old = JSONObject(json).getJSONArray("packs")
        assertEquals(packCount, old.length()) // The former parser retains every pack concurrently.
        var count = 0
        parseIndexPacks(json) { parsed ->
            assertEquals(4, parsed.getJSONArray("blobs").length())
            count++
        }
        assertEquals(packCount, count)
    }

    @Test fun malformedOrMissingPacksFailRatherThanReturnPartialSuccess() {
        for (json in listOf("{}", "{\"packs\":42}", "{\"packs\":[{}]", "{\"packs\":[],\"packs\":[]}")) {
            assertThrows(Exception::class.java) { parseIndexPacks(json) {} }
        }
    }
}
