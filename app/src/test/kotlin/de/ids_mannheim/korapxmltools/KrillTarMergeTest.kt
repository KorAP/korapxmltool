package de.ids_mannheim.korapxmltools

import org.apache.commons.compress.archivers.tar.TarArchiveInputStream
import org.junit.After
import org.junit.AfterClass
import org.junit.Before
import java.io.ByteArrayInputStream
import java.io.ByteArrayOutputStream
import java.io.File
import java.io.PrintStream
import java.net.URL
import java.util.zip.GZIPInputStream
import kotlin.test.Test
import kotlin.test.assertContains
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertNotEquals
import kotlin.test.assertTrue

/**
 * Tests for Krill tar merge mode: updating an existing Krill tar from
 * KorAP-XML ZIPs and stand-off metadata files.
 */
class KrillTarMergeTest {

    companion object {
        private val tempDirs = mutableListOf<File>()

        private fun newTempDir(key: String): File =
            File.createTempFile(key, "").apply {
                delete()
                mkdirs()
                tempDirs.add(this)
            }

        // Generated once and shared between tests (inputs are never modified)
        private val baseTar: File by lazy { generateTar("merge_base", "rei_sample.krill.tar", resource("rei_sample.zip")) }
        private val ttTar: File by lazy {
            generateTar("merge_tt", "rei_sample.krill.tar", resource("rei_sample.zip"), resource("rei_sample.tree_tagger.zip"))
        }

        private fun resource(path: String): String {
            val url: URL = Thread.currentThread().contextClassLoader.getResource(path)
                ?: throw IllegalArgumentException("Resource $path not found")
            return File(url.toURI()).path
        }

        private fun generateTar(key: String, tarName: String, vararg inputs: String): File {
            val outputDir = newTempDir(key)
            val exitCode = debug(arrayOf("-t", "krill", "-q", "-D", outputDir.path) + inputs)
            assertEquals(0, exitCode, "Krill conversion should succeed for '$key'")
            val tar = File(outputDir, tarName)
            assertTrue(tar.exists(), "Expected $tarName for '$key'")
            return tar
        }

        /** Raw (still compressed) tar entries by name, in order. */
        private fun readTarEntries(tar: File): LinkedHashMap<String, ByteArray> {
            val entries = LinkedHashMap<String, ByteArray>()
            TarArchiveInputStream(tar.inputStream().buffered()).use { tarIn ->
                var entry = tarIn.nextEntry
                while (entry != null) {
                    if (entry.isFile) {
                        entries[entry.name] = tarIn.readAllBytes()
                    }
                    entry = tarIn.nextEntry
                }
            }
            return entries
        }

        /** Decompressed JSON entries by name, in order. */
        private fun readTarJson(tar: File): LinkedHashMap<String, String> {
            val result = LinkedHashMap<String, String>()
            readTarEntries(tar).forEach { (name, bytes) ->
                if (name.endsWith(".json.gz")) {
                    result[name] = GZIPInputStream(ByteArrayInputStream(bytes)).bufferedReader().use { it.readText() }
                }
            }
            return result
        }

        @JvmStatic
        @AfterClass
        fun cleanupTempDirs() {
            tempDirs.forEach { it.deleteRecursively() }
            tempDirs.clear()
        }
    }

    private val outContent = ByteArrayOutputStream(10000000)
    private val errContent = ByteArrayOutputStream()
    private val originalOut: PrintStream = System.out
    private val originalErr: PrintStream = System.err

    @Before
    fun setUpStreams() {
        System.setOut(PrintStream(outContent))
        System.setErr(PrintStream(errContent))
    }

    @After
    fun restoreStreams() {
        System.setOut(originalOut)
        System.setErr(originalErr)
    }

    private fun mergeTar(key: String, inputTar: File, vararg inputs: String): Pair<File, File> {
        val outputDir = newTempDir(key)
        val exitCode = debug(arrayOf("-t", "krill", "-q", "-D", outputDir.path, inputTar.path) + inputs)
        assertEquals(0, exitCode, "Krill tar merge should succeed for '$key'")
        val outputs = outputDir.listFiles { f -> f.name.endsWith(".tar") }.orEmpty()
        assertEquals(1, outputs.size, "Expected exactly one merged tar for '$key'")
        val log = File(outputs[0].path.replace(Regex("\\.tar$"), ".log"))
        return outputs[0] to log
    }

    // ------------------------------------------------------------------
    // Phase 1: metadata merge
    // ------------------------------------------------------------------

    @Test
    fun mergedStandoffMetadataMatchesFullGeneration() {
        val standoff = resource("rei_sample.domains.meta.xml")
        val full = generateTar("standoff_full", "rei_sample.krill.tar", resource("rei_sample.zip"), standoff)
        val (merged, _) = mergeTar("standoff_merge", baseTar, standoff)

        val fullJson = readTarJson(full)
        val mergedJson = readTarJson(merged)
        // Full generation writes texts in compression-completion order, which is not
        // deterministic; only the set of entries and their contents must match.
        assertEquals(fullJson.keys, mergedJson.keys, "Entry names should match")
        fullJson.forEach { (name, expected) ->
            assertEquals(expected, mergedJson[name], "Merged JSON should equal full generation for $name")
        }
        assertContains(mergedJson.values.first(), "wikiDomain")
    }

    @Test
    fun mergeLeavesUnaffectedTextsByteIdentical() {
        // Stand-off metadata for a single text only
        val standoffFile = File(newTempDir("standoff_partial_input"), "partial.meta.xml")
        standoffFile.writeText(
            """
            <standOff xmlns="http://www.tei-c.org/ns/1.0">
              <metadataLayer xml:id="testDomain" type="classification">
                <taxonomy xml:id="testtaxonomy">
                  <category xml:id="Politics"><catDesc>Politics</catDesc></category>
                </taxonomy>
                <textRef target="REI_RBR.00473">
                  <catRef scheme="#testtaxonomy" target="#Politics" n="1" cert="0.9"/>
                </textRef>
              </metadataLayer>
            </standOff>
            """.trimIndent()
        )
        val (merged, _) = mergeTar("standoff_partial", baseTar, standoffFile.path)

        val baseEntries = readTarEntries(baseTar)
        val mergedEntries = readTarEntries(merged)
        assertEquals(baseEntries.keys.toList(), mergedEntries.keys.toList())

        baseEntries.forEach { (name, bytes) ->
            if (name.startsWith("REI-RBR-00473")) {
                assertFalse(bytes.contentEquals(mergedEntries[name]!!), "$name should have been patched")
            } else {
                assertTrue(bytes.contentEquals(mergedEntries[name]!!),
                    "$name should be copied through byte-identically")
            }
        }
        val patched = readTarJson(merged).getValue("REI-RBR-00473.json.gz")
        assertContains(patched, "\"key\":\"testDomain\"")
        assertContains(patched, "\"Politics\"")
    }

    @Test
    fun mergeReplacesExistingStandoffField() {
        // First give all texts wikiDomain fields, then merge an updated classification
        // for one text and check it replaces (not duplicates) the old field.
        val withDomains = generateTar(
            "standoff_replace_base", "rei_sample.krill.tar",
            resource("rei_sample.zip"), resource("rei_sample.domains.meta.xml")
        )
        val updateFile = File(newTempDir("standoff_replace_input"), "update.meta.xml")
        updateFile.writeText(
            """
            <standOff xmlns="http://www.tei-c.org/ns/1.0">
              <metadataLayer xml:id="wikiDomain" type="classification">
                <taxonomy xml:id="wikitaxonomy">
                  <category xml:id="UpdatedTopic"><catDesc>Updated topic</catDesc></category>
                </taxonomy>
                <textRef target="REI_RBR.00473">
                  <catRef scheme="#wikitaxonomy" target="#UpdatedTopic" n="1" cert="0.99"/>
                </textRef>
              </metadataLayer>
            </standOff>
            """.trimIndent()
        )
        val (merged, _) = mergeTar("standoff_replace", withDomains, updateFile.path)
        val patched = readTarJson(merged).getValue("REI-RBR-00473.json.gz")
        assertContains(patched, "UpdatedTopic")
        assertEquals(1, Regex("\"key\":\"wikiDomain\"").findAll(patched).count(),
            "wikiDomain must be replaced, not duplicated")
    }

    @Test
    fun standoffPlacesBecomeRegionAndCoordinateFields() {
        val places = resource("rei_sample.places.meta.xml")
        val exported = generateTar("places_export", "rei_sample.krill.tar", resource("rei_sample.zip"), places)
        val withoutPlaces = generateTar("places_base", "rei_sample.krill.tar", resource("rei_sample.zip"))
        val (merged, _) = mergeTar("places_merge", withoutPlaces, places)

        for (texts in listOf(readTarJson(exported), readTarJson(merged))) {
            val berlin = texts.getValue("REI-RBR-00473.json.gz")
            fun field(key: String, value: String, type: String) =
                """{"key":"$key","@type":"koral:field","value":$value,"type":"type:$type"}"""
            assertContains(berlin, field("pubPlaceRegion", "\"D-Nordost\"", "string"))
            assertContains(berlin, field("pubPlaceSubregion", "\"D-Nordost (Berlin)\"", "string"))
            assertContains(berlin, field("pubPlaceLat", "52520", "integer"))
            assertContains(berlin, field("pubPlaceLon", "13405", "integer"))

            // Without regions there are only coordinates, and they are rounded
            val bonn = texts.getValue("REI-RBR-01123.json.gz")
            assertContains(bonn, field("pubPlaceLat", "50736", "integer"))
            assertFalse(bonn.contains("pubPlaceRegion"))

            // A reference to an undeclared place is skipped
            assertFalse(texts.getValue("REI-RBR-01561.json.gz").contains("pubPlaceLat"))
        }
    }

    @Test
    fun mergeWarnsAndIgnoresTextsNotInTar() {
        val wud24Tar = File(resource("wud24_sample.krill.tar"))
        val (merged, log) = mergeTar("ignore_missing", wud24Tar, resource("rei_sample.tree_tagger.zip"))

        // Nothing to patch: all entries must be byte-identical copies
        val inEntries = readTarEntries(wud24Tar)
        val outEntries = readTarEntries(merged)
        assertEquals(inEntries.keys.toList(), outEntries.keys.toList())
        inEntries.forEach { (name, bytes) ->
            assertTrue(bytes.contentEquals(outEntries[name]!!), "$name should be unchanged")
        }

        assertTrue(log.exists(), "Merge log file should exist")
        val logText = log.readText()
        assertContains(logText, "Ignoring text REI_RBR.00473")
        assertContains(logText, "not present in")
    }

    // ------------------------------------------------------------------
    // Phase 2: annotation foundry merge
    // ------------------------------------------------------------------

    @Test
    fun mergedTreeTaggerFoundryMatchesFullGeneration() {
        val (merged, _) = mergeTar("tt_merge", baseTar, resource("rei_sample.tree_tagger.zip"))

        val fullJson = readTarJson(ttTar)
        val mergedJson = readTarJson(merged)
        assertEquals(fullJson.keys, mergedJson.keys)
        fullJson.forEach { (name, expected) ->
            assertEquals(expected, mergedJson[name], "Merged JSON should equal full generation for $name")
        }
    }

    @Test
    fun mergedMaltDependenciesMatchFullGeneration() {
        val full = generateTar(
            "malt_full", "rei_sample.krill.tar",
            resource("rei_sample.zip"), resource("rei_sample.malt.zip")
        )
        val (merged, _) = mergeTar("malt_merge", baseTar, resource("rei_sample.malt.zip"))

        val fullJson = readTarJson(full)
        val mergedJson = readTarJson(merged)
        assertEquals(fullJson.keys, mergedJson.keys)
        fullJson.forEach { (name, expected) ->
            assertEquals(expected, mergedJson[name], "Merged JSON should equal full generation for $name")
        }
    }

    @Test
    fun mergedMultipleFoundriesMatchFullGeneration() {
        val full = generateTar(
            "multi_full", "rei_sample.krill.tar",
            resource("rei_sample.zip"), resource("rei_sample.tree_tagger.zip"),
            resource("rei_sample.malt.zip"), resource("rei_sample.opennlp.zip")
        )
        val (merged, _) = mergeTar(
            "multi_merge", baseTar,
            resource("rei_sample.tree_tagger.zip"), resource("rei_sample.malt.zip"),
            resource("rei_sample.opennlp.zip")
        )

        val fullJson = readTarJson(full)
        val mergedJson = readTarJson(merged)
        assertEquals(fullJson.keys, mergedJson.keys)
        fullJson.forEach { (name, expected) ->
            assertEquals(expected, mergedJson[name], "Merged JSON should equal full generation for $name")
        }
    }

    @Test
    fun mergeReplacesExistingFoundry() {
        // Re-merging the same tree_tagger annotations into a tar that already has
        // them must be idempotent (replace, not duplicate).
        val (merged, _) = mergeTar("tt_replace", ttTar, resource("rei_sample.tree_tagger.zip"))

        val fullJson = readTarJson(ttTar)
        val mergedJson = readTarJson(merged)
        assertEquals(fullJson.keys, mergedJson.keys)
        fullJson.forEach { (name, expected) ->
            assertEquals(expected, mergedJson[name], "Replacing a foundry with itself must be idempotent for $name")
        }
    }

    /** Copy of a resource ZIP with only the entries whose file name is in [files], as dir/<same name>. */
    private fun filteredZip(key: String, zipName: String, vararg files: String): String {
        val target = File(newTempDir(key), zipName)
        java.util.zip.ZipFile(resource(zipName)).use { zip ->
            java.util.zip.ZipOutputStream(target.outputStream()).use { out ->
                zip.entries().asSequence().filter { it.name.substringAfterLast('/') in files }.forEach { entry ->
                    out.putNextEntry(java.util.zip.ZipEntry(entry.name))
                    zip.getInputStream(entry).use { it.copyTo(out) }
                    out.closeEntry()
                }
            }
        }
        return target.path
    }

    @Test
    fun mergeKeepsOtherLayersOfTheSameFoundry() {
        // Adding a layer to a foundry the tar already has (e.g. corenlp/ne.xml to
        // corenlp morpho) must not drop the foundry's existing layers
        val full = generateTar("corenlp_full", "wud24_sample.krill.tar",
            resource("wud24_sample.zip"), resource("wud24_sample.corenlp.zip"))
        val morphoOnly = generateTar("corenlp_morpho", "wud24_sample.krill.tar",
            resource("wud24_sample.zip"), filteredZip("corenlp_m", "wud24_sample.corenlp.zip", "morpho.xml"))
        val (merged, _) = mergeTar("corenlp_add", morphoOnly,
            filteredZip("corenlp_cs", "wud24_sample.corenlp.zip", "constituency.xml", "sentences.xml"))

        val fullJson = readTarJson(full)
        val mergedJson = readTarJson(merged)
        assertEquals(fullJson.keys, mergedJson.keys)
        fullJson.forEach { (name, expected) ->
            assertContains(expected, "corenlp/p:")
            assertContains(expected, "<>:corenlp/c:")
            assertEquals(expected, mergedJson[name], "Merged JSON should equal full generation for $name")
        }
    }

    @Test
    fun singleThreadedExportEqualsParallelExport() {
        val inputs = arrayOf("rei_sample.zip", "rei_sample.opennlp.zip", "rei_sample.tree_tagger.zip").map { resource(it) }.toTypedArray()
        val single = readTarJson(generateTar("krill_j1", "rei_sample.krill.tar", "-j", "1", *inputs))
        val parallel = readTarJson(generateTar("krill_j4", "rei_sample.krill.tar", "-j", "4", *inputs))
        assertEquals(3, parallel.size)
        assertEquals(parallel.keys, single.keys)
        parallel.forEach { (name, expected) -> assertEquals(expected, single[name], "-j 1 should equal -j 4 for $name") }
    }

    @Test
    fun textsTooLargeToPatchAreCopiedUnchanged() {
        val out = File(newTempDir("too_large"), "out.krill.tar")
        val stats = KrillTarMerger(java.util.logging.Logger.getAnonymousLogger(), 2, maxPatchBytes = 100)
            .merge(baseTar, out, { { json -> json.replace("REI", "XXX") } })

        val input = readTarEntries(baseTar)
        val output = readTarEntries(out)
        assertEquals(input.keys, output.keys)
        input.forEach { (name, bytes) -> assertTrue(bytes.contentEquals(output[name]), "$name must be unchanged") }
        assertEquals(input.keys.filter { it.endsWith(".json.gz") }.sorted(), stats.tooLarge.sorted())
    }

    @Test
    fun mergeSupportsLz4CompressedTars() {
        val outputDir = newTempDir("lz4_base")
        val exitCode = debug(arrayOf("-t", "krill", "-q", "--lz4", "-D", outputDir.path, resource("rei_sample.zip")))
        assertEquals(0, exitCode)
        val lz4Tar = File(outputDir, "rei_sample.krill.tar")
        assertTrue(lz4Tar.exists())

        val (merged, _) = mergeTar("lz4_merge", lz4Tar, resource("rei_sample.tree_tagger.zip"))
        val entries = readTarEntries(merged)
        assertTrue(entries.keys.all { it.endsWith(".json.lz4") }, "Entries should stay LZ4-compressed")
        val json = net.jpountz.lz4.LZ4FrameInputStream(
            ByteArrayInputStream(entries.getValue("REI-RBR-00473.json.lz4"))
        ).bufferedReader().use { it.readText() }
        assertContains(json, "tt/p:")
        assertContains(json, "treetagger/morpho")
    }

    @Test
    fun remergingHeadersFromBaseZipIsIdempotent() {
        // The base ZIP carries the same headers the tar was built from, so re-merging
        // it must leave every text's JSON unchanged (data/tokens/structure entries are
        // ignored, header-derived fields regenerate to identical values).
        val (merged, log) = mergeTar("header_remerge", baseTar, resource("rei_sample.zip"))

        val baseJson = readTarJson(baseTar)
        val mergedJson = readTarJson(merged)
        assertEquals(baseJson.keys, mergedJson.keys)
        baseJson.forEach { (name, expected) ->
            assertEquals(expected, mergedJson[name], "Re-merging identical headers must not change $name")
        }
        assertContains(log.readText(), "cannot change the base tokenization")
    }

    // ------------------------------------------------------------------
    // CLI semantics
    // ------------------------------------------------------------------

    @Test
    fun mergeRejectsNonKrillOutputFormat() {
        val exitCode = debug(arrayOf("-t", "conllu", baseTar.path, resource("rei_sample.tree_tagger.zip")))
        assertNotEquals(0, exitCode, "Tar input without -t krill must be rejected")
    }

    @Test
    fun mergeRequiresNewData() {
        val outputDir = newTempDir("merge_no_data")
        val exitCode = debug(arrayOf("-t", "krill", "-q", "-D", outputDir.path, baseTar.path))
        assertNotEquals(0, exitCode, "Merging without any new input must be rejected")
    }
}
