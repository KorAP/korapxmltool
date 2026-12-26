package de.ids_mannheim.korapxmltools

import org.apache.commons.compress.archivers.zip.ZipFile
import org.junit.After
import org.junit.Before
import java.io.ByteArrayOutputStream
import java.io.File
import java.io.PrintStream
import java.net.URL
import java.util.concurrent.TimeUnit
import java.util.zip.ZipEntry
import java.util.zip.ZipOutputStream
import kotlin.test.Test
import kotlin.test.assertContains
import kotlin.test.assertEquals
import kotlin.test.assertFails
import kotlin.test.assertFalse
import kotlin.test.assertTrue

/** Exit codes when texts or layers are missing from the output (#82). */
class ExitCodeTest {
    private val errContent = ByteArrayOutputStream()
    private val outContent = ByteArrayOutputStream()
    private val originalErr = System.err
    private val originalOut = System.out
    private val dir = File.createTempFile("exit_code", "").apply { delete(); mkdirs() }

    @Before
    fun setUp() {
        System.setErr(PrintStream(errContent))
        System.setOut(PrintStream(outContent))
    }

    @After
    fun tearDown() {
        System.setErr(originalErr)
        System.setOut(originalOut)
        dir.deleteRecursively()
    }

    private fun loadResource(path: String): URL =
        Thread.currentThread().contextClassLoader.getResource(path)!!

    private fun openZip(name: String): ZipFile = ZipFile.builder().setFile(loadResource(name).path).get()

    /** Copy of a fixture ZIP in [dir]; [change] returns the new content of an entry. */
    private fun changedCopy(name: String, change: (String, ByteArray) -> ByteArray): String {
        val copy = File(dir, name)
        ZipOutputStream(copy.outputStream()).use { out ->
            openZip(name).use { zip ->
                zip.entries.asSequence().filter { !it.isDirectory }.forEach { entry ->
                    out.putNextEntry(ZipEntry(entry.name))
                    out.write(change(entry.name, zip.getInputStream(entry).use { it.readBytes() }))
                    out.closeEntry()
                }
            }
        }
        return copy.path
    }

    private val xmlDeclaration = "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n"

    private fun zipOf(name: String, content: String, entries: List<String>): String {
        val zip = File(dir, name)
        ZipOutputStream(zip.outputStream()).use { out ->
            entries.forEach { out.putNextEntry(ZipEntry(it)); out.write(content.toByteArray()); out.closeEntry() }
        }
        return zip.path
    }

    private fun firstOnly(suffix: String, change: (ByteArray) -> ByteArray): (String, ByteArray) -> ByteArray {
        var done = false
        return { name, content ->
            if (!done && name.endsWith(suffix)) { done = true; change(content) } else content
        }
    }

    private fun truncated(content: ByteArray) = content.copyOf(content.size / 2)

    private fun krill(vararg zips: String, threads: Int = 2) =
        debug(arrayOf("-q", "-f", "-j", "$threads", "-t", "krill", "-D", dir.path, *zips))

    private fun textsInTar(tar: String): Int =
        ProcessBuilder("tar", "-tf", File(dir, tar).path).start().inputStream.bufferedReader().readLines().size

    @Test
    fun completeKrillExportSucceeds() {
        assertEquals(0, krill(loadResource("wud24_sample.zip").path, loadResource("wud24_sample.spacy.zip").path))
        assertFalse(errContent.toString().contains("ERROR"), errContent.toString())
    }

    @Test
    fun brokenAnnotationsFailKrillExport() {
        val base = loadResource("wud24_sample.zip").path
        // morpho.xml is read with StAX, constituency.xml with DOM
        for ((zip, layer) in listOf("wud24_sample.spacy.zip" to "morpho.xml", "wud24_sample.corenlp.zip" to "constituency.xml")) {
            for (threads in listOf(1, 4)) {
                errContent.reset()
                File(dir, "wud24_sample.krill.log").delete()
                assertEquals(1, krill(base, changedCopy(zip, firstOnly(layer, ::truncated)), threads = threads), "$layer, -j $threads")
                val summary = "The output is incomplete, 1 error(s)"
                assertContains(errContent.toString(), summary)
                assertContains(errContent.toString(), layer)
                assertContains(File(dir, "wud24_sample.krill.log").readText(), summary)
                assertEquals(3, textsInTar("wud24_sample.krill.tar"), "The other layers and texts are still exported")
            }
        }
    }

    @Test
    fun brokenBaseFilesAndUnreadableZipsFailKrillExport() {
        for (file in listOf("data.xml", "tokens.xml", "structure.xml", "header.xml")) {
            assertEquals(1, krill(changedCopy("wud24_sample.zip", firstOnly(file, ::truncated))), "truncated $file")
            assertEquals(1, krill(changedCopy("wud24_sample.zip", firstOnly(file) { ByteArray(0) })), "empty $file")
        }
        val noZip = File(dir, "wud24_sample.spacy.zip").apply { writeText("not a ZIP") }
        assertEquals(1, krill(loadResource("wud24_sample.zip").path, noZip.path))
    }

    @Test
    fun brokenAnnotationsFailOtherFormats() {
        changedCopy("wud24_sample.zip") { _, content -> content }
        val spacy = changedCopy("wud24_sample.spacy.zip", firstOnly("morpho.xml", ::truncated))
        for (threads in listOf("1", "4")) {
            assertEquals(1, debug(arrayOf("-q", "-j", threads, "-t", "conllu", spacy)), "conllu, -j $threads")
        }
        val brokenBase = changedCopy("wud24_sample.zip", firstOnly("tokens.xml", ::truncated))
        for (format in listOf("conllu", "w2v", "now")) {
            assertEquals(1, debug(arrayOf("-q", "-j", "4", "-t", format, brokenBase)), format)
        }
        assertEquals(1, debug(arrayOf("-q", "-f", "-j", "2", "-t", "zip", "-A", "cat", "-D", dir.path, brokenBase)))
    }

    @Test
    fun brokenAnnotationsFailKrillTarMerge() {
        val tar = loadResource("wud24_sample.krill.tar").path
        val out = File(dir, "merged.tar").path
        assertEquals(0, debug(arrayOf("-q", "-t", "krill", "-o", out, tar, loadResource("wud24_sample.opennlp.zip").path)))
        val broken = changedCopy("wud24_sample.opennlp.zip", firstOnly("morpho.xml", ::truncated))
        assertEquals(1, debug(arrayOf("-q", "-f", "-t", "krill", "-o", out, tar, broken)))

        errContent.reset()
        val noZip = File(dir, "wud24_sample.spacy.zip").apply { writeText("not a ZIP") }
        assertEquals(1, debug(arrayOf("-q", "-f", "-t", "krill", "-o", out, tar, noZip.path)))
        assertContains(errContent.toString(), "The output is incomplete, 1 error(s)")
    }

    @Test
    fun outOfMemoryFailsKrillTarMerge() {
        val tar = File(loadResource("wud24_sample.krill.tar").path)
        fun merge(message: String?) = KrillTarMerger(java.util.logging.Logger.getAnonymousLogger(), 2)
            .merge(tar, File(dir, "merged.tar"), { { throw OutOfMemoryError(message) } })
        for (message in listOf(null, "Java heap space", "GC overhead limit exceeded", "Metaspace")) {
            assertFails("$message") { merge(message) }
        }
        // Only the text is too long for Java
        assertEquals(3, merge("Required array length 2147483639 + 9 is too large").tooLarge.size)
    }

    @Test
    fun emptyFilesOfTextsWithTokensFail() {
        val base = changedCopy("wud24_sample.zip") { _, content -> content }
        val spacy = changedCopy("wud24_sample.spacy.zip", firstOnly("morpho.xml") { ByteArray(0) })
        for (threads in listOf(1, 4)) {
            assertEquals(1, krill(base, spacy, threads = threads), "krill, -j $threads")
            assertEquals(1, debug(arrayOf("-q", "-j", "$threads", "-t", "conllu", spacy)), "conllu, -j $threads")
        }
        val onlyDeclaration = changedCopy("wud24_sample.spacy.zip", firstOnly("morpho.xml") { xmlDeclaration.toByteArray() })
        assertEquals(1, krill(base, onlyDeclaration), "only an XML declaration")
        val tar = loadResource("wud24_sample.krill.tar").path
        assertEquals(1, debug(arrayOf("-q", "-t", "krill", "-o", File(dir, "merged.tar").path, tar, spacy)))
        // Texts excluded by --sigle-pattern do not matter
        val empty = openZip("wud24_sample.spacy.zip").use { it.entries.asSequence().first { e -> e.name.endsWith("morpho.xml") }.name }
        val other = if (empty.contains("I0083")) "K0086" else "I0083"
        for (args in listOf(arrayOf(tar, spacy), arrayOf(base, spacy))) {
            assertEquals(0, debug(arrayOf("-q", "-f", "-t", "krill", "-p", other, "-o", File(dir, "merged.tar").path, *args)))
        }
        // Base ZIP with its own tokenization instead of base/tokens.xml
        val ownTokens = changedCopy("dck_sample.zip", firstOnly("cmc/morpho.xml") { ByteArray(0) })
        assertEquals(1, krill(ownTokens))
        assertEquals(1, debug(arrayOf("-q", "-t", "conllu", ownTokens)))
    }

    @Test
    fun summaryCountsAllErrorsAndListsTheFirst() {
        val noDocId = changedCopy("wud24_sample.spacy.zip") { name, content ->
            if (name.endsWith(".xml")) "<layer/>".toByteArray() else content
        }
        val layers = openZip("wud24_sample.spacy.zip").use { zip -> zip.entries.asSequence().count { it.name.endsWith(".xml") } }
        assertTrue(layers > 5)
        assertEquals(1, krill(loadResource("wud24_sample.zip").path, noDocId))
        val summary = errContent.toString().lines().first { it.contains("The output is incomplete") }
        assertContains(summary, "$layers error(s)")
        assertEquals(5, summary.split("no docid attribute").size - 1)
        assertTrue(summary.endsWith("; ..."), summary)
    }

    @Test
    fun rejectedAnnotatorOutputFails() {
        val annotator = "sed 's/^# foundry.*/# global.columns = NONSENSE/'"
        assertEquals(1, debug(arrayOf("-q", "-f", "-j", "2", "-t", "zip", "-A", annotator, "-D", dir.path,
            loadResource("wud24_sample.zip").path)))
        assertContains(errContent.toString(), "annotation of WUD24")
    }

    @Test
    fun unusedMetadataFilesAreNoErrors() {
        val base = changedCopy("wud24_sample.zip") { _, content -> content }
        for (content in listOf("", "<metadata/>", "<metadata")) {
            val corenlp = changedCopy("wud24_sample.corenlp.zip") { name, old -> if (name.endsWith("/metadata.xml")) content.toByteArray() else old }
            assertEquals(0, krill(base, corenlp), "krill, '$content'")
            assertEquals(0, debug(arrayOf("-q", "-t", "conllu", corenlp)), "conllu, '$content'")
        }
    }

    @Test
    fun emptyTextsAndEmptyAnnotationFilesAreNoErrors() {
        // M21/FEB/04748 has no tokens; annotation tools leave files without content for such texts
        for (content in listOf("", xmlDeclaration)) {
            val annotations = zipOf("m21_empty_sample.corenlp.zip", content,
                listOf("constituency", "morpho", "dependency", "sentences", "tokens").map { "M21/FEB/04748/corenlp/$it.xml" })
            for (threads in listOf(1, 4)) {
                assertEquals(0, krill(loadResource("m21_empty_sample.zip").path, annotations, threads = threads), "'$content', -j $threads")
            }
        }
        val log = File(dir, "m21_empty_sample.krill.log").readText()
        assertContains(log, "no tokens (empty text")
        assertContains(log, "Ignoring empty annotation file M21/FEB/04748/corenlp/constituency.xml")
        assertFalse(log.contains("ERROR"), log)
    }

    @Test
    fun outOfMemoryEndsTheProcess() {
        // One text with far more annotations than fit into the heap, next to the normal ones
        changedCopy("wud24_sample.zip") { _, content -> content }
        val name = openZip("wud24_sample.spacy.zip").use { zip ->
            zip.entries.asSequence().first { it.name.endsWith("morpho.xml") }.name
        }
        val spacy = File(dir, "wud24_sample.spacy.zip")
        ZipOutputStream(spacy.outputStream().buffered()).use { out ->
            out.putNextEntry(ZipEntry(name))
            val docId = name.split("/").let { "${it[0]}_${it[1]}.${it[2]}" }
            out.write("<layer docid=\"$docId\"><spanList>".toByteArray())
            for (i in 0 until 1_000_000) {
                out.write(("<span id=\"s_$i\" from=\"$i\" to=\"${i + 1}\"><fs type=\"lex\"><f name=\"lex\"><fs>" +
                    "<f name=\"lemma\">l$i</f></fs></f></fs></span>").toByteArray())
            }
            out.write("</spanList></layer>".toByteArray())
            out.closeEntry()
        }
        val base = File(dir, "wud24_sample.zip").path
        for (args in listOf(listOf("-j", "1", "-t", "krill", base), listOf("-j", "4", "-t", "krill", base),
            listOf("-j", "1", "-t", "conllu"), listOf("-j", "4", "-t", "conllu"))) {
            val stderr = File(dir, "stderr")
            val log = File(dir, "wud24_sample.krill.log").apply { delete() }
            val process = ProcessBuilder(listOf("${System.getProperty("java.home")}/bin/java", "-Xmx64m",
                "-cp", System.getProperty("java.class.path"), "de.ids_mannheim.korapxmltools.KorapXmlToolKt",
                "-q", "-f", "-D", dir.path) + args + spacy.path)
                .redirectOutput(File(dir, "stdout")).redirectError(stderr).start()
            try {
                assertTrue(process.waitFor(3, TimeUnit.MINUTES), "$args must end by itself")
                assertEquals(1, process.exitValue(), "$args: ${stderr.readText()}")
                assertContains(stderr.readText(), "KORAPXMLTOOL_XMX", message = "$args")
                if ("krill" in args) assertContains(log.readText(), "KORAPXMLTOOL_XMX", message = "$args")
            } finally {
                process.destroyForcibly()
            }
        }
    }
}
