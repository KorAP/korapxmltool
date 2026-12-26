package de.ids_mannheim.korapxmltools

import de.ids_mannheim.korapxmltools.formatters.KrillJsonGenerator.StandoffField
import org.apache.commons.compress.archivers.tar.TarArchiveInputStream
import org.junit.After
import org.junit.Before
import java.io.ByteArrayOutputStream
import java.io.File
import java.io.PrintStream
import java.util.zip.GZIPInputStream
import java.util.zip.ZipEntry
import java.util.zip.ZipOutputStream
import javax.json.Json
import javax.json.JsonObject
import kotlin.test.Test
import kotlin.test.assertContains
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertFalse
import kotlin.test.assertNotEquals
import kotlin.test.assertTrue

/** Looking up publication places in tables (--places). */
class PlaceTablesTest {
    private val errContent = ByteArrayOutputStream()
    private val originalErr = System.err
    private val dir = File.createTempFile("places", "").apply { delete(); mkdirs() }

    private val german = "# a comment\nname\tlat\tlon\tspellings\n" +
        "Freiburg im Breisgau\t47.996\t7.8522\tFreiburg i. Br.|Freiburg\nBasel\t47.558\t7.573\tBasel, Schweiz\nBerlin\t52.520\t13.405\t\n"
    private val regions = "# newspapers\ncorpus\tregion\tsubregion\ttitle\nBDZ\tD-Südwest\tD-Südwest (Baden)\tA title\n" +
        "BDZ99\tCH\t\tAnother title\nREI\tD-Nordost\tD-Nordost (Berlin)\t\n"

    @Before
    fun setUp() = System.setErr(PrintStream(errContent))

    @After
    fun tearDown() {
        System.setErr(originalErr)
        dir.deleteRecursively()
    }

    private fun resource(path: String): String = Thread.currentThread().contextClassLoader.getResource(path)!!.path

    private fun tables(places: String, regions: String? = null): File {
        File(dir, "places.tsv").writeText(places)
        File(dir, "regions.tsv").apply { delete() }.let { if (regions != null) it.writeText(regions) }
        return dir
    }

    /** A corpus whose headers contain only the given elements, keyed by path ("" is the corpus header). */
    private fun corpus(sigle: String, headers: Map<String, String>): String {
        val zip = File(dir, "$sigle.zip")
        ZipOutputStream(zip.outputStream()).use { out ->
            fun add(name: String, content: String) {
                out.putNextEntry(ZipEntry(name))
                out.write(content.toByteArray())
                out.closeEntry()
            }
            headers.forEach { (path, place) ->
                add("$sigle$path/header.xml", "<idsHeader>$place</idsHeader>")
                if (path.count { it == '/' } == 2) {
                    val docId = sigle + path.replaceFirst("/", "_").replaceFirst("/", ".")
                    add("$sigle$path/data.xml", "<raw_text docid=\"$docId\"><text>x</text></raw_text>")
                    val span = "<layer docid=\"$docId\"><spanList><span id=\"s0\" from=\"0\" to=\"1\"/></spanList></layer>"
                    add("$sigle$path/base/tokens.xml", span)
                    add("$sigle$path/struct/structure.xml", span)
                }
            }
        }
        return zip.path
    }

    private fun export(vararg args: String): Map<String, String> {
        val out = File(dir, "out.tar")
        assertEquals(0, debug(arrayOf("-q", "-f", "-j", "4", "-t", "krill", "-o", out.path, *args)), errContent.toString())
        val texts = mutableMapOf<String, String>()
        TarArchiveInputStream(out.inputStream()).use { tar ->
            generateSequence { tar.nextEntry }.forEach { entry ->
                texts[entry.name.removeSuffix(".json.gz")] = GZIPInputStream(tar.readAllBytes().inputStream()).reader().readText()
            }
        }
        return texts
    }

    /** The fields made from the tables. */
    private fun placeFields(json: String): Map<String, String> =
        Json.createReader(json.reader()).readObject().getJsonArray("fields").map { it as JsonObject }
            .filter { it.getString("key").matches(Regex("pubPlace.+")) }
            .also { fields -> assertEquals(fields.size, fields.distinctBy { it.getString("key") }.size) }
            .associate { it.getString("key").removePrefix("pubPlace") to it["value"].toString().trim('"') }

    @Test
    fun inheritanceSpellingsAndUnknownPlaces() {
        val zip = corpus("BDZ03", mapOf(
            "" to "<pubPlace key=\"DE\">Freiburg i. Br.</pubPlace>", "/JAN" to "", "/JAN/00001" to "",
            "/JAN/00002" to "<pubPlace/>", "/JAN/00003" to "<pubPlace>Basel,\n Schweiz</pubPlace>",
            "/JAN/00004" to "<pubPlace>Tr&#xE4;umen &amp; Co</pubPlace>", "/JAN/00005" to "<pubPlace>Tra\u0308umen &amp; Co</pubPlace>",
            "/FEB" to "<pubPlace>Berlin</pubPlace>", "/FEB/00001" to "",
            "/FEB/00002" to "<pubPlace> </pubPlace><pubPlace>Basel</pubPlace>"))
        val fields = export("--places", tables(german, regions).path, zip).mapValues { placeFields(it.value) - "Key" }

        val region = mapOf("Region" to "D-Südwest", "Subregion" to "D-Südwest (Baden)")
        val freiburg = region + mapOf("Lat" to "47996", "Lon" to "7852")
        val berlin = region + mapOf("Lat" to "52520", "Lon" to "13405")
        assertEquals(mapOf("BDZ03-JAN-00001" to freiburg, "BDZ03-JAN-00002" to freiburg,
            "BDZ03-JAN-00003" to region + mapOf("Lat" to "47558", "Lon" to "7573"),
            "BDZ03-JAN-00004" to emptyMap(), "BDZ03-JAN-00005" to emptyMap(),
            "BDZ03-FEB-00001" to berlin, "BDZ03-FEB-00002" to berlin), fields)

        // Reported once with the number of texts, but no error (exit code 0, see export)
        val reports = File(dir, "out.log").readLines().filter { it.contains("not found in") }
        assertEquals(1, reports.size, reports.toString())
        assertContains(reports.single(), "\"Träumen & Co\" not found in $dir (2 text(s))")
    }

    @Test
    fun otherLanguagesAndRegions() {
        // Regions of places instead of corpora, one level, no regions.tsv, decomposed characters
        val table = "name\tlat\tlon\tspellings\tcounty\tname in English\n" +
            "Iași\t47.167\t27.6\tIaşi|Jassy\tIași\tJassy\nTromsø\t69.649\t18.955\t\tTroms\t\n" +
            "A\u030alesund\t62.472\t6.155\t\tMøre og Romsdal\t\nΑθήνα\t37.984\t23.728\t\tΑττική\tAthens\n" +
            "São Paulo\t-23.5475\t-46.63611\t\tSão Paulo\t\n"
        val fields = export("--places", tables(table).path, corpus("X", mapOf("" to "", "/A" to "",
            "/A/1" to "<pubPlace>Iaşi</pubPlace>", "/A/2" to "<pubPlace>\u00c5lesund</pubPlace>",
            "/A/3" to "<pubPlace><settlement>Troms\u00f8</settlement></pubPlace>",
            "/A/4" to "<pubPlace><!-- capital -->Αθήνα</pubPlace>",
            "/A/5" to "<pubPlace><a>São</a><b>Paulo</b></pubPlace>"))).mapValues { placeFields(it.value) }
        assertEquals(mapOf(
            "X-A-1" to mapOf("County" to "Iași", "Name in English" to "Jassy", "Lat" to "47167", "Lon" to "27600"),
            "X-A-2" to mapOf("County" to "Møre og Romsdal", "Lat" to "62472", "Lon" to "6155"),
            "X-A-3" to mapOf("County" to "Troms", "Lat" to "69649", "Lon" to "18955"),
            "X-A-4" to mapOf("County" to "Αττική", "Name in English" to "Athens", "Lat" to "37984", "Lon" to "23728"),
            "X-A-5" to mapOf("County" to "São Paulo", "Lat" to "-23547", "Lon" to "-46636")), fields)
    }

    @Test
    fun regionsOfTheCorpusTakePrecedence() {
        val tables = PlaceTables(tables(german.replace("spellings", "spellings\tregion\tsubregion\tcounty")
            .replace(Regex("(?m)^(\\w[^\t]*\t[\\d.]+\t.*)$"), "$1\tr\ts\tc"), regions))
        fun regionsOf(corpus: String) = tables.fieldsFor(corpus, "Berlin")!!.filter { it.type == "type:string" }
            .associate { it.key to it.value }
        val ofPlace = mapOf<String, Any>("pubPlaceRegion" to "r", "pubPlaceSubregion" to "s", "pubPlaceCounty" to "c")
        assertEquals(ofPlace, regionsOf("Z15"))
        assertEquals(ofPlace + mapOf("pubPlaceRegion" to "D-Südwest", "pubPlaceSubregion" to "D-Südwest (Baden)"), regionsOf("BDZ03"))
        // The exact sigle goes first, and an empty region of the corpus removes the one of the place
        assertEquals(mapOf<String, Any>("pubPlaceRegion" to "CH", "pubPlaceCounty" to "c"), regionsOf("BDZ99"))
        assertEquals(null, tables.fieldsFor("Z15", "berlin"))
    }

    @Test
    fun corpusWithoutRegionsGetsCoordinatesOnly() {
        assertEquals(listOf(StandoffField("pubPlaceLat", "type:integer", 52520), StandoffField("pubPlaceLon", "type:integer", 13405)),
            PlaceTables(tables(german, regions)).fieldsFor("Z15", "Berlin"))
    }

    @Test
    fun sameOutputAsWithStandoffMetadata() {
        val zip = resource("rei_sample.zip")
        val standoff = resource("rei_sample.places.meta.xml")
        val withStandoff = export(zip, standoff)
        val withTables = export("--places", tables(german, regions).path, zip)
        assertEquals("52520", placeFields(withTables.getValue("REI-RBR-00473"))["Lat"])
        assertEquals(withStandoff["REI-RBR-00473"], withTables["REI-RBR-00473"])

        // The stand-off file wins as a whole: Bonn without the region from the tables
        assertNotEquals(withStandoff["REI-RBR-01123"], withTables["REI-RBR-01123"])
        val both = export("--places", dir.path, zip, standoff)
        assertEquals(withStandoff["REI-RBR-01123"], both["REI-RBR-01123"])
        assertEquals(withTables["REI-RBR-01561"], both["REI-RBR-01561"])

        // Other stand-off layers and annotation ZIPs do not matter
        val more = export("--places", dir.path, zip, resource("rei_sample.tree_tagger.zip"), resource("rei_sample.domains.meta.xml"))
        assertEquals(withTables.mapValues { placeFields(it.value) }, more.mapValues { placeFields(it.value) })
        assertContains(more.getValue("REI-RBR-00473").toString(), "wikiDomain")
    }

    @Test
    fun invalidTablesAreRejected() {
        val header = "name\tlat\tlon\tspellings\n"
        for ((places, message) in listOf(
            header + "Berlin\t52.5\t13.4" to "line 2: expected 4 columns, got 3",
            header + "Berlin\tnorth\t13.4\t" to "lat must be a number",
            header + "Berlin\tNaN\t13.4\t" to "lat must be a number",
            header + "Berlin\t90.1\t13.4\t" to "from -90.0 to 90.0",
            header + "Berlin\t52.5\t-180.1\t" to "from -180.0 to 180.0",
            "name\tlat\tspellings\n" to "no column 'lon'",
            "# only a comment\n" to "is empty")) {
            assertContains(assertFailsWith<IllegalArgumentException> { PlaceTables(tables(places)) }.message!!, message)
        }
        PlaceTables(tables(german.replace("\n", "\r\n") + "\r\n")) // line ends and blank lines do not matter
        assertFailsWith<IllegalArgumentException> { PlaceTables(tables(german, "sigle\tregion\nBDZ\tx\n")) }
        tables(german)
        java.nio.file.Files.createSymbolicLink(File(dir, "regions.tsv").toPath(), File(dir, "missing").toPath())
        assertFailsWith<IllegalArgumentException> { PlaceTables(dir) }
        File(dir, "places.tsv").writeBytes(german.toByteArray() + "K\u00f6ln\t50.9\t6.9\t\n".toByteArray(Charsets.ISO_8859_1))
        assertFailsWith<IllegalArgumentException> { PlaceTables(dir) }
    }

    @Test
    fun errorsBeforeTheExportStarts() {
        val zip = resource("rei_sample.zip")
        val out = File(dir, "new.tar")
        for (places in listOf(File(dir, "missing"), dir, tables("name\tlat\tlon\tspellings\nBerlin\t1\n"))) {
            errContent.reset()
            assertNotEquals(0, debug(arrayOf("-q", "-t", "krill", "-o", out.path, "--places", places.path, zip)))
            assertContains(errContent.toString(), "ERROR: --places: ")
            assertContains(errContent.toString(), "places.tsv")
        }
        tables(german)
        assertNotEquals(0, debug(arrayOf("-q", "-t", "conllu", "--places", dir.path, zip)))
        assertNotEquals(0, debug(arrayOf("-q", "-t", "krill", "-o", out.path, "--places", dir.path, resource("wud24_sample.krill.tar"),
            resource("wud24_sample.opennlp.zip"))))
        errContent.reset()
        assertNotEquals(0, debug(arrayOf("-q", "-t", "krill", "-o", out.path, "--places", dir.path, resource("wud24_sample.krill.tar"))))
        assertContains(errContent.toString(), "--places is only supported for the Krill export")
        assertFalse(out.exists())
        assertTrue(File(dir, "places.tsv").exists())
    }
}
