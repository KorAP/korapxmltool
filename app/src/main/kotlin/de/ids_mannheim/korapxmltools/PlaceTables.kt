package de.ids_mannheim.korapxmltools

import de.ids_mannheim.korapxmltools.formatters.KrillJsonGenerator.StandoffField
import org.w3c.dom.Node
import java.io.File
import java.io.IOException
import java.nio.file.Files
import java.nio.file.LinkOption
import java.text.Normalizer

/**
 * Coordinates and regions of publication places, read from tab-separated tables in [dir] (UTF-8, lines
 * starting with # are comments, the first other line names the columns):
 *
 * - places.tsv: name, lat, lon (decimal degrees), spellings (separated by |)
 * - regions.tsv (optional): corpus (sigle, with or without the year), title
 *
 * Each further column is a kind of region, under any name, e.g. county. Regions of a corpus take
 * precedence over those of its places. Immutable, so all threads can share it.
 *
 * @throws IllegalArgumentException if a table is missing or invalid
 */
class PlaceTables(dir: File) {
    private class Place(val lat: Double, val lon: Double, val regions: Map<String, String>)

    private val placeBySpelling = HashMap<String, Place>()
    private val regionsByCorpus = HashMap<String, Map<String, String>>()

    init {
        readTable(File(dir, "places.tsv"), "name", "lat", "lon") { row, where ->
            fun degrees(column: String, max: Double): Double =
                row.getValue(column).toDoubleOrNull()?.takeIf { it in -max..max }
                    ?: throw IllegalArgumentException("$where: $column must be a number from -$max to $max: '${row[column]}'")
            val place = Place(degrees("lat", 90.0), degrees("lon", 180.0), regionsIn(row))
            (listOf(row.getValue("name")) + row["spellings"].orEmpty().split('|'))
                .filter { it.isNotEmpty() }.forEach { placeBySpelling[it] = place }
        }
        val regions = File(dir, "regions.tsv")
        // A dangling symbolic link is an error, not a missing table
        if (Files.exists(regions.toPath(), LinkOption.NOFOLLOW_LINKS)) {
            readTable(regions, "corpus") { row, _ -> regionsByCorpus[row.getValue("corpus")] = regionsIn(row) }
        }
    }

    /** The Krill fields for a publication place in the given [spelling], or null if it is unknown. */
    fun fieldsFor(corpusSigle: String, spelling: String): List<StandoffField>? {
        val place = placeBySpelling[spelling] ?: return null
        // A sigle without its year stands for all years: RHZ for RHZ03
        val ofCorpus = regionsByCorpus[corpusSigle] ?: regionsByCorpus[corpusSigle.trimEnd { it.isDigit() }]
        return StandoffMetadata.placeFields("pubPlace", (place.regions + ofCorpus.orEmpty()).toList(), place.lat, place.lon)
    }

    private fun regionsIn(row: Map<String, String>) = row.filterKeys { it !in NOT_A_REGION }

    private fun readTable(file: File, vararg required: String, addRow: (Map<String, String>, String) -> Unit) {
        var columns: List<String>? = null
        fun readLine(index: Int, line: String) {
            if (line.isBlank() || line.startsWith("#")) return
            val where = "$file, line ${index + 1}"
            val cells = normalize(line).split('\t')
            val names = columns
            if (names == null) {
                required.firstOrNull { it !in cells }?.let { throw IllegalArgumentException("$where: no column '$it'") }
                columns = cells
            } else {
                require(cells.size == names.size) { "$where: expected ${names.size} columns, got ${cells.size}" }
                addRow(names.zip(cells).toMap(), where)
            }
        }
        try {
            // Unlike File.useLines, rejects invalid UTF-8
            Files.newBufferedReader(file.toPath()).useLines { it.forEachIndexed(::readLine) }
        } catch (e: IOException) {
            throw IllegalArgumentException("Cannot read $file as UTF-8 text: $e")
        }
        requireNotNull(columns) { "$file is empty" }
    }

    companion object {
        private val NOT_A_REGION = setOf("name", "lat", "lon", "spellings", "corpus", "title")
        private val WHITE_SPACE = Regex("(?U)\\s+")

        /** The same letter with a diacritic can be encoded in one or two characters. */
        private fun normalize(text: String): String = Normalizer.normalize(text, Normalizer.Form.NFC)

        /** Text of a `<pubPlace>` as it is looked up: nested tags and white space become single spaces. */
        fun spellingOf(pubPlace: Node): String {
            val text = StringBuilder()
            fun append(node: Node) {
                if (node.nodeType == Node.TEXT_NODE || node.nodeType == Node.CDATA_SECTION_NODE) text.append(node.nodeValue)
                else {
                    text.append(' ')
                    for (i in 0 until node.childNodes.length) append(node.childNodes.item(i))
                    text.append(' ')
                }
            }
            append(pubPlace)
            return normalize(text.replace(WHITE_SPACE, " ").trim())
        }
    }
}
