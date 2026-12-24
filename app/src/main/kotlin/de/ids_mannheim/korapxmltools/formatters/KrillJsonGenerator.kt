package de.ids_mannheim.korapxmltools.formatters

import de.ids_mannheim.korapxmltools.KorapXmlTool.MorphoSpan
import de.ids_mannheim.korapxmltools.KorapXmlTool.Span
import de.ids_mannheim.korapxmltools.NamedEntities
import de.ids_mannheim.korapxmltools.NamedEntitySpan
import de.ids_mannheim.korapxmltools.NonBmpString
import java.util.SortedSet
import java.util.logging.Logger

/**
 * Generator for Krill JSON output format.
 * Krill is a search engine format used by KorAP that includes metadata, tokens, 
 * morphological annotations, dependencies, and structural spans.
 */
object KrillJsonGenerator {
    private val LOGGER = Logger.getLogger(KrillJsonGenerator::class.java.name)
    private val BASE_STRUCTURE_FOUNDRIES = setOf("base", "dereko")

    fun resolveHeaderMetadata(
        textId: String,
        textHeaderMetadata: Map<String, Any>,
        corpusMetadata: Map<String, Map<String, Any>>,
        docMetadata: Map<String, Map<String, Any>>
    ): MutableMap<String, Any> {
        val resolved = mutableMapOf<String, Any>()
        val textIdWithSlashes = textId.replace("_", "/").replace(".", "/")
        val sigleParts = textIdWithSlashes.split("/")
        val corpusSigle = sigleParts.firstOrNull().orEmpty()
        val docSigle = sigleParts.take(2).joinToString("/")

        mergeMeaningfulMetadata(resolved, corpusMetadata[corpusSigle])
        mergeMeaningfulMetadata(resolved, docMetadata[docSigle])
        mergeMeaningfulMetadata(resolved, textHeaderMetadata)
        normalizeRequiredDates(resolved)
        return resolved
    }

    /**
     * Data class representing a complete Krill text with all annotations.
     */
    data class KrillTextData(
        var textId: String,
        var textContent: NonBmpString? = null,
        var headerMetadata: MutableMap<String, Any> = mutableMapOf(),
        var tokens: Array<Span>? = null,
        var sentences: Array<Span>? = null,
        var morphoByFoundry: MutableMap<String, MutableMap<String, MorphoSpan>> = mutableMapOf(),
        var structureSpans: MutableList<StructureSpan> = mutableListOf(),
        var extractedAttributes: MutableMap<String, String> = mutableMapOf(),
        var lpSentencesCollected: Boolean = false,
        var sentencesCollectedByFoundry: MutableSet<String> = mutableSetOf(),
        var constituencyCollectedByFoundry: MutableSet<String> = mutableSetOf(),
        // Named-entity spans (multi-token or legacy per-token), keyed by foundry
        var namedEntitySpansByFoundry: MutableMap<String, MutableList<NamedEntitySpan>> = mutableMapOf(),
        var namedEntityCollectedByFoundry: MutableSet<String> = mutableSetOf(),
        var namedEntityFileCountByFoundry: MutableMap<String, Int> = mutableMapOf(),
        // Layer of each foundry's span annotations: "ne", or another span layer such as "speech"
        var spanLayerByFoundry: MutableMap<String, String> = mutableMapOf(),
        // Extra metadata fields derived from stand-off metadata files, already
        // resolved to their final Krill type/value (see StandoffMetadata).
        var standoffFields: MutableList<StandoffField> = mutableListOf()
    )

    /**
     * A ready-to-emit Krill metadata field coming from a stand-off metadata file.
     *
     * @param key   the Krill field name (koral:field "key")
     * @param type  the Krill field type, e.g. "type:keywords" or "type:attachement"
     * @param value either a List<String> (keywords), a Number (integer) or a String (everything else)
     */
    data class StandoffField(
        val key: String,
        val type: String,
        val value: Any
    )

    /**
     * Represents a structural span (sentence, paragraph, text, etc.) in Krill format.
     */
    data class StructureSpan(
        val layer: String,  // e.g., "base/s:s", "dereko/s:p"
        val from: Int,
        val to: Int,
        val tokenFrom: Int,
        val tokenTo: Int,
        val depth: Int,
        val attributes: Map<String, String> = emptyMap()
    )

    /**
     * Generate complete Krill JSON for a text.
     * 
     * @param textData The complete text data with annotations
     * @param corpusMetadata Map of corpus-level metadata
     * @param docMetadata Map of document-level metadata
     * @param includeNonWordTokens Whether to include non-word tokens in output
     * @return JSON string in Krill format
     */
    fun generate(
        textData: KrillTextData,
        corpusMetadata: Map<String, MutableMap<String, Any>>,
        docMetadata: Map<String, MutableMap<String, Any>>,
        includeNonWordTokens: Boolean,
        legacyFieldNames: Boolean = false
    ): String {
        val sb = StringBuilder()
        generateTo(sb, textData, corpusMetadata, docMetadata, includeNonWordTokens, legacyFieldNames)
        return sb.toString()
    }

    /** Short layer prefix used in the token stream and layerInfos, or null for "base". */
    fun foundryPrefix(foundry: String): String? = when (foundry) {
        "base" -> null
        "tree_tagger" -> "tt"
        "marmot-malt" -> "marmot"
        else -> foundry
    }

    /** Full foundry name used in the "foundries" summary string. */
    fun foundryFullNameForPrefix(prefix: String): String =
        if (prefix == "tt") "treetagger" else prefix

    /**
     * Layer descriptors (e.g. "p=tokens", "d=rels") a foundry's morpho data
     * contributes to layerInfos. Shared between [generateTo] and the tar merge path.
     */
    fun computeFoundryLayers(foundry: String, morphoData: Collection<MorphoSpan>?): SortedSet<String> {
        val layers = sortedSetOf<String>()

        // Check if this foundry has dependency annotations
        val hasDependencies = morphoData?.any {
            it.head != null && it.head != "_" && it.deprel != null && it.deprel != "_"
        } ?: false

        if (hasDependencies) {
            layers.add("d=rels")
        }

        // Check if this foundry has lemma annotations
        val hasLemma = morphoData?.any {
            it.lemma != null && it.lemma != "_"
        } ?: false
        if (hasLemma) {
            layers.add("l=tokens")
        }

        // Check if this foundry has POS annotations (xpos or upos)
        val hasPos = morphoData?.any {
            (it.xpos != null && it.xpos != "_") || (it.upos != null && it.upos != "_")
        } ?: false
        if (hasPos) {
            layers.add("p=tokens")
        }

        // Check if this foundry has morphological features
        val hasFeatures = morphoData?.any {
            it.feats != null && it.feats != "_"
        } ?: false
        if (hasFeatures) {
            layers.add("m=tokens")
        }

        // Check if this foundry has UPOS (skip for tree_tagger)
        if (foundry != "tree_tagger") {
            val hasUpos = morphoData?.any {
                it.upos != null && it.upos != "_"
            } ?: false
            if (hasUpos) {
                layers.add("u=tokens")
            }
        }

        // Extra inline w-attribute layers (norm, orig, phon, trans) and named
        // entities are rare; a single short-circuiting scan gates the
        // per-layer checks so corpora without them pay at most one extra pass.
        val hasExtra = morphoData?.any {
            (it.norm != null && it.norm != "_") || (it.orig != null && it.orig != "_") ||
            (it.phon != null && it.phon != "_") || (it.trans != null && it.trans != "_") ||
            (it.ne != null && it.ne != "_")
        } ?: false
        if (hasExtra) {
            // hasExtra is only true when morphoData is non-null, so the
            // compiler smart-casts it here (no safe call needed).
            if (morphoData.any { it.norm != null && it.norm != "_" }) layers.add("norm=tokens")
            if (morphoData.any { it.orig != null && it.orig != "_" }) layers.add("orig=tokens")
            if (morphoData.any { it.phon != null && it.phon != "_" }) layers.add("phon=tokens")
            if (morphoData.any { it.trans != null && it.trans != "_" }) layers.add("trans=tokens")
            if (morphoData.any { it.ne != null && it.ne != "_" }) layers.add("ne=tokens")
        }
        return layers
    }

    /**
     * The "foundries" summary: the dereko entries, then every other foundry once, sorted by
     * name and followed by all its layers (sentences, structure, dependency, morpho, ...), as
     * in korapxml2krill. Shared between [generateTo] and the tar merge path.
     */
    fun foundriesSummary(
        derekoEntries: List<String>,
        sentenceFoundries: Set<String>,
        constituencyFoundries: Set<String>,
        annotationLayers: Map<String, Set<String>>
    ): List<String> {
        val layersByFoundry = sortedMapOf<String, SortedSet<String>>()
        sentenceFoundries.forEach { layersByFoundry.getOrPut(it) { sortedSetOf() }.add("sentences") }
        constituencyFoundries.forEach { layersByFoundry.getOrPut(it) { sortedSetOf() }.add("structure") }
        annotationLayers.forEach { (foundry, layers) -> layersByFoundry.getOrPut(foundry) { sortedSetOf() }.addAll(layers) }

        val result = derekoEntries.toMutableList()
        layersByFoundry.forEach { (foundry, layers) ->
            if (foundry !in result) result.add(foundry)
            layers.forEach { layer -> "$foundry/$layer".let { if (it !in result) result.add(it) } }
        }
        return result
    }

    /** Resolve a CoNLL-U or offset-based head reference to a 0-based token index, or null. */
    internal fun resolveHeadIndex(headStr: String, offsetToIndex: Map<String, Int>): Int? =
        if (headStr.contains("-")) {
            offsetToIndex[headStr]
        } else {
            val idx = headStr.toIntOrNull()
            if (idx != null && idx > 0) idx - 1 else null
        }

    internal fun isRootHead(headStr: String): Boolean =
        headStr == "0" || (headStr.contains("-") && headStr.startsWith("0-"))

    /** Inverse dependency edge annotation ("<:foundry/d:rel$<b>32<i>dependent"). */
    internal fun inverseDependencyAnnotation(prefix: String, deprel: String, dependentIndex: Int): String =
        "<:$prefix/d:${deprel.escapeKrillValue()}\$<b>32<i>$dependentIndex"

    /** Span annotation for a structural span whose token range is already resolved. */
    internal fun structureSpanAnnotation(span: StructureSpan): String =
        if (span.attributes.isEmpty()) {
            "<>:${span.layer}\$<b>64<i>${span.from}<i>${span.to}<i>${span.tokenTo}<b>${span.depth}"
        } else {
            "<>:${span.layer}\$<b>64<i>${span.from}<i>${span.to}<i>${span.tokenTo}<b>${span.depth}<s>${span.depth}"
        }

    /**
     * Resolve tokenFrom/tokenTo (exclusive) of a structural span against the token
     * list, mirroring the resolution used during full generation.
     */
    fun resolveStructureSpanTokenRange(span: StructureSpan, tokens: List<Span>): StructureSpan {
        if (span.tokenFrom >= 0 && span.tokenTo >= 0) {
            return span
        }
        var tokenFrom = lowerBoundTokenFrom(tokens, span.from)
        if (tokenFrom >= tokens.size || tokens[tokenFrom].from >= span.to) {
            tokenFrom = -1
        }

        var lastTokenIndex = upperBoundTokenTo(tokens, span.to) - 1
        if (lastTokenIndex < 0 || tokens[lastTokenIndex].to <= span.from) {
            lastTokenIndex = -1
        }

        // Handle edge cases
        if (tokenFrom == -1) tokenFrom = 0
        if (lastTokenIndex == -1) lastTokenIndex = tokens.size - 1

        // tokenTo is exclusive: one past the last token
        return span.copy(tokenFrom = tokenFrom, tokenTo = lastTokenIndex + 1)
    }

    /**
     * Resolve one foundry's raw [NamedEntitySpan]s against [tokens] into:
     * 1. Krill [StructureSpan]s (`<>:<prefix>/ne:<tag>$<b>64<i>from<i>to<i>tokenTo<b>depth`)
     * 2. Bare per-token annotations (`<prefix>/ne:<tag>`) projected onto every covered token
     *    (not for the span-only layers in [NamedEntities.OTHER_SPAN_LAYERS]).
     *
     * Shared between [generateTo] and [KrillJsonPatcher] so fresh exports and tar merges
     * emit identical stream entries.
     */
    internal fun resolveNamedEntitiesForFoundry(
        prefix: String?,
        rawSpans: List<NamedEntitySpan>?,
        sortAlternatives: Boolean,
        tokens: List<Span>,
        sentences: Array<Span>?,
        layer: String = "ne"
    ): Pair<List<StructureSpan>, Map<Int, List<String>>> {
        if (prefix == null || rawSpans.isNullOrEmpty() || tokens.isEmpty()) {
            return emptyList<StructureSpan>() to emptyMap()
        }
        val resolved = NamedEntities.resolveForKrill(rawSpans, tokens, NamedEntities.sentencesClosing(layer, sentences), sortAlternatives)
        val onTokens = layer !in NamedEntities.OTHER_SPAN_LAYERS
        if (resolved.isEmpty()) return emptyList<StructureSpan>() to emptyMap()

        val spans = ArrayList<StructureSpan>(resolved.size)
        val tokenTags = HashMap<Int, MutableList<String>>()
        for (ne in resolved) {
            val escaped = ne.tag.escapeKrillValue()
            spans.add(
                StructureSpan(
                    layer = "$prefix/$layer:$escaped",
                    from = ne.from,
                    to = ne.to,
                    tokenFrom = ne.tokenFrom,
                    tokenTo = ne.tokenTo,
                    depth = ne.depth
                )
            )
            if (!onTokens) continue
            val term = "$prefix/$layer:$escaped"
            for (tokIdx in ne.tokenFrom until ne.tokenTo) {
                val list = tokenTags.getOrPut(tokIdx) { mutableListOf() }
                if (term !in list) list.add(term)
            }
        }
        return spans to tokenTags
    }

    /**
     * The raw (unquoted) stream annotations a single foundry contributes to one
     * token: morphological features, POS, lemma, UPOS, extra w-attribute layers,
     * named entities, and the outgoing/ROOT dependency edge. Shared between
     * [forEachStreamItem] and the tar merge path so both emit identical strings.
     */
    internal fun morphoAnnotationsForToken(
        prefix: String?,
        foundry: String,
        morphoSpan: MorphoSpan?,
        token: Span,
        index: Int,
        offsetToIndex: Map<String, Int>,
        neTokenAnnotations: List<String>? = null
    ): List<String> {
        val tokenAnnotations = mutableListOf<String>()

        if (prefix != null && morphoSpan != null) {
            // Morphological features (sorted)
            if (morphoSpan.feats != null && morphoSpan.feats != "_") {
                val features = mutableListOf<String>()
                morphoSpan.feats!!.split("|").forEach { feat ->
                    val parts = feat.split("=")
                    if (parts.size == 2) {
                        val key = parts[0].lowercase().escapeKrillValue()
                        val value = parts[1].lowercase().escapeKrillValue()
                        features.add("$prefix/m:$key:$value")
                    }
                }
                features.sorted().forEach { tokenAnnotations.add(it) }
            }

            // POS (xpos) with optional byte encoding - sorted by descending probability
            if (morphoSpan.xpos != null && morphoSpan.xpos != "_") {
                val xposList = morphoSpan.xpos!!.split("|")
                val miscList = if (morphoSpan.misc != null && morphoSpan.misc != "_") {
                    morphoSpan.misc!!.split("|")
                } else {
                    emptyList()
                }

                // Sort by descending probability if probabilities are available
                val sortedPairs = if (miscList.size == xposList.size &&
                                     miscList.all { it.toDoubleOrNull() != null }) {
                    xposList.mapIndexed { index, xpos ->
                        val certainty = miscList[index].toDoubleOrNull() ?: 0.0
                        Pair(xpos, certainty)
                    }.sortedByDescending { it.second }
                } else {
                    // If probabilities don't match, keep original order
                    xposList.mapIndexed { index, xpos ->
                        val certainty = if (index < miscList.size) {
                            miscList[index].toDoubleOrNull()
                        } else {
                            null
                        }
                        Pair(xpos, certainty)
                    }
                }

                sortedPairs.forEach { (xpos, certainty) ->
                    if (certainty != null && sortedPairs.size > 1) {
                        val payload = kotlin.math.round(certainty * 255).toInt()
                        tokenAnnotations.add("$prefix/p:${xpos.escapeKrillValue()}\$<b>129<b>$payload")
                    } else {
                        tokenAnnotations.add("$prefix/p:${xpos.escapeKrillValue()}")
                    }
                }
            }

            // Lemma - sorted by descending probability if probabilities are available
            if (morphoSpan.lemma != null && morphoSpan.lemma != "_") {
                val lemmaList = morphoSpan.lemma!!.split("|").distinct()
                val miscList = if (morphoSpan.misc != null && morphoSpan.misc != "_") {
                    morphoSpan.misc!!.split("|")
                } else {
                    emptyList()
                }

                // Extract probabilities from misc (exclude Offset= parts)
                val probabilities = miscList.filter { !it.startsWith("Offset=") }
                    .mapNotNull { it.toDoubleOrNull() }

                val sortedLemmas = if (probabilities.size == lemmaList.size) {
                    // Sort by descending probability
                    lemmaList.mapIndexed { index, lemma ->
                        val certainty = probabilities.getOrNull(index) ?: 0.0
                        Pair(lemma, certainty)
                    }.sortedByDescending { it.second }.map { it.first }
                } else {
                    // If probabilities don't match, keep original order
                    lemmaList
                }

                sortedLemmas.forEach { lemma ->
                    tokenAnnotations.add("$prefix/l:${lemma.escapeKrillValue()}")
                }
            }

            // UPOS (skip for tree_tagger as it only has xpos)
            if (morphoSpan.upos != null && morphoSpan.upos != "_" && foundry != "tree_tagger") {
                tokenAnnotations.add("$prefix/u:${morphoSpan.upos!!.escapeKrillValue()}")
            }

            // Extra inline w-attribute layers (norm, orig, phon, trans),
            // each emitted under its own key like pos (p:) and lemma (l:).
            if (morphoSpan.norm != null && morphoSpan.norm != "_") {
                morphoSpan.norm!!.split("|").forEach {
                    tokenAnnotations.add("$prefix/norm:${it.escapeKrillValue()}")
                }
            }
            if (morphoSpan.orig != null && morphoSpan.orig != "_") {
                morphoSpan.orig!!.split("|").forEach {
                    tokenAnnotations.add("$prefix/orig:${it.escapeKrillValue()}")
                }
            }
            if (morphoSpan.phon != null && morphoSpan.phon != "_") {
                morphoSpan.phon!!.split("|").forEach {
                    tokenAnnotations.add("$prefix/phon:${it.escapeKrillValue()}")
                }
            }
            if (morphoSpan.trans != null && morphoSpan.trans != "_") {
                morphoSpan.trans!!.split("|").forEach {
                    tokenAnnotations.add("$prefix/trans:${it.escapeKrillValue()}")
                }
            }
        }

        // Named entities (bare token tags projected from NE spans, e.g. corenlp/ne:PER)
        if (!neTokenAnnotations.isNullOrEmpty()) {
            neTokenAnnotations.forEach { tokenAnnotations.add(it) }
        } else if (prefix != null && morphoSpan != null && morphoSpan.ne != null && morphoSpan.ne != "_") {
            morphoSpan.ne!!.split("|").forEach {
                NamedEntities.parseTag(it)?.label?.let { label ->
                    val term = "$prefix/ne:${label.escapeKrillValue()}"
                    if (term !in tokenAnnotations) tokenAnnotations.add(term)
                }
            }
        }

        // Dependency relations
        if (morphoSpan != null && morphoSpan.head != null && morphoSpan.head != "_" && morphoSpan.deprel != null && morphoSpan.deprel != "_") {
            // Head can be either an offset (e.g., "100-110") or a token index (e.g., "1")
            val headStr = morphoSpan.head!!
            val resolvedHeadIndex = resolveHeadIndex(headStr, offsetToIndex)

            if (resolvedHeadIndex != null) {
                // Regular dependency - outgoing edge to head
                tokenAnnotations.add(">:$prefix/d:${morphoSpan.deprel!!.escapeKrillValue()}\$<b>32<i>$resolvedHeadIndex")
            } else if (isRootHead(headStr)) {
                // ROOT node - use incoming edge format with full span info
                tokenAnnotations.add("<:$prefix/d:${morphoSpan.deprel!!.escapeKrillValue()}\$<b>34<i>${token.from}<i>${token.to}<i>$index<i>1")
            }
        }

        return tokenAnnotations
    }

    // Krill metadata field keys that were named misleadingly early on. By default we
    // emit the corrected names; the original names map to their proper meaning:
    //   textClass  -> dmozDomain (DMOZ-based topic-domain classification)
    //   textDomain -> idsColumn  (normalised newspaper column / Ressort)
    // Pass legacyFieldNames=true to keep the historical keys.
    private val CORRECTED_FIELD_NAMES = mapOf(
        "textClass" to "dmozDomain",
        "textDomain" to "idsColumn"
    )

    /** Where a metadata field object originated. The Krill tar merge path uses this
     *  to apply different replacement policies per origin. */
    enum class FieldOrigin { SIGLE, HEADER, STANDOFF }

    /** A ready-to-emit metadata field: its emitted key and complete JSON object. */
    data class FieldEntry(val key: String, val json: String, val origin: FieldOrigin)

    /**
     * Build the metadata field objects for a text, in emission order (sigles, header
     * fields, stand-off fields). Shared between [generateTo] and the Krill tar merge
     * path so both produce identical field JSON.
     */
    fun buildMetadataFieldEntries(
        textData: KrillTextData,
        corpusMetadata: Map<String, Map<String, Any>>,
        docMetadata: Map<String, Map<String, Any>>,
        legacyFieldNames: Boolean = false
    ): List<FieldEntry> {
        val fields = mutableListOf<FieldEntry>()

        // Extract corpus, doc, and text sigle from textId (e.g., "WUD24_I0083.95367")
        // Convert underscores to slashes for proper format
        val textIdWithSlashes = textData.textId.replace("_", "/").replace(".", "/")
        val sigleParts = textIdWithSlashes.split("/")
        if (sigleParts.size >= 3) {
            fields.add(FieldEntry("corpusSigle", jsonObject(listOf(
                "value" to jsonString(sigleParts[0]),
                "type" to jsonString("type:string"),
                "@type" to jsonString("koral:field"),
                "key" to jsonString("corpusSigle")
            )), FieldOrigin.SIGLE))
            fields.add(FieldEntry("docSigle", jsonObject(listOf(
                "@type" to jsonString("koral:field"),
                "value" to jsonString("${sigleParts[0]}/${sigleParts[1]}"),
                "type" to jsonString("type:string"),
                "key" to jsonString("docSigle")
            )), FieldOrigin.SIGLE))
            fields.add(FieldEntry("textSigle", jsonObject(listOf(
                "@type" to jsonString("koral:field"),
                "type" to jsonString("type:string"),
                "value" to jsonString(textIdWithSlashes),
                "key" to jsonString("textSigle")
            )), FieldOrigin.SIGLE))
        }

        val resolvedHeaderMetadata = resolveHeaderMetadata(
            textId = textData.textId,
            textHeaderMetadata = textData.headerMetadata,
            corpusMetadata = corpusMetadata,
            docMetadata = docMetadata
        )

        // Add additional metadata fields from header with correct types
        val fieldOrder = listOf(
            "corpusEditor", "distributor", "editor", "translator", "externalLink", "publisher", "reference",
            "creationDate", "pubDate", "textClass", "award", "availability", "language",
            "ISBN", "URN", "pubPlace", "pubPlaceKey",
            "textType", "textTypeArt", "textTypeRef", "textDomain", "textColumn",
            "author", "title", "subTitle", "corpusAuthor", "corpusTitle", "corpusSubTitle", "docTitle", "docAuthor",
            "textExternalLink"
        )

        fieldOrder.forEach { key ->
            val value = resolvedHeaderMetadata[key] ?: return@forEach

            // Determine field type and value format
            val (fieldType, fieldValue) = when (key) {
                "creationDate", "pubDate" -> {
                    "type:date" to jsonString(value.toString())
                }
                "textClass", "award" -> {
                    "type:keywords" to when (value) {
                        is List<*> -> jsonArray(value.map { jsonString(it.toString()) })
                        else -> jsonArray(listOf(jsonString(value.toString())))
                    }
                }
                "availability", "language", "ISBN", "pubPlace", "pubPlaceKey",
                "textType", "textTypeArt", "textTypeRef", "textDomain", "textColumn" -> {
                    "type:string" to jsonString(value.toString())
                }
                "URN" -> {
                    // URN is stored as a map with urn and url keys
                    when (value) {
                        is Map<*, *> -> {
                            val urn = value["urn"]?.toString() ?: ""
                            val url = value["url"]?.toString() ?: ""
                            val encodedUrn = urn.urlEncode()
                            val encodedUrl = url.urlEncode()
                            "type:attachement" to jsonString("data:application/x.korap-link;title=$encodedUrn,$encodedUrl")
                        }
                        else -> {
                            // Fallback if URN is stored as plain string (shouldn't happen)
                            "type:string" to jsonString(value.toString())
                        }
                    }
                }
                "translator" -> {
                    // Check environment variable for type
                    val translatorAsText = System.getenv("K2K_TRANSLATOR_TEXT")?.isNotEmpty() == true ||
                        System.getProperty("K2K_TRANSLATOR_TEXT")?.isNotEmpty() == true
                    if (translatorAsText) {
                        "type:text" to jsonString(value.toString())
                    } else {
                        "type:attachement" to jsonString("data:,${value.toString()}")
                    }
                }
                "publisher" -> {
                    // Check environment variable for type
                    val publisherAsString = System.getenv("K2K_PUBLISHER_STRING")?.isNotEmpty() == true ||
                        System.getProperty("K2K_PUBLISHER_STRING")?.isNotEmpty() == true
                    if (publisherAsString) {
                        "type:string" to jsonString(value.toString())
                    } else {
                        "type:attachement" to jsonString("data:,${value.toString()}")
                    }
                }
                "author", "title", "subTitle", "corpusAuthor", "corpusTitle", "corpusSubTitle", "docTitle", "docAuthor" -> {
                    "type:text" to jsonString(value.toString())
                }
                "externalLink" -> {
                    val url = value.toString()
                    // Prefer an explicit link title (e.g. "Wikipedia", "GENIOS", "Süddeutsche
                    // Zeitung", "DGD" set by ExternalLinkResolver), then publisher, then "Link".
                    val title = resolvedHeaderMetadata["externalLinkTitle"]?.toString()
                        ?: resolvedHeaderMetadata["publisher"]?.toString() ?: "Link"
                    val encodedUrl = url.replace(":", "%3A").replace("/", "%2F")
                    "type:attachement" to jsonString("data:application/x.korap-link;title=$title,$encodedUrl")
                }
                "textExternalLink" -> {
                    val url = value.toString()
                    val title = resolvedHeaderMetadata["textExternalLinkTitle"]?.toString()
                        ?: resolvedHeaderMetadata["publisher"]?.toString() ?: "Link"
                    val encodedUrl = url.replace(":", "%3A").replace("/", "%2F")
                    "type:attachement" to jsonString("data:application/x.korap-link;title=$title,$encodedUrl")
                }
                else -> {
                    // corpusEditor, distributor, editor, reference - all ATTACHMENT
                    "type:attachement" to jsonString("data:,${value.toString()}")
                }
            }

            val outKey = if (legacyFieldNames) key else CORRECTED_FIELD_NAMES[key] ?: key
            fields.add(FieldEntry(outKey, jsonObject(listOf(
                "key" to jsonString(outKey),
                "@type" to jsonString("koral:field"),
                "value" to fieldValue,
                "type" to jsonString(fieldType)
            )), FieldOrigin.HEADER))
        }

        // Stand-off metadata fields (already typed/selected upstream). Skip any key
        // that a header field above already emitted, so stand-off never clobbers it.
        val emittedKeys = (if (sigleParts.size >= 3)
            mutableSetOf("corpusSigle", "docSigle", "textSigle") else mutableSetOf())
        emittedKeys.addAll(resolvedHeaderMetadata.keys)
        textData.standoffFields.forEach { field ->
            if (field.key == "tokenSource" || !emittedKeys.add(field.key)) return@forEach
            val fieldValue = when (val v = field.value) {
                is List<*> -> jsonArray(v.map { jsonString(it.toString()) })
                is Number -> v.toString()
                else -> jsonString(v.toString())
            }
            fields.add(FieldEntry(field.key, jsonObject(listOf(
                "key" to jsonString(field.key),
                "@type" to jsonString("koral:field"),
                "value" to fieldValue,
                "type" to jsonString(field.type)
            )), FieldOrigin.STANDOFF))
        }

        return fields
    }

    fun generateTo(
        out: Appendable,
        textData: KrillTextData,
        corpusMetadata: Map<String, MutableMap<String, Any>>,
        docMetadata: Map<String, MutableMap<String, Any>>,
        includeNonWordTokens: Boolean,
        legacyFieldNames: Boolean = false
    ) {
        val sb = StringBuilder()
        sb.append("{")

        // @context, @type, and version
        sb.append("\"@context\":\"http://korap.ids-mannheim.de/ns/koral/0.4/context.jsonld\",")
        sb.append("\"@type\":\"koral:corpus\",")
        sb.append("\"version\":\"0.4\",")

        // fields (metadata)
        sb.append("\"fields\":[")
        sb.append(buildMetadataFieldEntries(textData, corpusMetadata, docMetadata, legacyFieldNames)
            .joinToString(",") { it.json })
        sb.append("],")

        // data section
        sb.append("\"data\":{")
        sb.append("\"text\":${jsonString(textData.textContent?.toString() ?: "")},")

        val sentenceSpanFoundries = textData.structureSpans.foundriesWithSentenceSpans()
        val constituencySpanFoundries = textData.structureSpans.foundriesWithConstituencySpans()
        val externalSentenceFoundries = sentenceSpanFoundries.filterNot { it in BASE_STRUCTURE_FOUNDRIES }.toSortedSet()
        val externalConstitFoundries = constituencySpanFoundries.filterNot { it in BASE_STRUCTURE_FOUNDRIES }.toSortedSet()
        val layerInfos = mutableListOf<String>()
        if (textData.sentences != null) {
            layerInfos.add("dereko/s=spans")
        }
        if (includeNonWordTokens) {
            layerInfos.add("base/p=tokens")
        }
        externalSentenceFoundries.forEach { layerInfos.add("$it/s=spans") }
        externalConstitFoundries.forEach { layerInfos.add("$it/c=spans") }

        // Resolve kept tokens and named-entity spans once so layerInfos, foundries, and
        // stream emission always agree.
        val resolvedTokens = resolveTokens(textData, includeNonWordTokens)
        val resolvedNeByFoundry: Map<String, Pair<List<StructureSpan>, Map<Int, List<String>>>> =
            textData.namedEntitySpansByFoundry.entries.associate { (foundry, rawSpans) ->
                val shortFoundry = foundryPrefix(foundry)
                val sortAlternatives = (textData.namedEntityFileCountByFoundry[foundry] ?: 1) > 1
                foundry to resolveNamedEntitiesForFoundry(
                    shortFoundry, rawSpans, sortAlternatives, resolvedTokens, textData.sentences,
                    textData.spanLayerByFoundry[foundry] ?: "ne"
                )
            }

        // Collect layers by foundry type (checking what data actually exists)
        val foundryLayers = mutableMapOf<String, MutableSet<String>>()
        val allAnnotationFoundries = (textData.morphoByFoundry.keys + textData.namedEntitySpansByFoundry.keys).sorted()
        allAnnotationFoundries.forEach { foundry ->
            val shortFoundry = foundryPrefix(foundry)
            if (shortFoundry != null) {
                val layers = foundryLayers.getOrPut(shortFoundry) { mutableSetOf() }
                layers.addAll(computeFoundryLayers(foundry, textData.morphoByFoundry[foundry]?.values))
                if (resolvedNeByFoundry[foundry]?.first?.isNotEmpty() == true) {
                    layers.add(NamedEntities.layerInfo(textData.spanLayerByFoundry[foundry] ?: "ne"))
                }
            }
        }

        // Add foundry layers in sorted order
        foundryLayers.keys.sorted().forEach { foundry ->
            foundryLayers[foundry]?.sorted()?.forEach { layer ->
                layerInfos.add("$foundry/$layer")
            }
        }
        sb.append("\"layerInfos\":${jsonString(layerInfos.joinToString(" "))},")

        // foundries - list all foundries with their layers
        val derekoEntries = if (textData.sentences != null) {
            listOf("dereko", "dereko/structure", "dereko/structure/base-sentences-paragraphs-pagebreaks")
        } else {
            emptyList()
        }
        // Annotation foundries under their full name ("treetagger" instead of "tt"), with the
        // layer format converted: "d=rels" -> "dependency", "p=tokens" -> "morpho", etc.
        val annotationLayers = foundryLayers.entries.associate { (foundry, layers) ->
            foundryFullNameForPrefix(foundry) to layers.map { layer ->
                when {
                    layer.startsWith("d=") -> "dependency"
                    layer.startsWith("l=") || layer.startsWith("p=") || layer.startsWith("m=") || layer.startsWith("u=") ||
                        layer.startsWith("norm=") || layer.startsWith("orig=") ||
                        layer.startsWith("phon=") || layer.startsWith("trans=") -> "morpho"
                    layer.startsWith("ne=") -> "namedentities"
                    else -> layer.split("=")[0]
                }
            }.toSet()
        }
        val foundries = foundriesSummary(derekoEntries, externalSentenceFoundries, externalConstitFoundries, annotationLayers)
        sb.append("\"foundries\":${jsonString(foundries.joinToString(" "))},")

        // Krill stores the token source with the stream, outside the searchable fields.
        textData.headerMetadata["tokenSource"]?.toString()?.takeIf { it.isNotBlank() }?.let { source ->
            sb.append("\"tokenSource\":${jsonString(source)},")
        }

        // name - field name for the data (always "tokens")
        sb.append("\"name\":\"tokens\",")

        // stream - token-level annotations
        sb.append("\"stream\":[")
        out.append(sb.toString())
        appendStream(out, textData, includeNonWordTokens, resolvedTokens, resolvedNeByFoundry)
        out.append("]")

        out.append("}")  // close data
        out.append("}")  // close root
    }

    private fun resolveTokens(textData: KrillTextData, includeNonWordTokens: Boolean): List<Span> {
        val rawTokens = textData.tokens ?: return emptyList()
        val text = textData.textContent ?: NonBmpString("")
        return if (includeNonWordTokens || text.length == 0) {
            rawTokens.toList()
        } else {
            rawTokens.filter { span -> shouldKeepTokenForKrill(text, span) }
        }
    }

    private fun mergeMeaningfulMetadata(target: MutableMap<String, Any>, source: Map<String, Any>?) {
        source?.forEach { (key, value) ->
            if (isMeaningfulMetadataValue(value)) {
                target[key] = value
            }
        }
    }

    private fun normalizeRequiredDates(metadata: MutableMap<String, Any>) {
        val creationDate = (metadata["creationDate"] as? String)?.trim()?.takeIf { it.isNotEmpty() }
        val pubDate = (metadata["pubDate"] as? String)?.trim()?.takeIf { it.isNotEmpty() }

        if (creationDate == null && pubDate != null) {
            metadata["creationDate"] = pubDate
        }
        if (pubDate == null && creationDate != null) {
            metadata["pubDate"] = creationDate
        }
    }

    private fun isMeaningfulMetadataValue(value: Any?): Boolean = when (value) {
        null -> false
        is String -> value.isNotBlank()
        is Collection<*> -> value.isNotEmpty()
        is Map<*, *> -> value.isNotEmpty()
        is Array<*> -> value.isNotEmpty()
        else -> true
    }

    private fun generateStream(textData: KrillTextData, includeNonWordTokens: Boolean): List<String> {
        val result = mutableListOf<String>()
        forEachStreamItem(textData, includeNonWordTokens) { result.add(it) }
        return result
    }

    private fun appendStream(
        out: Appendable,
        textData: KrillTextData,
        includeNonWordTokens: Boolean,
        preResolvedTokens: List<Span>? = null,
        preResolvedNe: Map<String, Pair<List<StructureSpan>, Map<Int, List<String>>>>? = null
    ) {
        var first = true
        forEachStreamItem(textData, includeNonWordTokens, preResolvedTokens, preResolvedNe) { item ->
            if (!first) {
                out.append(",")
            }
            out.append(item)
            first = false
        }
    }

    private fun forEachStreamItem(
        textData: KrillTextData,
        includeNonWordTokens: Boolean,
        preResolvedTokens: List<Span>? = null,
        preResolvedNe: Map<String, Pair<List<StructureSpan>, Map<Int, List<String>>>>? = null,
        emit: (String) -> Unit
    ) {
        val rawTokens = textData.tokens ?: return
        val text = textData.textContent ?: NonBmpString("")
        val sentences = textData.sentences ?: emptyArray()
        val tokens: List<Span> = preResolvedTokens ?: resolveTokens(textData, includeNonWordTokens)
        if (tokens.isEmpty()) {
            LOGGER.fine("No tokens remained for ${textData.textId} after filtering non-word tokens")
            return
        }
        val resolvedNeByFoundry = preResolvedNe ?: textData.namedEntitySpansByFoundry.entries.associate { (foundry, rawSpans) ->
            val shortFoundry = foundryPrefix(foundry)
            val sortAlternatives = (textData.namedEntityFileCountByFoundry[foundry] ?: 1) > 1
            foundry to resolveNamedEntitiesForFoundry(shortFoundry, rawSpans, sortAlternatives, tokens, textData.sentences,
                textData.spanLayerByFoundry[foundry] ?: "ne")
        }
        data class FoundryMorphoData(
            val foundry: String,
            val prefix: String?,
            val morphoSpans: Map<String, MorphoSpan>?,
            val neTokenTags: Map<Int, List<String>>
        )
        val sortedFoundries = (textData.morphoByFoundry.keys + textData.namedEntitySpansByFoundry.keys)
            .sorted()
            .map { foundry ->
                FoundryMorphoData(
                    foundry = foundry,
                    prefix = foundryPrefix(foundry),
                    morphoSpans = textData.morphoByFoundry[foundry],
                    neTokenTags = resolvedNeByFoundry[foundry]?.second ?: emptyMap()
                )
            }

        // Build offset-to-index map for resolving dependency heads and structural spans
        val offsetToIndex = mutableMapOf<String, Int>()
        tokens.forEachIndexed { index, token ->
            offsetToIndex["${token.from}-${token.to}"] = index
        }

        // Collect inverse dependency relations and ROOT dependencies
        data class InverseDep(val dependentIndex: Int, val foundry: String, val deprel: String)
        val inverseDeps = mutableMapOf<Int, MutableList<InverseDep>>()

        tokens.forEachIndexed { index, token ->
            val spanKey = "${token.from}-${token.to}"
            sortedFoundries.forEach { foundryData ->
                val morphoSpan = foundryData.morphoSpans?.get(spanKey)
                if (morphoSpan != null && morphoSpan.head != null && morphoSpan.head != "_" && morphoSpan.deprel != null && morphoSpan.deprel != "_") {
                    val headStr = morphoSpan.head!!
                    val prefix = foundryData.prefix ?: foundryData.foundry

                    // Check if this is a ROOT dependency (head == 0)
                    if (!isRootHead(headStr)) {
                        val resolvedHeadIndex = resolveHeadIndex(headStr, offsetToIndex)

                        if (resolvedHeadIndex != null) {
                            inverseDeps.getOrPut(resolvedHeadIndex) { mutableListOf() }
                                .add(InverseDep(index, prefix, morphoSpan.deprel!!))
                        }
                    }
                }
            }
        }

        // Add base structure spans (sentences, paragraphs, text)
        val baseStructureSpans = mutableListOf<StructureSpan>()

        // Determine the actual end of text from raw tokens (before filtering)
        // This ensures base spans cover the full text including punctuation
        val textEnd = if (rawTokens.isNotEmpty()) rawTokens.last().to else 0

        // Add text span covering entire document (from start of text to end, tokenTo is exclusive)
        if (tokens.isNotEmpty()) {
            baseStructureSpans.add(StructureSpan(
                layer = "base/s:t",
                from = 0,  // Start at beginning of text
                to = textEnd,  // Use raw tokens to include all punctuation
                tokenFrom = 0,
                tokenTo = tokens.size,  // Exclusive end: one past last token index
                depth = 0,
                attributes = emptyMap()
            ))
        }

        // Create base/s:p spans that mirror dereko/s:p elements
        // For each dereko/s:p, create a corresponding base/s:p at depth 1
        textData.structureSpans.filter { it.layer.endsWith(":p") }.forEach { derekoP ->
            baseStructureSpans.add(StructureSpan(
                layer = "base/s:p",
                from = derekoP.from,
                to = derekoP.to,
                tokenFrom = -1,  // Will be resolved later
                tokenTo = -1,
                depth = 1,
                attributes = emptyMap()
            ))
        }

        // Add sentence spans (tokenTo is exclusive: first token after the span)
        var sentenceTokenCursor = 0
        sentences.forEach { sentence ->
            while (sentenceTokenCursor < tokens.size && tokens[sentenceTokenCursor].to <= sentence.from) {
                sentenceTokenCursor++
            }

            var firstTokenIdx = -1
            var lastTokenIdx = -1
            var idx = sentenceTokenCursor
            while (idx < tokens.size && tokens[idx].from < sentence.to) {
                val token = tokens[idx]
                if (token.from >= sentence.from && token.to <= sentence.to) {
                    if (firstTokenIdx == -1) firstTokenIdx = idx
                    lastTokenIdx = idx
                }
                idx++
            }

            if (firstTokenIdx != -1) {
                baseStructureSpans.add(StructureSpan(
                    layer = "base/s:s",
                    from = tokens[firstTokenIdx].from,
                    to = tokens[lastTokenIdx].to,
                    tokenFrom = firstTokenIdx,
                    tokenTo = lastTokenIdx + 1,
                    depth = 2,
                    attributes = emptyMap()
                ))
            }
            sentenceTokenCursor = idx
        }

        // Combine base structure spans with dereko spans
        val allStructureSpans = baseStructureSpans + textData.structureSpans

        // Resolve tokenFrom and tokenTo for structural spans, then add resolved NE spans
        // Note: tokenTo is exclusive (one past the last token index)
        val neStructureSpans = resolvedNeByFoundry.entries
            .sortedBy { it.key }
            .flatMap { it.value.first }
        val resolvedStructureSpans = allStructureSpans.map { span ->
            resolveStructureSpanTokenRange(span, tokens)
        } + neStructureSpans

        val resolvedSentenceFoundries = resolvedStructureSpans.foundriesWithSentenceSpans()
        val resolvedConstitFoundries = resolvedStructureSpans.foundriesWithConstituencySpans()
        val externalSentenceFoundries = resolvedSentenceFoundries.filterNot { it in BASE_STRUCTURE_FOUNDRIES }.toSortedSet()
        val externalConstitFoundries = resolvedConstitFoundries.filterNot { it in BASE_STRUCTURE_FOUNDRIES }.toSortedSet()

        // Group structural spans by their starting token
        val spansByToken = mutableMapOf<Int, MutableList<StructureSpan>>()
        resolvedStructureSpans.forEach { span ->
            spansByToken.getOrPut(span.tokenFrom) { mutableListOf() }.add(span)
        }
        val spanComparator = compareByDescending<StructureSpan> { it.depth }.thenBy { it.layer }
        spansByToken.values.forEach { spans -> spans.sortWith(spanComparator) }

        // Count paragraph spans (name="p") from original document structure only
        // Don't count the base/s:p wrapper we added programmatically
        val paragraphCount = textData.structureSpans.count { it.layer.endsWith(":p") }
        val sentenceCountsByFoundry = resolvedStructureSpans.sentenceCountsByFoundry()
        val externalSentenceCounts = sentenceCountsByFoundry.entries
            .filter { (foundry, _) -> foundry !in BASE_STRUCTURE_FOUNDRIES }
            .sortedBy { it.key }

        tokens.forEachIndexed { index, token ->
            val tokenAnnotations = mutableListOf<String>()
            val spanKey = "${token.from}-${token.to}"

            // Add counts and structural spans only for first token
            if (index == 0) {
                if (paragraphCount > 0) {
                    tokenAnnotations.add(jsonString("-:base/paragraphs\$<i>$paragraphCount"))
                }
                if (sentences.isNotEmpty()) {
                    tokenAnnotations.add(jsonString("-:base/sentences\$<i>${sentences.size}"))
                }
                externalSentenceCounts.forEach { (foundry, count) ->
                    tokenAnnotations.add(jsonString("-:$foundry/sentences\$<i>$count"))
                }
                tokenAnnotations.add(jsonString("-:tokens\$<i>${tokens.size}"))

                // Add all structural spans that start at token 0 or cover the whole document
                val spansAtZero = spansByToken[0].orEmpty()
                spansAtZero.forEach { span ->
                    tokenAnnotations.add(jsonString(structureSpanAnnotation(span)))

                    // Add attribute annotations
                    span.attributes.forEach { (key, value) ->
                        val attrAnnotation = if (value.isEmpty()) {
                            "@:dereko/s:$key\$<b>17<s>${span.depth}<i>${span.tokenTo}"
                        } else {
                            "@:dereko/s:$key:${value.escapeKrillAttribute()}\$<b>17<s>${span.depth}<i>${span.tokenTo}"
                        }
                        tokenAnnotations.add(jsonString(attrAnnotation))
                    }
                }
            } else {
                // Add structural spans that start at this token
                spansByToken[index]?.forEach { span ->
                    tokenAnnotations.add(jsonString(structureSpanAnnotation(span)))

                    span.attributes.forEach { (key, value) ->
                        val attrAnnotation = if (value.isEmpty()) {
                            "@:dereko/s:$key\$<b>17<s>${span.depth}<i>${span.tokenTo}"
                        } else {
                            "@:dereko/s:$key:${value.escapeKrillAttribute()}\$<b>17<s>${span.depth}<i>${span.tokenTo}"
                        }
                        tokenAnnotations.add(jsonString(attrAnnotation))
                    }
                }
            }

            // Token offset annotation
            tokenAnnotations.add(jsonString("_$index\$<i>${token.from}<i>${token.to}"))

            // Get surface form (used for both i: and s: annotations)
            // Get surface form (used for both i: and s: annotations)
            val surfaceForm = if (token.to <= text.length) {
                text.subSequence(token.from, token.to).toString()
            } else {
                ""
            }

            // Add i: annotation (lowercase surface form)
            if (surfaceForm.isNotEmpty()) {
                tokenAnnotations.add(jsonString("i:${surfaceForm.lowercase().escapeKrillValue()}"))
            }

            // Mark non-word tokens (punctuation, symbols, etc.) with a base-layer flag
            if (!shouldKeepTokenForKrill(text, token)) {
                tokenAnnotations.add(jsonString("base/p:_"))
            }

            // Add inverse dependency annotations (<:) for dependents pointing to this token as head
            inverseDeps[index]?.sortedBy { "${it.foundry}/${it.deprel}" }?.forEach { inv ->
                tokenAnnotations.add(jsonString(inverseDependencyAnnotation(inv.foundry, inv.deprel, inv.dependentIndex)))
            }

            // Collect annotations from all foundries for this token
            sortedFoundries.forEach { foundryData ->
                val morphoSpan = foundryData.morphoSpans?.get(spanKey)
                val neTags = foundryData.neTokenTags[index]
                if (morphoSpan != null || !neTags.isNullOrEmpty()) {
                    morphoAnnotationsForToken(
                        foundryData.prefix, foundryData.foundry, morphoSpan, token, index, offsetToIndex, neTags
                    ).forEach { tokenAnnotations.add(jsonString(it)) }
                }
            }

            // Surface form (always last)
            tokenAnnotations.add(jsonString("s:${surfaceForm.escapeKrillValue()}"))

            emit(jsonArray(tokenAnnotations))
        }
    }

    private fun lowerBoundTokenFrom(tokens: List<Span>, target: Int): Int {
        var low = 0
        var high = tokens.size
        while (low < high) {
            val mid = (low + high) ushr 1
            if (tokens[mid].from < target) {
                low = mid + 1
            } else {
                high = mid
            }
        }
        return low
    }

    private fun upperBoundTokenTo(tokens: List<Span>, target: Int): Int {
        var low = 0
        var high = tokens.size
        while (low < high) {
            val mid = (low + high) ushr 1
            if (tokens[mid].to <= target) {
                low = mid + 1
            } else {
                high = mid
            }
        }
        return low
    }

    private fun shouldKeepTokenForKrill(text: NonBmpString, span: Span): Boolean {
        if (text.length == 0) return true
        val safeFrom = span.from.coerceIn(0, text.length)
        val safeTo = span.to.coerceIn(safeFrom, text.length)
        if (safeFrom >= safeTo) return false
        val surface = text.subSequence(safeFrom, safeTo).toString()
        val keep = surface.any { 
            it.isLetterOrDigit() || 
            it == '_' || 
            it.isSurrogate() || 
            Character.getType(it) == Character.OTHER_SYMBOL.toInt() 
        }
        return keep
    }

    // Extension functions for StructureSpan collections

    private fun StructureSpan.splitFoundryAndLayer(): Pair<String, String>? {
        val separatorIdx = layer.indexOf('/')
        if (separatorIdx <= 0 || separatorIdx == layer.length - 1) {
            return null
        }
        val foundry = layer.substring(0, separatorIdx)
        val descriptor = layer.substring(separatorIdx + 1)
        if (foundry.isBlank() || descriptor.isBlank()) {
            return null
        }
        return foundry to descriptor
    }

    private fun Collection<StructureSpan>.foundriesWithSentenceSpans(): Set<String> =
        this.mapNotNull { span ->
            val (foundry, descriptor) = span.splitFoundryAndLayer() ?: return@mapNotNull null
            if (descriptor == "s:s") foundry else null
        }.toSet()

    private fun Collection<StructureSpan>.foundriesWithConstituencySpans(): Set<String> =
        this.mapNotNull { span ->
            val (foundry, descriptor) = span.splitFoundryAndLayer() ?: return@mapNotNull null
            if (descriptor.startsWith("c:")) foundry else null
        }.toSet()

    private fun Collection<StructureSpan>.sentenceCountsByFoundry(): Map<String, Int> {
        val counts = mutableMapOf<String, Int>()
        this.forEach { span ->
            val (foundry, descriptor) = span.splitFoundryAndLayer() ?: return@forEach
            if (descriptor == "s:s") {
                counts[foundry] = counts.getOrDefault(foundry, 0) + 1
            }
        }
        return counts
    }

    // JSON utility functions for Krill output (no external JSON library dependency)

    private fun String.escapeJson(): String {
        val sb = StringBuilder()
        for (c in this) {
            when (c) {
                '\\' -> sb.append("\\\\")
                '"' -> sb.append("\\\"")
                '\b' -> sb.append("\\b")
                '\n' -> sb.append("\\n")
                '\r' -> sb.append("\\r")
                '\t' -> sb.append("\\t")
                else -> {
                    if (c < ' ') {
                        sb.append(String.format("\\u%04x", c.code))
                    } else {
                        sb.append(c)
                    }
                }
            }
        }
        return sb.toString()
    }

    // Escape special characters in Krill attribute values
    private fun String.escapeKrillAttribute(): String {
        return this.replace("#", "%23")
            .replace("$", "%24")
            .replace(":", "%3A")
            .replace("<", "%3C")
            .replace(">", "%3E")
    }

    // Escape special characters in Krill annotation values
    private fun String.escapeKrillValue(): String {
        return this.replace("#", "\\#")
            .replace("$", "\\$")
    }

    private fun jsonString(value: String): String = "\"${value.escapeJson()}\""

    /** Quote and escape a stream annotation exactly like full generation does (for the merge path). */
    internal fun quoteJson(value: String): String = jsonString(value)

    private fun jsonArray(items: List<String>): String = items.joinToString(",", "[", "]")

    private fun jsonObject(pairs: List<Pair<String, String>>): String {
        return pairs.joinToString(",", "{", "}") { (key, value) ->
            "${jsonString(key)}:${value}"
        }
    }

    private fun String.urlEncode(): String {
        return java.net.URLEncoder.encode(this, "UTF-8")
    }
}
