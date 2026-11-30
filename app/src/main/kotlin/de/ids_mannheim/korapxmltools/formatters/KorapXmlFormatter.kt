package de.ids_mannheim.korapxmltools.formatters

import de.ids_mannheim.korapxmltools.ConstituencyParserBridge
import de.ids_mannheim.korapxmltools.KorapXmlTool.MorphoSpan
import de.ids_mannheim.korapxmltools.KorapXmlTool.Span
import de.ids_mannheim.korapxmltools.NamedEntities
import org.w3c.dom.Document
import java.io.OutputStream
import java.io.StringWriter
import java.util.logging.Logger
import javax.xml.parsers.DocumentBuilder
import javax.xml.transform.OutputKeys
import javax.xml.transform.TransformerFactory
import javax.xml.transform.dom.DOMSource
import javax.xml.transform.stream.StreamResult

/**
 * Formatter for KorAP-XML output format.
 * Generates XML layers with morphological, dependency, or constituency annotations.
 */
object KorapXmlFormatter : OutputFormatter {
    private val LOGGER = Logger.getLogger(KorapXmlFormatter::class.java.name)

    override val formatName: String = "korapxml"

    override fun format(context: OutputContext): StringBuilder {
        // Requires a DocumentBuilder to be passed
        val dBuilder = context.documentBuilder
            ?: throw IllegalArgumentException("DocumentBuilder required for KorAP-XML output")
        
        val parserName = context.parserName
        val constituencyParserName = context.constituencyParserName
        
        return when {
            constituencyParserName != null -> formatConstituency(context, dBuilder)
            parserName != null -> formatDependency(context, dBuilder)
            else -> formatMorpho(context, dBuilder)
        }
    }

    /**
     * Build the morpho DOM document from the given context.
     */
    private fun buildMorphoDocument(context: OutputContext, dBuilder: DocumentBuilder): Document {
        val doc: Document = dBuilder.newDocument()

        // Root element
        val layer = doc.createElement("layer")
        layer.setAttribute("xmlns", "http://ids-mannheim.de/ns/KorAP")
        layer.setAttribute("version", "KorAP-0.4")
        layer.setAttribute("docid", context.docId)
        doc.appendChild(layer)

        val spanList = doc.createElement("spanList")
        layer.appendChild(spanList)

        var i = 0
        context.morpho?.forEach { (spanString, mfs) ->
            i++
            val offsets = spanString.split("-")
            val spanNode = doc.createElement("span")
            spanNode.setAttribute("id", "t_$i")
            spanNode.setAttribute("from", offsets[0])
            spanNode.setAttribute("to", offsets[1])

            // Split values by | to handle multiple interpretations
            val lemmas = if (mfs.lemma != "_") mfs.lemma!!.split("|") else emptyList()
            val uposList = if (mfs.upos != "_") mfs.upos!!.split("|") else emptyList()
            val xposList = if (mfs.xpos != "_") mfs.xpos!!.split("|") else emptyList()
            val featsList = if (mfs.feats != "_") mfs.feats!!.split("|") else emptyList()
            val miscList = if (mfs.misc != "_") mfs.misc!!.split("|") else emptyList()

            val maxLen = maxOf(lemmas.size, uposList.size, xposList.size, featsList.size, miscList.size).coerceAtLeast(1)

            for (j in 0 until maxLen) {
                // fs element
                val fs = doc.createElement("fs")
                fs.setAttribute("type", "lex")
                fs.setAttribute("xmlns", "http://www.tei-c.org/ns/1.0")
                spanNode.appendChild(fs)
                val f = doc.createElement("f")
                f.setAttribute("name", "lex")
                fs.appendChild(f)

                // Inner fs element
                val innerFs = doc.createElement("fs")
                f.appendChild(innerFs)

                if (j < lemmas.size) {
                    val innerF = doc.createElement("f")
                    innerF.setAttribute("name", "lemma")
                    innerF.textContent = lemmas[j]
                    innerFs.appendChild(innerF)
                }
                if (j < uposList.size) {
                    val innerF = doc.createElement("f")
                    innerF.setAttribute("name", "upos")
                    innerF.textContent = uposList[j]
                    innerFs.appendChild(innerF)
                }
                if (j < xposList.size) {
                    val innerF = doc.createElement("f")
                    innerF.setAttribute("name", "pos")
                    innerF.textContent = xposList[j]
                    innerFs.appendChild(innerF)
                }
                if (j < featsList.size) {
                    val innerF = doc.createElement("f")
                    innerF.setAttribute("name", "msd")
                    innerF.textContent = featsList[j]
                    innerFs.appendChild(innerF)
                }
                if (j < miscList.size && miscList[j].matches(Regex("^[0-9.]+$"))) {
                    val innerF = doc.createElement("f")
                    innerF.setAttribute("name", "certainty")
                    innerF.textContent = miscList[j]
                    innerFs.appendChild(innerF)
                }
            }

            spanList.appendChild(spanNode)
        }
        
        return doc
    }

    /**
     * Format morphological annotations as KorAP-XML.
     */
    fun formatMorpho(context: OutputContext, dBuilder: DocumentBuilder): StringBuilder {
        return transformToString(buildMorphoDocument(context, dBuilder))
    }

    /**
     * Stream morphological annotations as KorAP-XML directly to an OutputStream.
     * Avoids materializing the entire XML as a String, which can exceed the JVM's
     * 2 GB per-array limit for very long texts (e.g. novels).
     */
    fun formatMorphoToStream(context: OutputContext, dBuilder: DocumentBuilder, out: OutputStream) {
        transformToStream(buildMorphoDocument(context, dBuilder), out)
    }

    /**
     * Build the dependency DOM document from the given context.
     */
    private fun buildDependencyDocument(context: OutputContext, dBuilder: DocumentBuilder): Document {
        val doc: Document = dBuilder.newDocument()

        // Root element
        val layer = doc.createElement("layer")
        layer.setAttribute("xmlns", "http://ids-mannheim.de/ns/KorAP")
        layer.setAttribute("version", "KorAP-0.4")
        layer.setAttribute("docid", context.docId)
        doc.appendChild(layer)

        val spanList = doc.createElement("spanList")
        layer.appendChild(spanList)

        var i = 0
        var s = 0
        var n = 0
        val sortedKeys = context.morpho?.keys?.sortedBy { it.split("-")[0].toInt() }

        sortedKeys?.forEach { spanString ->
            val mfs = context.morpho[spanString]
            val offsets = spanString.split("-")
            if(offsets.size != 2) {
                LOGGER.warning("Invalid span: $spanString in ${context.docId}")
                return@forEach
            }
            // Tokens after the last sentence form a final group without a sentence span
            if (offsets[0].toInt() > (context.sentences!!.getOrNull(s)?.to ?: Int.MAX_VALUE)) {
                s++
                n = i
            }
            i++
            if (mfs!!.deprel == "_") {
                return@forEach
            }

            val spanNode = doc.createElement("span")
            spanNode.setAttribute("id", "s${s + 1}_n${i - n}")
            spanNode.setAttribute("from", offsets[0])
            spanNode.setAttribute("to", offsets[1])

            // rel element
            val rel = doc.createElement("rel")
            rel.setAttribute("label", mfs.deprel)

            // inner span element
            val innerSpan = doc.createElement("span")
            val headInt = if(mfs.head == "_") 0 else Integer.parseInt(mfs.head) - 1
            if (headInt < 0) {
                val sentence = context.sentences.getOrNull(s)
                innerSpan.setAttribute("from", sentence?.from?.toString() ?: sortedKeys[n].substringBefore("-"))
                innerSpan.setAttribute("to", sentence?.to?.toString() ?: sortedKeys.last().substringAfter("-"))
            } else {
                if (headInt + n >= context.morpho.size) {
                    LOGGER.warning("Head index out of bounds: ${headInt+n} >= ${context.morpho.size} in ${context.docId}")
                    return@forEach
                } else {
                    val destSpanString = sortedKeys.elementAt(headInt + n)
                    val destOffsets = destSpanString.split("-")
                    innerSpan.setAttribute("from", destOffsets[0])
                    innerSpan.setAttribute("to", destOffsets[1])
                }
            }
            rel.appendChild(innerSpan)
            spanNode.appendChild(rel)
            spanList.appendChild(spanNode)
        }
        
        return doc
    }

    /**
     * Format dependency annotations as KorAP-XML.
     */
    fun formatDependency(context: OutputContext, dBuilder: DocumentBuilder): StringBuilder {
        return transformToString(buildDependencyDocument(context, dBuilder))
    }

    /**
     * Stream dependency annotations as KorAP-XML directly to an OutputStream.
     */
    fun formatDependencyToStream(context: OutputContext, dBuilder: DocumentBuilder, out: OutputStream) {
        transformToStream(buildDependencyDocument(context, dBuilder), out)
    }

    /**
     * Build the named-entity DOM document: one span per named entity (spanning all its
     * tokens, e.g. `from="0" to="14"` for "Konrad Alberti") with bare normalized class
     * names (`PER`, `LOC`, `ORG`, `MISC`), in the KorAP-XML ne layer structure
     * (`fs type="ne" / f name="ne" / f name="ent"`).
     *
     * [tokens] should list all tokens of the document in order (including untagged tokens)
     * so adjacent entities separated by untagged tokens are never merged; when omitted,
     * the offsets in [morpho] are sorted and used instead (CoNLL-U / external annotator
     * maps include every token).
     */
    private fun buildNamedEntitiesDocument(
        docId: String,
        morpho: Map<String, MorphoSpan>,
        dBuilder: DocumentBuilder,
        tokens: Array<Span>? = null,
        sentences: Array<Span>? = null,
        spanLayer: String = "ne"
    ): Document {
        val doc: Document = dBuilder.newDocument()

        val layer = doc.createElement("layer")
        layer.setAttribute("xmlns", "http://ids-mannheim.de/ns/KorAP")
        layer.setAttribute("version", "KorAP-0.4")
        layer.setAttribute("docid", docId)
        doc.appendChild(layer)

        val spanList = doc.createElement("spanList")
        layer.appendChild(spanList)

        val orderedTokens: List<Span> = if (tokens != null) {
            tokens.toList()
        } else {
            morpho.keys.mapNotNull { key ->
                val parts = key.split("-")
                if (parts.size == 2) {
                    val from = parts[0].toIntOrNull()
                    val to = parts[1].toIntOrNull()
                    if (from != null && to != null) Span(from, to) else null
                } else null
            }.sortedWith(compareBy<Span> { it.from }.thenBy { it.to })
        }

        val entitySpans = NamedEntities.collapseTokenTagsToSpans(
            tokens = orderedTokens,
            tokenTags = { span -> morpho["${span.from}-${span.to}"]?.ne },
            sentences = NamedEntities.sentencesClosing(spanLayer, sentences)
        )

        entitySpans.forEachIndexed { idx, entity ->
            val spanNode = doc.createElement("span")
            spanNode.setAttribute("id", "${spanLayer}_${idx + 1}")
            spanNode.setAttribute("from", entity.from.toString())
            spanNode.setAttribute("to", entity.to.toString())

            entity.tags.forEach { tag ->
                val fs = doc.createElement("fs")
                fs.setAttribute("type", spanLayer)
                fs.setAttribute("xmlns", "http://www.tei-c.org/ns/1.0")
                spanNode.appendChild(fs)
                val f = doc.createElement("f")
                f.setAttribute("name", spanLayer)
                fs.appendChild(f)
                val innerFs = doc.createElement("fs")
                f.appendChild(innerFs)
                val ent = doc.createElement("f")
                ent.setAttribute("name", "ent")
                ent.textContent = tag
                innerFs.appendChild(ent)
            }

            spanList.appendChild(spanNode)
        }

        return doc
    }

    /**
     * Stream named-entity annotations as a KorAP-XML ne.xml layer, or another span layer in the
     * same format (e.g. speech.xml) with [layer] as its feature structure type.
     */
    fun formatNamedEntitiesToStream(
        docId: String,
        morpho: Map<String, MorphoSpan>,
        dBuilder: DocumentBuilder,
        out: OutputStream,
        tokens: Array<Span>? = null,
        sentences: Array<Span>? = null,
        layer: String = "ne"
    ) {
        transformToStream(buildNamedEntitiesDocument(docId, morpho, dBuilder, tokens, sentences, layer), out)
    }

    /**
     * Build the constituency DOM document from the given context.
     */
    private fun buildConstituencyDocument(context: OutputContext, dBuilder: DocumentBuilder): Document {
        val doc: Document = dBuilder.newDocument()

        // Root element
        val layer = doc.createElement("layer")
        layer.setAttribute("xmlns", "http://ids-mannheim.de/ns/KorAP")
        layer.setAttribute("version", "KorAP-0.4")
        layer.setAttribute("docid", context.docId)
        doc.appendChild(layer)

        val spanList = doc.createElement("spanList")
        layer.appendChild(spanList)

        val trees = context.constituencyTrees
        if (trees == null || trees.isEmpty()) {
            LOGGER.warning("No constituency trees found for ${context.docId}")
            return doc
        }

        // Process each tree
        trees.forEach { tree ->
            tree.nodes.forEach { node ->
                // Create span element
                val spanNode = doc.createElement("span")
                spanNode.setAttribute("id", node.id)
                spanNode.setAttribute("from", node.from.toString())
                spanNode.setAttribute("to", node.to.toString())

                // Create fs element for the constituency label
                val fs = doc.createElement("fs")
                fs.setAttribute("xmlns", "http://www.tei-c.org/ns/1.0")
                fs.setAttribute("type", "node")

                val f = doc.createElement("f")
                f.setAttribute("name", "const")
                f.textContent = node.label
                fs.appendChild(f)

                spanNode.appendChild(fs)

                // Add rel elements for children
                node.children.forEach { child ->
                    val rel = doc.createElement("rel")
                    rel.setAttribute("label", "dominates")

                    when (child) {
                        is ConstituencyParserBridge.ConstituencyChild.NodeRef -> {
                            rel.setAttribute("target", child.targetId)
                        }
                        is ConstituencyParserBridge.ConstituencyChild.MorphoRef -> {
                            rel.setAttribute("uri", "morpho.xml#${child.morphoId}")
                        }
                    }

                    spanNode.appendChild(rel)
                }

                spanList.appendChild(spanNode)
            }
        }

        return doc
    }

    /**
     * Format constituency annotations as KorAP-XML.
     */
    fun formatConstituency(context: OutputContext, dBuilder: DocumentBuilder): StringBuilder {
        val doc = buildConstituencyDocument(context, dBuilder)
        // Check for empty trees case
        val trees = context.constituencyTrees
        if (trees == null || trees.isEmpty()) {
            return StringBuilder("<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n")
        }
        return transformToString(doc, indentAmount = "3")
    }

    /**
     * Stream constituency annotations as KorAP-XML directly to an OutputStream.
     */
    fun formatConstituencyToStream(context: OutputContext, dBuilder: DocumentBuilder, out: OutputStream) {
        val trees = context.constituencyTrees
        if (trees == null || trees.isEmpty()) {
            out.write("<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n".toByteArray())
            return
        }
        transformToStream(buildConstituencyDocument(context, dBuilder), out, indentAmount = "3")
    }

    /**
     * Transform DOM document to formatted XML string.
     */
    private fun transformToString(doc: Document, indentAmount: String = "1"): StringBuilder {
        val transformerFactory = TransformerFactory.newInstance()
        val transformer = transformerFactory.newTransformer()
        transformer.setOutputProperty(OutputKeys.INDENT, "yes")
        transformer.setOutputProperty(OutputKeys.OMIT_XML_DECLARATION, "no")
        transformer.setOutputProperty("{http://xml.apache.org/xslt}indent-amount", indentAmount)
        val domSource = DOMSource(doc)
        val streamResult = StreamResult(StringWriter())
        transformer.transform(domSource, streamResult)

        return StringBuilder(streamResult.writer.toString())
    }

    /**
     * Transform DOM document directly to an OutputStream, avoiding String materialization.
     * This prevents java.lang.OutOfMemoryError for very large documents that would
     * exceed the JVM's ~2 GB per-array limit when serialized as a String.
     */
    private fun transformToStream(doc: Document, out: OutputStream, indentAmount: String = "1") {
        val transformerFactory = TransformerFactory.newInstance()
        val transformer = transformerFactory.newTransformer()
        transformer.setOutputProperty(OutputKeys.INDENT, "yes")
        transformer.setOutputProperty(OutputKeys.OMIT_XML_DECLARATION, "no")
        transformer.setOutputProperty("{http://xml.apache.org/xslt}indent-amount", indentAmount)
        val domSource = DOMSource(doc)
        transformer.transform(domSource, StreamResult(out))
    }
}
