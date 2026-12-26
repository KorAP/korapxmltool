# Changelog

## [v4.6.0] - 2026-12-26

### Added

- Stand-off metadata layers of type `places`: places declared in a TEI `<listPlace>` and assigned to texts with `<placeRef>` become Krill metadata fields for regions (`type:string`) and coordinates (`type:integer`, thousandths of a degree), in the Krill export and when updating Krill tars. This allows for virtual corpora by region or by coordinates without changing the source files.
- `--places DIR`: the Krill export looks up the publication places (`<pubPlace>`) of the texts in tables with coordinates, spellings and any kinds of regions, and adds the same fields as with a stand-off metadata layer of type `places`, without the need for such a file.

### Fixed

- The exit code is now 1 instead of 0 if texts, annotation layers or headers are missing from the output because of an error, e.g. broken XML or an unreadable annotation ZIP. The number of errors and the first few of them are printed to stderr and to the log file. This applies to Krill export and tar merge mode as well as to the other output formats for KorAP-XML ZIP input. Texts without tokens, annotation files of such texts that are empty or only have an XML declaration and texts without an entry in an annotation ZIP are still no errors (#82).
- When Java runs out of memory, the run now stops immediately with exit code 1 and a hint to `KORAPXMLTOOL_XMX`, instead of going on without the affected texts and layers (#82).
- Krill export: unsynchronized access to the lists of processed texts could cause errors in the incremental writer with large corpora (`LinkedHashMap$Entry cannot be cast to class java.util.HashMap$TreeNode`).

## [v4.5.1] - 2026-12-23

### Changed

- Updated Apache OpenNLP to 3.0.0, Guava to 33.8.0-jre and the Gradle wrapper to 9.9.3.

### Fixed

- Krill output now stores `tokenSource` in `data` alongside the token stream, matching KorAP-XML-Krill. It no longer appears in `fields`. Existing Krill 1.0 indexes remain compatible (#78).
- Krill output: texts without a `textType` of their own got `textTypeArt` with an appended "en" ("Berichten", "Enzyklopädie-Artikelen") instead of inheriting the `textType` of the document or corpus header. Virtual corpora that use the wrong values have to be adapted when the corpora are indexed again (#81).
- Krill output: line breaks and indentation inside header values such as `textColumn` are replaced by a single space (#81).

## [v4.5.0] - 2026-12-03

### Added

- Span layers other than named entities: a CoNLL-U Plus `SPEECH` column, optionally namespaced (e.g. `QM:SPEECH` from conllu-speech via `-A`), is written to `<foundry>/speech.xml` in the `ne.xml` span format and indexed in Krill export and tar merge mode as `<>:<foundry>/speech:<tag>`, so direct speech can be queried as `<qm/speech=direct>` or searched within, e.g. `contains(<qm/speech=direct>, [...])`, instead of misusing the `ne` layer. Unlike named entities, these spans may cross sentence boundaries (`I-` at the start of a sentence continues the span) and get no annotations on the tokens they cover (layerInfos `qm/speech=spans`).
- Span columns (NE and others) accept `*`, CoNLL-U Plus's recommended value for "known to be empty", like `_` and `O`.

## [v4.4.1] - 2026-11-25

### Fixed

- KorAP-XML ZIP output (`-t zip`, e.g. with `-N`, `-T`, `-P`) with several input ZIPs in one run wrote the annotations into the wrong output ZIPs (all into the one opened last, or into the first one). Such runs are now rejected with an error; run one process per ZIP instead.
- Krill tar merge mode sized the Java heap only from the annotation ZIPs, ignoring the input tar, and ran out of memory with 4 GB on large tars. The launcher now counts the input tar, too.
- Krill tar merge mode replaced a whole foundry when a ZIP added a layer to a foundry the tar already had: merging `corenlp/ne.xml` into a tar with CoreNLP POS and constituency annotations dropped `corenlp/p` and `corenlp/c`. Only the layer kinds a ZIP provides (morpho/dependency, sentences, constituency, named entities) are replaced now.
- Krill tar merge mode failed on texts whose Krill JSON exceeds Java's String limit (about 1 billion UTF-16 characters, very long books). Such texts are now copied unchanged with a warning.
- Taggers, parsers and the named-entity recognizer (`-T`, `-P`, `-N`) dropped texts with tokens after the last sentence, e.g. 108943 texts of WDD11. Such tokens are now annotated as a final group, also in `dependency.xml`.
- Krill export could index a text with the tokens of an annotation ZIP instead of its base tokens, depending on thread timing, if the ZIP contains its own token layer (e.g. `corenlp/tokens.xml` or `opennlp/tokens.xml`, as in older annotation ZIPs). Such token layers are now ignored. ZIPs written by korapxmltool do not contain them.
- Krill export with a single thread (`-j 1`, explicit or auto-detected) lost most header metadata and, with annotation ZIPs, wrote an empty tar while exiting with 0. It now takes the same path as with several threads and writes the same output.

## [v4.4.0] - 2026-11-23

### Changed

- Named-entity layers (`-N corenlp`, CoNLL-U Plus `.conllup`, and external `-A` annotators) now write multi-token entity spans to `<foundry>/ne.xml` (`from` of the first token to `to` of the last token) with short prefix-first `CLASS[:specifier]` names (`PER`, `LOC`, `ORG`, `MISC`; GermEval `OTH` → `MISC` and `*part`/`*deriv` → `PER:part`, `LOC:deriv`, etc.; outside `O` tags omitted). `--map-ne-tags` is kept as a deprecated no-op.
- Krill export (`-t krill`, including tar merge mode) now reads multi-token `ne.xml`, CoreNLP `ne_<model>.xml`, and NKJP `named.xml` (collapsing legacy per-token BIO/IO and unnormalized CoreNLP/GermEval `PERSON`/`LOCATION`/`ORGANIZATION` files automatically) and indexes each entity as both a span (`<>:<foundry>/ne:<tag>`) and bare per-token annotations (`<foundry>/ne:<tag>`), so both `<foundry/ne=PER>` whole-entity queries and `[foundry/ne=PER]` token queries work cleanly.
- Build now requires Gradle 9 (wrapper 9.8.2) and uses the `com.gradleup.shadow` plugin; Kotlin 2.4.21, slf4j 2.0.20.

### Fixed

- Krill tar merge mode (`KrillJsonPatcher`) now parses negative span depths (such as `dereko/s:s` at depth `-1`) when inserting new structural or named-entity spans, keeping span order identical to fresh Krill exports.

## [v4.3.0] - 2026-11-04

### Added

- External named-entity recognizers via `-A`: the CoNLL-U output of external annotators is now read according to its `# global.columns` header, which the tool may print only once for all documents, and an `NE`/`NER` column is written to `<foundry>/ne.xml`. If the tool leaves the morpho columns empty, no `morpho.xml` is written.

### Changed

- `--map-ne-tags` now maps CoreNLP's named-entity tags to CoNLL BIO tags (`B-PER` for the first token of an entity, `I-PER` for the following ones, likewise `LOC`, `ORG`, `MISC`; the IOB2 scheme of GermEval 2014), instead of `I-PER` etc. for every token. The CoreNLP models tag in the IO scheme, so two adjacent entities of the same class come out as one.

## [v4.2.1] - 2026-11-03

v4.2.0 was not released; its changes are part of this release.

### Added

- Added `--zip-parallelism` for controlling open/read ZIP concurrency independently from XML entry worker count.
- Added opt-in `--largest-first` ZIP scheduling. Word2vec/NOW exports now keep argument order by default, avoiding an automatic size-based corpus-domain bias.
- Krill tars can now be used as *input* and updated in place of a full re-export ("merge mode"): listing an existing `.krill.tar` among the inputs with `-t krill` streams it to a new tar (`<name>.updated.krill.tar`, or `-o`), updated from the remaining inputs. Two use cases: (1) adding or fixing metadata (stand-off `<standOff>` files, `<xenoData>`, header ZIPs) when the original KorAP-XML ZIPs are no longer available, and (2) replacing or adding single annotation foundries (e.g. an improved wiki-taxonomy topic-domain classification) without touching the rest. Texts unaffected by the new inputs are copied through byte-identically without being decompressed; affected texts are patched surgically at the JSON level and recompressed in parallel, and end up identical to a full re-export with the same inputs. New metadata fields replace same-key fields (including legacy/corrected name pairs such as `textClass`/`dmozDomain`) and are appended otherwise; `creationDate`/`pubDate` are only replaced when a new text-level header is supplied, so corpus-level headers cannot clobber per-text dates. Texts present in the new inputs but missing from the tar are ignored with a warning; base tokenization/structure entries are ignored as well. Tars produced by korapxml2krill (Perl) are supported. The input tar is never modified, and the regular Krill export path is unchanged.
- Named-entity layers ([#70](https://github.com/KorAP/korapxmltool/issues/70)): CoNLL-U Plus input with an `NE`/`NER` column now produces a `<foundry>/ne.xml` layer (CoreNLP named-entity format, one span per tagged token, e.g. `B-PER`) next to `morpho.xml`. As with POS, `|`-separated alternatives in the column are kept in their order; several NE columns in one file are rejected, since each NE annotation belongs into its own foundry. The Krill export indexes `ne.xml`, as well as CoreNLP's model-specific `corenlp/ne_<model>.xml` files, as `<foundry>/ne:<tag>` token annotations (layer `<foundry>/ne=tokens`, foundry `<foundry>/namedentities`, as in korapxml2krill); several NE models of the same foundry are merged into this layer, keeping disagreeing tags as alternatives.
- Named-entity recognition with CoreNLP 3.X CRF models (`-N corenlp[:<model>]`, `--ner-with`; default model `german.conll.germeval2014.hgc_175m_600.crf.ser.gz` from the German CoreNLP 3.9.2 models jar): writes a `corenlp/ne.xml` layer to the KorAP-XML annotation ZIP, alone or together with `-T corenlp -P corenlp`. The base tokens are classified directly, so tags cannot shift. The layer keeps the model's tags (`PERSON`, `LOCATION`, `ORGANIZATION`, `MISC`); `--map-ne-tags` maps them to the `I-PER`/`I-LOC`/`I-ORG`/`I-MISC` tags of older CoreNLP models and Kalamar's query assistant. On the GermEval 2014 test set, the default model reaches 79.2 F1 on persons, locations and organizations, against 68.7 for spaCy's `de_core_news_lg` 3.8 and about 61–62 for the older CoreNLP dewac/hgc models, and tags about 2.5× faster than spaCy. In the Krill export, the foundry of an NE layer is now taken from its directory, so `corenlp/ne.xml` is indexed as `corenlp/ne` even inside another foundry's ZIP.

### Fixed

- The Krill `foundries` summary no longer lists a foundry twice when it contributes both structure layers (sentences, constituency) and token annotations, as `corenlp` does (`corenlp corenlp/sentences corenlp/structure corenlp corenlp/morpho`). Each foundry now appears once, sorted by name and followed by all its layers, as in korapxml2krill; the tar merge mode produces the same summary.
- CoNLL-U Plus files (`.conllup`) are now accepted as input for the conversion to KorAP-XML ([#70](https://github.com/KorAP/korapxmltool/issues/70)); previously they were treated as ZIP files and failed with "Archive is not a ZIP archive". The `# global.columns` header is honoured, so columns, including `ID`, may appear in any order; a header without an `ID` column is rejected.
- Stabilized large `word2vec`/`NOW` exports: ZIP readers now share one bounded XML-entry backlog instead of multiplying the backlog by every open ZIP, plain-output document claims are released when each ZIP closes instead of growing for the whole corpus, annotation ZIPs are not re-reading the same base ZIP for surface output, and unused late annotation layers no longer repopulate cleaned document state.
- `word2vec`/`NOW` lemma exports now fall back to Apache Commons Compress when Java's ZIP reader rejects ZIP64 metadata in annotation archives such as `.tree_tagger.zip`. Parallel ZIP-reader failures are also propagated to the main command instead of being silently discarded and yielding an empty output file with exit status 0.
- CoreNLP POS tags no longer shift within a sentence after tokens that contain characters such as U+2009 (thin space), U+000B or U+2028, or that consist only of U+3000. The CoreNLP tagger now tags the base tokens directly with `MaxentTagger` instead of re-tokenizing them with CoreNLP's whitespace tokenizer, and the CoreNLP parser receives pre-built tokens, so such sentences are no longer skipped with a "token count mismatch" warning either.
- KorAP-XML annotation output (`-t zip` with `-T`/`-P`) is now also written when ZIPs are processed sequentially, i.e. with `-j 1` (explicit or auto-detected, e.g. on small heaps) or `--sequential`. Previously the output ZIP was never opened on that path, every text failed with "DocumentBuilder required for KorAP-XML output", and the run still ended with exit code 0 and no output.

### Changed

- Dependency updates: `org.apache.opennlp:opennlp-tools` 2.5.10 → 2.5.12, `com.google.guava:guava` 33.6.0-jre → 33.7.1-jre, `org.apache.ant:ant` 1.10.17 → 1.10.18, Kotlin (`org.jetbrains.kotlin.jvm` plugin and `org.jetbrains.kotlin:kotlin-test`) 2.4.10 → 2.4.20, and the `actions/setup-java` GitHub Action 5 → 6.

## [v4.1.0] - 2026-06-19

### Added

- I5 `<xenoData>` metadata blocks are now passed through to Krill output ([#54](https://github.com/KorAP/korapxmltool/issues/54)). Each `<meta name=… type=… [project=…]>` becomes a typed Krill field (`string` → `type:string`, `keyword` → `type:keywords`, `text` → `type:text`, `date` → `type:date`, `attachment`/`uri` → `type:attachement`), keyed `<project>.<name>`. Fields are collected from text, document and corpus headers and inherited corpus → doc → text, with level-prefixed keys (e.g. `docRcpnt`, `corpusRcpnt`) so the levels stay distinct; repeated keywords accumulate, repeated scalars keep the last value. Mirrors the predecessor tool's `KorAP::XML::Meta::I5` handling. New `ked_sample.zip` regression fixture.

### Fixed

- `creatDate` is now normalised to an ISO date (`YYYY[-MM[-DD]]`) for Krill `type:date` fields. The previous `.` → `-` replacement only handled the canonical year-first form (`1932.03.03`) and mangled day-first values, optionally preceded by a weekday name, found e.g. in RPK (`Donnerstag, 04.10.2018` → `2018-10-04`). Month-only (`2020.05` → `2020-05`) and year-only values keep their reduced precision, and for a date period the first endpoint is kept. The same normalisation applies to the plain `<date>` pubDate fallback.

### Changed

- Dependency updates: `org.apache.opennlp:opennlp-tools` 2.5.8 → 2.5.9, `org.jetbrains.kotlinx:kotlinx-coroutines-core` 1.10.2 → 1.11.0, and Kotlin (`org.jetbrains.kotlin.jvm` plugin and `org.jetbrains.kotlin:kotlin-test`) 2.3.21 → 2.4.0.

## [v4.0.0] - 2026-06-12

### Added

- Krill `externalLink` is now derived for sources where the full-text link is not explicitly encoded as a `ref[@type=page_url]`/`link` element, mirroring the predecessor tool (KorAP-XML-Krill): DGD/AGD/FOLK transcripts (title `_DF_<n>` suffix stripped, title "DGD"), Süddeutsche Zeitung (`U<yy>` sigles → szarchiv link from the biblNote `ID:`, title "Süddeutsche Zeitung"), and Genios newspapers (corpus sigle → `orikuerzel` via a built-in mapping + biblNote `ID:` → genios.de link, title "GENIOS"). Explicitly encoded links still take precedence. Link titles are carried via a new `externalLinkTitle` helper field.
- Sentence segmentation fallback: when a corpus has no `s` spans in `structure.xml` (common for TEI conversions of custom corpora), sentence boundaries now fall back to other segment-like TEI elements, in order of preference: `posting` (chat/CMC), `l` (verse line), `seg` (segment), `u` (utterance). This makes integrated taggers/parsers and KorAP sentence-based queries work on such corpora.
- New `dck_sample.zip` test resource: two-text excerpt from the CC BY licensed Dortmunder Chat-Korpus with custom `cmc` tokenization/annotations (in one text the `s` spans are removed to exercise the sentence fallback)
- Krill output now indexes extra inline `<w>`-level annotations from TEI-derived corpora as their own token layers, alongside POS (`p`) and lemma (`l`): `norm`, `orig`, `phon` and `trans` (read from the correspondingly named `<f>` features in `morpho.xml`). Each becomes a `foundry/<name>=tokens` layer with `foundry/<name>:<value>` terms (original casing preserved), grouped under the `morpho` foundry. The set is intentionally restricted to these four names to keep the Krill hot path fast. These layers are Krill-only and do not affect CoNLL-U output.
- Krill output now always emits an `availability` field, which is legally required for a KorAP instance to serve a text. It is inherited from the corpus or document header when not set on the text (a lower level overrides a higher one); if no value is found at any level it defaults to `unknown`, logged per text at `FINE` and summarised in a single closing warning with the affected text count.

### Fixed

- Krill `externalLink` is now picked up from older Wikipedia corpora (wpd17/wdd17) where the article URL is only present in the `reference[type=complete]` text rather than encoded as a `ref`/`link` element ([#47](https://github.com/KorAP/korapxmltool/issues/47)). The URL is extracted with title "Wikipedia".
- `tokenSource` in Krill JSON output no longer resolves to a stand-off annotation foundry ([#48](https://github.com/KorAP/korapxmltool/issues/48)): token source identification and token-map updates are now restricted to base archive processing, so stand-off annotation foundries can no longer overwrite the base tokenization spans or steal the `tokenSource`.
- Krill output now drops texts that contain no tokens instead of emitting empty, unindexable documents ([#46](https://github.com/KorAP/korapxmltool/issues/46)). Such texts (e.g. articles with empty `data.xml`/`base/tokens.xml`) are skipped with a per-text warning and a summary count; texts with at least one token are kept. New `m21_empty_sample.zip` regression fixture (one empty text, one single-token text).
- Corpora with custom tokenization and annotations inside the base ZIP (e.g. `cmc/morpho.xml` from TEI conversions, with no `base/tokens.xml`) are now handled correctly: the foundry is derived from the annotation folder name instead of the ZIP file name, so Krill output indexes the annotations (e.g. `cmc/p`, `cmc/l`) instead of silently dropping them, the token stream is no longer empty (`tokenSource` is set to e.g. `cmc#morpho`), and CoNLL-U output reports `# foundry = cmc` instead of `# foundry = base`
- External/Docker taggers (e.g. `treetagger`, `spacy`) and `--annotate-with` commands no longer adopt the input corpus's own foundry when annotating corpora that ship custom inline annotations (e.g. `gingko/morpho.xml`). Previously the `# foundry =` comment echoed back through the tool overrode the tagger's foundry, so `korapxmltool -T treetagger -t zip mtz13.zip` wrote `mtz13.gingko.zip` and overwrote the corpus's `gingko` annotations instead of producing `mtz13.tree_tagger.zip`. The annotation tool's foundry now takes precedence; the echoed comment is only used as a fallback for unrecognized tools (generic `annotated` foundry).

### Changed

- Krill metadata field names corrected by default: the misleadingly named `textClass` is now emitted as `dmozDomain` (DMOZ-based topic-domain classification) and `textDomain` as `idsColumn` (normalised newspaper column / Ressort). Pass `--legacy-field-names` to keep the historical names. Note: querying the corrected indices by the old names will require a need an accordingly configured Koral Mapper plugin to be active.
- Dependency updates: `org.apache.opennlp:opennlp-tools` 2.5.7 → 2.5.8, `com.google.guava:guava` 33.5.0-jre → 33.6.0-jre, `org.apache.ant:ant` 1.10.15 → 1.10.17, `org.jetbrains.kotlin:kotlin-test` 2.3.20 → 2.3.21, and the `softprops/action-gh-release` GitHub Action 2 → 3.

## [v3.4.0] - 2026-06-08

### Added

- Stand-off metadata support for Krill output: text-level metadata (e.g. Wikipedia topic-domain classifications, external links) is read from `<standOff>` XML files and folded into the Krill index. Such files are auto-detected among the inputs by content (no extra option needed) and joined to texts by `raw_text/@docid`. Classification layers become `type:keywords` fields named after the layer id; link layers become `type:attachement` fields. By default every category present in the file is indexed, leaving selection to the producing annotation or classification tool.

## [v3.3.3] - 2026-06-04

### Added

- Support standard TEI P5 archives by falling back to standard XML elements for author (with primary role priority), title, pubDate (including date with when attribute), and externalLink (link with target attribute) when typical customized I5 metadata elements are missing
- Extract corpusSigle, docSigle, and textSigle from ZIP entry path directories as a fallback for archives without explicit sigle tags in their header.xml files

### Fixed

- Krill metadata inheritance now ignores empty text-level `creatDate`/`pubDate` elements, inherits metadata consistently from corpus and document headers, and backfills `creationDate` and `pubDate` from each other so both dates are always present once either one is available
- Corpus and document headers now expose the same common Krill metadata fields for downstream text-level inheritance, including title/author-style fields and publication metadata
- External annotation with ZIP output no longer slows down progressively on very large corpora; the text-submission scheduler now avoids repeated text-order list scans and the hot document-processing path no longer forces periodic full GCs

### Changed

- Re-target Java compiler compatibility to Java 21 to support building on any host JDK >= 21 without requiring a strict Gradle JVM Toolchain version configuration


## [v3.3.2] - 2026-04-06

### Fixed

- Krill output now writes `pubDate` even when only partial `pubDate` information is available in `header.xml`, for example year-only values such as `1960` ([#39](https://github.com/KorAP/korapxmltool/issues/39))

## [v3.3.1] - 2026-04-05

### Fixed

- Plain text output modes now use the faster archive-order streaming ZIP path with `java.util.zip.ZipFile`: `NOW`, `Word2Vec`, and `CoNLL-U` when exactly one base ZIP is given. This removes the multi-minute startup delay on very large archives with huge entry counts, while multi-ZIP and foundry-paired `CoNLL-U` input stays on the ordered pipeline
- Streaming text-output diagnostics now log ZIP open time and first-output timing more explicitly, making it easier to distinguish ZIP indexing overhead from actual extraction work
- CoreNLP now uses the base tokenization and sentence boundaries instead of its own, preventing morpho/constituency drift on forms such as `Schüler:innen` ([#38](https://github.com/KorAP/korapxmltool/issues/38))
- Build warnings.

### Updated

- dependencies
- Gradle wrapper

## [v3.3.0] - 2026-03-26

### Fixed

- Invocation summary (call options, environment) is no longer printed to stderr; it is written only to the log file
- Shell wrapper auto-detection message (memory/workload) is no longer echoed to stderr; passed via environment variable and included in the log file instead
- Fixed `java.util.logging.ErrorManager` NPE on JVM shutdown caused by `LOGGER` calls inside shutdown hooks executing after `LogManager.reset()` had already closed file handlers
- For annotation and krill output modes, console logging is suppressed entirely (everything goes to the log file at the requested level)
- Fixed OutOfMemoryError and deadlock regressions in external annotation mode by bounding the worker backlog instead of letting whole-document annotation tasks accumulate unbounded in heap
- Annotation worker buffer sizing now respects `KORAPXMLTOOL_XMX`, so large configured heaps permit larger bounded backlogs without collapsing throughput
- Fixed Krill incremental output stalls where completed texts could be compressed but never written, causing the progress bar to stay near zero while memory kept growing
- Fixed Krill work-stealing queue selection to use month-aware `compareTextIds()` ordering instead of raw string order, preventing one foundry from starving the others
- Fixed a Krill writer-thread stall introduced by compression backpressure by keeping compression enqueueing on worker-completion paths instead of letting the writer thread run compressor work
- Fixed sparse and empty foundry handling regressions in Krill output by covering them with fixture-based tests (`ndy_sample.cmc.zip`, `ndy_sample.gender.zip`)

### Added

- Added `KRILL-STATS` log lines with heap usage, raw/compressed backlog sizes, in-flight compression count, ready-queue depth, and peak values for server-side tuning
- Added compression-pool diagnostics to `KRILL-STATS` (`active`, `queued`, `threads`) to distinguish writer stalls from compressor backlog

## [v3.2.1] - 2026-03-17

### Fixed

- Fixed OutOfMemoryError when annotating very long texts (novels) with ZIP output by streaming XML directly to output instead of materializing as String

## [v3.2.0] - 2026-03-15

### Fixed

- Fixed heap issues with krill conversion
- For krill output and morpho.xml files, bypass XMLCommentFilterReader
- Fixed progress bar showing the full path of the file instead of the file name ([#17](https://github.com/KorAP/korapxmltool/issues/17))

### Added

- Calculate heap demand for krill conversion
- Mark non-word tokens for index (necessary for distance operator compatibility with COSMAS II)

## [v3.1.3] - 2025-01-15

### Fixed

- Fixed `-L` (log directory) option being ignored when using internal taggers (`-T opennlp`, `-T marmot`, etc.)
- Renamed `textExternalLinks` metadata field to `textExternalLink` (singular) ([#26](https://github.com/KorAP/korapxmltool/issues/26))
- Use `rend` attribute as external link title, if available ([#27](https://github.com/KorAP/korapxmltool/issues/27))

## [v3.1.2] - 2025-12-18

### Fixed

- Fixed sparse annotations being assigned to wrong tokens by correctly handling the CoNLL-U ID column ([#23](https://github.com/KorAP/korapxmltool/issues/23))

## [v3.1.1] - 2025-12-17

### Fixed

- Compiler warnings about conditions that are always 'true' in metadata inheritance logic
- Missing metadata inherited from corpus and document headers
- Missing paragraph spans in Krill output
- Duplicate log files issue
- `-o` option failure with relative paths
- `-F` and `-T` option combination not working correctly
- `-o` option for `-T` with docker taggers
- Log to log files only

### Updated

- opennlp-tools from 2.5.6.1 to 2.5.7

## [v3.1.0] - 2025-12-04

### Fixed

- `-o <outputfile>` option, now has the highest priority for specifying the output file path
- missing newlines in file output for now, w2v, conllu target formats when using `-o` option

### Added

- integrated support for TreeTagger (`-T treetagger`) and spaCy (`-T spacy`) annotations
- automatically gzip output for now, w2v, conllu target formats if output file (`-o` option) ends with `.gz`

## [v3.0.0] - 2025-11-27

### Fixed
- **CLI**: Fixed `-o <output-file>` option consistency ([#12](https://github.com/KorAP/korapxmltool/issues/12)).
- **Badges**: Fixed release and build status badges in README.

### Changed

- **Annotation**: Multiple POS/lemma annotations are now sorted by probability in descending order.

### Updated

- **Dependencies**

## [v3.00-rc3] - 2025-11-22

### Added

- **Annotation**: Support multiple POS/lemma annotations ([#9](https://github.com/KorAP/korapxmltool/issues/9)).
- **CI/CD**: GitHub Actions for CI and Release workflows.
- **Documentation**: Added project status, lifecycle, release, and build status badges to README.

### Fixed
- **Annotation**: Fixed `-A -t zip` not picking up multiple POS interpretations ([#11](https://github.com/KorAP/korapxmltool/issues/11)).


## [v3.0-rc2] - 2025-11-21

### Fixed
- **Indexing/Krill**: Fixed emoji output for krill target ([#7](https://github.com/KorAP/korapxmltool/issues/7)).
- **Annotation**: Fixed external tool annotations (`-t zip -A`) not respecting foundry ([#8](https://github.com/KorAP/korapxmltool/issues/8)).

## [v3.0-rc1] - 2025-11-21

### Changed
- **CLI**: Standardized command line options:
    - `-j` / `--jobs` / `--threads` now sets the number of threads (replaced `-T`).
    - `-q` / `--quiet` suppresses progress output.
- **Documentation**: Updated README.md with new usage instructions and examples.
