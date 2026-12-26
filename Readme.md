# korapxmltool

[![Project Status: Active – The project has reached a stable, usable state and is being actively developed.](https://www.repostatus.org/badges/latest/active.svg)](https://www.repostatus.org/#active)
[![Lifecycle: experimental](https://img.shields.io/badge/lifecycle-experimental-orange.svg)](https://lifecycle.r-lib.org/articles/stages.html#experimental)
[![GitHub release (latest by date)](https://img.shields.io/github/v/release/KorAP/korapxmltool?include_prereleases)](https://github.com/KorAP/korapxmltool/releases)
[![Build Status](https://img.shields.io/github/actions/workflow/status/KorAP/korapxmltool/ci.yml?branch=master)](https://github.com/KorAP/korapxmltool/actions)
[![License: GPL v3](https://img.shields.io/badge/License-GPLv3-blue.svg)](https://www.gnu.org/licenses/gpl-3.0)
[![Last commit](https://img.shields.io/github/last-commit/KorAP/korapxmltool.svg)](https://github.com/KorAP/korapxmltool/commits)
[![GitHub issues](https://img.shields.io/github/issues-raw/KorAP/korapxmltool.svg)](https://github.com/KorAP/korapxmltool/issues)
[![GitHub closed issues](https://img.shields.io/github/issues-closed-raw/KorAP/korapxmltool.svg)](https://github.com/KorAP/korapxmltool/issues)
[![Github Stars](https://img.shields.io/github/stars/KorAP/korapxmltool.svg?style=social&label=Github)](https://github.com/KorAP/korapxmltool)

Converts between KorAP-XML ZIP format and formats like CoNLL-U, Krill, word2vec, NOW and annotates KorAP XML ZIPs with various taggers and parsers.

Drop-in replacement for korapxml2conllu, conllu2korapxml (see [KorAP-XML-CoNLL-U](https://github.com/KorAP/KorAP-XML-CoNLL-U)) and korapxml2krill (see [KorAP-XML-Krill](https://github.com/KorAP/KorAP-XML-Krill)), but still in the experimental stage. This concerns in particular the command line options, which might not yet be fully tested in all combinations.


## Prerequisites

This tool is designed to be run on a Unix-like system (e.g., Linux, macOS).

### For running the JAR file (`korapxml2conllu.jar`):

*   **Java 21 or higher** is required.

### For running the executables in `build/bin/`:

In addition to Java 21, the following are required for the wrapper scripts:

*   A **Unix-like environment** with a `bash` shell.
*   The `stat` command-line utility.
*   For automatic memory detection, the system needs to support cgroups, specifically `/sys/fs/cgroup/memory`.

## Build

```shell script
./gradlew build
```

After building, a fat jar file will be available at `./app/build/libs/korapxmltool.jar`. In addition,
the executable `korapxmltool`, as well as the symbolic link shortcuts `korapxml2conllu` and `korapxml2krill`, will
 be available at `./build/bin/`. 

## Command Line Options

Key options for korapxmltool (>= v3.1):

- `-t FORMAT`, `--to FORMAT`: Output format (`zip`, `conllu`, `w2v`, `now`, `krill`)
- `-j N`, `--jobs N`, `--threads N`: Number of threads/jobs to use
- `--zip-parallelism N`: Maximum ZIP files read concurrently (default: up to 8); XML entry work still uses `--threads`
- `--largest-first`: Schedule larger input ZIPs first (opt-in; the default is argument order)
- `-T TAGGER[:MODEL]`, `--tag-with TAGGER[:MODEL]`: POS tagger and optional model
- `-P PARSER[:MODEL]`, `--parse-with PARSER[:MODEL]`: Parser and optional model  
- `-N NER[:MODEL]`, `--ner-with NER[:MODEL]`: Named-entity recognizer (`corenlp`) and optional model (writes multi-token entity spans with `PER`, `LOC`, `ORG`, `MISC`)
- `-A COMMAND`, `--annotate-with COMMAND`: Pipe the CoNLL-U output through an external annotation command
- `-F FOUNDRY`, `--foundry FOUNDRY`: Foundry name for annotations read from CoNLL-U (default: from the `# foundry` comment)
- `-f`, `--force`: Overwrite existing output files
- `-q`, `--quiet`: Suppress progress output
- `-D DIR`, `--output-dir DIR`: Output directory
- `-L DIR`, `--log-dir DIR`: Log directory
- `--places DIR`: For `-t krill`, look up the publication places of the texts in the tables in `DIR` and add their regions and coordinates (see [Regions and coordinates](#regions-and-coordinates-of-publication-places))
- `--lemma`: Use lemmas instead of surface forms (when available)
- `--lemma-only`: Skip loading base tokens, output only lemmas

## Environment Variables

For the wrapper scripts in `build/bin/`, you can configure the JVM and model paths via environment variables:

- `KORAPXMLTOOL_MODELS_PATH`: Directory where tagger and parser models are searched if not found locally. (Default: `../lib/models` relative to the wrapper script's directory)
- `KORAPXMLTOOL_XMX`: Maximum Java heap memory size (e.g., `16g`, `500g`). (Default: auto-detected based on available system memory, input size, and workload type)
- `KORAPXMLTOOL_JAVA_OPTS`: Additional Java options (e.g., `-XX:+UseG1GC`).

## Exit codes

- `0`: Success. Texts without tokens (which a Krill export skips), annotation files of such texts that are empty or only have an XML declaration, and texts for which an annotation ZIP has no entry are no errors.
- `1`: Error. This includes runs that went through to the end but could not process some texts, annotation layers or headers, e.g. because of broken XML. Their number and the first few of them are printed to stderr and to the log file. When Java runs out of memory, the run stops immediately: set `KORAPXMLTOOL_XMX` to a higher value and repeat it.
- `2`: Invalid command line options.

After an error, the output file is left in place, but it is incomplete. In a makefile, use `.DELETE_ON_ERROR:` so that `make` does not take it for finished in the next run.

## Conversion to [CoNLL-U format](https://universaldependencies.org/format.html)

```shell script
$ ./build/bin/korapxmltool app/src/test/resources/wdf19.zip | head -10

# foundry = base
# filename = WDF19/A0000/13072/base/tokens.xml
# text_id = WDF19_A0000.13072
# start_offsets = 0 0 14 17 25 30 35 42 44 52 60 73
# end_offsets = 74 12 16 24 29 34 41 43 51 59 72 74
1	Australasien	_	_	_	_	_	_	_	_
2	on	_	_	_	_	_	_	_	_
3	devrait	_	_	_	_	_	_	_	_
4	peut	_	_	_	_	_	_	_	_
5	être	_	_	_	_	_	_	_	_

```

## Conversion from CoNLL-U / CoNLL-U Plus back to KorAP-XML

Annotated CoNLL-U (`.conllu`) or [CoNLL-U Plus](https://universaldependencies.org/ext-format.html) (`.conllup`) files
that keep the `# foundry`, `# text_id`, `# start_offsets` and `# end_offsets` comments from the CoNLL-U export
can be converted back into a KorAP-XML annotation ZIP (`<foundry>/morpho.xml`, plus `dependency.xml` if HEAD/DEPREL are set):

```shell script
./build/bin/korapxmltool -t zip annotated.conllup   # writes annotated.zip
```

In CoNLL-U Plus files, the `# global.columns` header determines which column holds which field (it must declare an `ID` column).
A named-entity column called `NE` or `NER` (optionally namespaced, e.g. `MONAPIPE:NER`) is written to a separate
`<foundry>/ne.xml` layer in the KorAP-XML named-entity format. Contiguous BIO/IO sequences (such as `B-PER` + `I-PER`)
are collapsed into one multi-token entity span (`from` of the first token to `to` of the last token) with bare normalized
class names in prefix-first `CLASS[:specifier]` form (`PER`, `LOC`, `ORG`, `MISC`; GermEval's `OTH` → `MISC` and
`*part`/`*deriv` → `:part`/`:deriv`, e.g. `PER:part`, `LOC:deriv`; outside `O` tags are omitted; other foundry-specific
tags such as `persName:forename` or `GPE` are kept verbatim). As with POS tags, a foundry has one NE layer:
alternative or nested tags go into the same column, separated by `|` (e.g. `B-PER|B-ORG`, or `I-ORG|B-LOC` for nested
entities). A second NE annotation belongs into its own foundry, i.e. its own file; several NE columns in one file are rejected.

```
# global.columns = ID FORM LEMMA UPOS XPOS FEATS HEAD DEPREL DEPS MISC NER
# foundry = monapipe
# text_id = TG26-part1_Alberti-Konrad.00001
# start_offsets = 0 0 7 15
# end_offsets = 16 6 14 16
1	Konrad	Konrad	PROPN	NE	Case=Nom	_	_	_	_	B-PER
2	Alberti	Alberti	PROPN	NE	Case=Nom	_	_	_	_	I-PER
3	-	-	PUNCT	$(	_	_	_	_	_	_
```

The Krill export (`-t krill`) indexes `ne.xml`, CoreNLP's `corenlp/ne_<model>.xml`, and NKJP's `named.xml` as **both**
multi-token spans (`<>:<foundry>/ne:<tag>`) and bare per-token annotations (`<foundry>/ne:<tag>` on every covered token).
That way whole entities can be searched with `<monapipe/ne=PER>` (or `contains(<monapipe/ne=ORG>, "Bank")`), while
single tokens inside an entity can be matched with `[monapipe/ne=PER]`. Legacy single-token `ne*.xml` files with
BIO/IO prefixes or unnormalized CoreNLP/GermEval tags (`PERSON`, `LOCATION`, `ORGANIZATION`, `OTH`, `*part`, `*deriv`)
are collapsed into spans automatically (a legacy file whose only tags in a text are bare `MISC` cannot be distinguished
from the current span format). As in korapxml2krill, several NE models of the same foundry (e.g.
`ne_dewac_175m_600.xml` and `ne_hgc_175m_600.xml`) share this layer: where the models disagree, both tags are kept as
alternatives; where they agree, the tag is indexed once.

## Conversion to language model training data input format from KorAP-XML

```shell script
$ ./build/bin/korapxmltool -t w2v app/src/test/resources//wdf19.zip

Arts visuels Pourquoi toujours vouloir séparer BD et Manga ?
Ffx 18:20 fév 25 , 2003 ( CET ) soit on ne sépara pas , soit alors on distingue aussi , le comics , le manwa , le manga ..
la bd belge et touts les auteurs européens ..
on commence aussi a parlé de la bd africaine et donc ...
wikipedia ce prete parfaitement à ce genre de decryptage .
…
```

### Example producing language model training input with preceding metadata columns

```shell script
./build/bin/korapxmltool -m '<textSigle>([^<]+)' -m '<creatDate>([^<]+)' -t w2v app/src/test/resources//wdf19.zip
```
```
WDF19/A0000.10894	2014.08.28	Arts visuels Pourquoi toujours vouloir séparer BD et Manga ?
WDF19/A0000.10894	2014.08.28	Ffx 18:20 fév 25 , 2003 ( CET ) soit on ne sépara pas , soit alors on distingue aussi , le comics , le manwa , le manga ..
WDF19/A0000.10894	2014.08.28	la bd belge et touts les auteurs européens ..
WDF19/A0000.10894	2014.08.28	on commence aussi a parlé de la bd africaine et donc ...
WDF19/A0000.10894	2014.08.28	wikipedia ce prete parfaitement à ce genre de decryptage .
```

### Conversion to a NOW corpus format variant (example)

One text per line with `<p>` as sentence delimiter.

```shell script
./build/bin/korapxmltool -t now /vol/corpora/DeReKo/current/KorAP/zip/*24.zip | pv > dach24.txt
```

### Using lemmas instead of surface forms in word2vec / NOW output

If lemma annotations (morpho layer) are present alongside the base tokens, you can output lemmas instead of surface tokens with `--lemma`.

```shell script
# Word2Vec style output with lemmas where available
./build/bin/korapxmltool --lemma -t w2v app/src/test/resources/goe.tree_tagger.zip | head -3

# NOW corpus style output with lemmas
./build/bin/korapxmltool --lemma -t now app/src/test/resources/goe.tree_tagger.zip | head -1
```

If a lemma for a token is missing (`_`) the surface form is used as fallback.

### Lemma-only mode and I/O scheduling

- `--lemma-only`: For `-t w2v` and `-t now`, skip loading `data.xml` and output only lemmas from `morpho.xml`. This reduces memory and speeds up throughput.
- `--sequential`: Process entries inside each zip sequentially (zips can still run in parallel). Recommended for `w2v`/`now` to keep locality and lower memory.
- Parallel `w2v`/`now` runs schedule ZIPs in argument order and use a single bounded entry backlog across all open ZIPs. Completion and output order can still vary when multiple ZIPs run concurrently. Use `--largest-first` to opt into size-descending scheduling when minimizing the low-parallelism tail matters more than corpus order. For reproducible server runs, set both `--threads` and `--zip-parallelism` explicitly.
- `--exclude-zip-glob GLOB` (repeatable): Skip zip basenames that match the glob (e.g., `--exclude-zip-glob 'w?d24.tree_tagger.zip'`).

Example for large NOW export with progress and exclusions:

```
KORAPXMLTOOL_XMX=64g KORAPXMLTOOL_MODELS_PATH=/data/models KORAPXMLTOOL_JAVA_OPTS="-XX:+UseG1GC -Djdk.util.zip.disableMemoryMapping=true -Djdk.util.zip.reuseInflater=true" \
     ./build/bin/korapxmltool -l info -j 100 --zip-parallelism 8 \
     --lemma-only --sequential -t now \
     --exclude-zip-glob 'w?d24.tree_tagger.zip' \
     /vol/corpora/DeReKo/current/KorAP/zip/*24.tree_tagger.zip | pv > dach2024.lemma.txt
```

At INFO level the tool logs:
- The ZIP processing order with file sizes (argument order by default, or size-descending with `--largest-first`).
- For each zip: start message including its size and a completion line with cumulative progress, ETA and average MB/s.

### Conversion to Krill (KoralQuery) JSON format

Generate a tar archive containing gzipped Krill/KoralQuery JSON files across all provided foundries.

```shell script
./build/bin/korapxmltool -t krill -D out/krill \
  app/src/test/resources/wud24_sample.zip \
  app/src/test/resources/wud24_sample.spacy.zip \
  app/src/test/resources/wud24_sample.marmot-malt.zip
```

This writes `out/krill/wud24_sample.krill.tar` plus a log file. Add more annotated KorAP-XML zips (e.g., TreeTagger, CoreNLP) to merge their layers into the same Krill export; use `--non-word-tokens` if punctuation should stay in the token stream.

### Adding stand-off metadata (classifications, links) to the Krill export

In addition to token and span annotations, text-level metadata can be supplied as
*stand-off metadata*: one `<standOff>` XML file per corpus that assigns metadata to
texts by their `raw_text/@docid`. This is useful for classifications that are produced
separately (e.g. Wikipedia topic domains) or for data that changes occasionally (e.g.
external links), without changing the source TEI files and re-running the corpus conversion.

Just list such files alongside the zips — they are auto-detected by content (root
element `<standOff>`), so no extra option is needed:

```shell script
./build/bin/korapxmltool -t krill -D out/krill \
  app/src/test/resources/rei_sample.zip \
  app/src/test/resources/rei_sample.domains.meta.xml
```

Each `<metadataLayer>` becomes a Krill metadata field named after the layer's
`xml:id`: `type="classification"` layers become `type:keywords` fields, `type="links"`
layers become `type:attachement` fields. `type="places"` layers declare places in a TEI
`<listPlace>` and assign them to texts with `<placeRef>`: each `<region type="x">` of the
place becomes a `type:string` field `<layer>X`, its `<geo>` the `type:integer` fields
`<layer>Lat` and `<layer>Lon` in thousandths of a degree (for range queries such as
`pubPlaceLat > 47000 & pubPlaceLat < 48000`), see
[rei_sample.places.meta.xml](app/src/test/resources/rei_sample.places.meta.xml). By default every category present in the file
is indexed, leaving the selection (e.g. top-k / threshold) to the tool that produced it.

A classification file is, for example, produced by piping the NOW output through a
classifier:

```shell script
./build/bin/korapxmltool -t now app/src/test/resources/rei_sample.zip \
  | docker run --rm -i korap/wiki-taxonomy > rei_sample.wikiDomain.meta.xml
```

### Regions and coordinates of publication places

With `--places DIR`, the Krill export looks up the publication place (`<pubPlace>`) of each text in tables, and adds
the same metadata fields as a stand-off layer of type `places` with the id `pubPlace`:

```shell script
./build/bin/korapxmltool -t krill -D out/krill --places path/to/tables corpus.zip corpus.spacy.zip
```

`DIR` contains tab-separated tables in UTF-8. Lines starting with `#` are comments, the first other line names the columns:

- `places.tsv`: `name`, `lat`, `lon` (decimal degrees) and `spellings` (other spellings, separated by `|`). Each further
  column is a kind of region that the place belongs to, under any name: `county` becomes the field `pubPlaceCounty`.
- `regions.tsv` (optional): `corpus` (the sigle; without its year it stands for all years) and `title`. Each further
  column is a kind of region that the whole corpus stands for. It takes precedence over the regions of its places.

```
name	lat	lon	spellings	county
Iași	47.167	27.600	Iaşi|Jassy	Iași
```

This results in `pubPlaceCounty` (`type:string`), and in `pubPlaceLat` and `pubPlaceLon` (`type:integer`, in thousandths
of a degree). Texts without a place of their own inherit it from the document or corpus. Names and spellings have to match
exactly, apart from white space and the Unicode encoding of diacritics. Unknown ones are listed in the log file with their
number of texts; these texts get no such fields. If a stand-off file also assigns a place to a text, it wins.
Invalid tables are an error. `--places` cannot be used for updating a Krill tar or with other output formats.

### Updating an existing Krill tar (merge mode)

An existing Krill tar can also be used as *input* and updated with new metadata
and/or annotation foundries — useful when the original KorAP-XML ZIPs are no longer
at hand, or when a single annotation foundry (e.g. an improved topic-domain
classification) must be fixed without re-running the whole conversion. Merge mode is
switched on simply by listing a `.tar` file among the inputs:

```shell script
# Update/add a stand-off classification in an existing Krill tar
./build/bin/korapxmltool -t krill -D out/krill \
  out/krill/rei_sample.krill.tar rei_sample.wikiDomain.meta.xml

# Replace (or add) the TreeTagger annotations in an existing Krill tar
./build/bin/korapxmltool -t krill -D out/krill \
  out/krill/rei_sample.krill.tar app/src/test/resources/rei_sample.tree_tagger.zip
```

The result is written to a new tar (`<name>.updated.krill.tar`, or the path given
with `-o`); the input tar is never modified, so an interrupted run cannot damage
existing data. Properties of the merge:

- Texts not affected by the new inputs are copied through byte-identically, without
  even being decompressed; affected texts are patched and recompressed in parallel.
- Every foundry contained in the supplied annotation ZIPs is treated as
  authoritative: its existing annotations are replaced entirely; other foundries are
  left untouched. The patched texts are identical to what a full re-export with the
  same inputs would produce.
- Metadata fields from stand-off files, `<xenoData>` and header ZIPs replace fields
  with the same key and are appended otherwise. `creationDate`/`pubDate` are only
  replaced when a new *text-level* header is supplied, so corpus-level headers cannot
  clobber per-text dates.
- Texts present in the new inputs but missing from the tar are ignored with a
  warning. The base tokenization of the tar cannot be changed:
  `data.xml`/`tokens.xml`/`structure.xml` entries are ignored as well.
- Tars produced by korapxml2krill (Perl) are supported; untouched texts and
  annotations keep their exact original form.

## Annotation

### Tagging with integrated MarMoT POS tagger directly to a new KorAP-XML ZIP file

You need to download the pre-trained MarMoT models from the [MarMoT models repository](http://cistern.cis.lmu.de/marmot/models/CURRENT/).

You can specify the full path to the model, or set the `KORAPXMLTOOL_MODELS_PATH` environment variable to specify a default search directory:

```shell script
# With full path
./build/bin/korapxmltool -t zip -T marmot:models/de.marmot app/src/test/resources/goe.zip

# With KORAPXMLTOOL_MODELS_PATH (searches in /data/models/ if model not found locally)
export KORAPXMLTOOL_MODELS_PATH=/data/models
./build/bin/korapxmltool -t zip -T marmot:de.marmot app/src/test/resources/goe.zip

# Without setting KORAPXMLTOOL_MODELS_PATH (searches current directory only)
./build/bin/korapxmltool -t zip -T marmot:models/de.marmot app/src/test/resources/goe.zip
```

### Tagging with integrated OpenNLP POS tagger directly to a new KorAP-XML ZIP file

You need to download the pre-trained OpenNLP models from the [OpenNLP model download page](https://opennlp.apache.org/models.html#part_of_speech_tagging) or older models from the [legacy OpenNLP models archive](http://opennlp.sourceforge.net/models-1.5/).
```shell script
./build/bin/korapxmltool -t zip -T opennlp:/usr/local/kl/korap/Ingestion/lib/models/opennlp/de-pos-maxent.bin /tmp/zca24.zip
```

### Tag and lemmatize with integrated TreeTagger

(Requires Docker)

```shell script
./build/bin/korapxmltool -T treetagger:german -t zip app/src/test/resources/wdf19.zip
```
See [TreeTagger Docker Image with CoNLL-U Support](https://github.com/KorAP/conllu-treetagger-docker).

### Tag and lemmatize with integrated spaCy to CoNLL-U

(Requires Docker)
```shell script
./build/bin/korapxmltool -j 1 -T spacy ./app/src/test/resources/goe.zip | less
```

### Tag, lemmatize and dependency parse with spaCy directly to a new KorAP-XML ZIP file

```shell script
./build/bin/korapxmltool -P spacy -t zip ./app/src/test/resources/goe.zip
```

### Tag, lemmatize and constituency parse with CoreNLP (3.X) directly to a new KorAP-XML ZIP file

Download the Stanford CoreNLP v3.X POS tagger and constituency parser models (e.g., `german-fast.tagger` and `germanSR.ser.gz`) into `libs/`.

```shell script
./build/bin/korapxmltool -t zip -D out \
  -T corenlp:libs/german-fast.tagger \
  -P corenlp:libs/germanSR.ser.gz \
  app/src/test/resources/wud24_sample.zip
```

The resulting `out/wud24_sample.corenlp.zip` contains `corenlp/morpho.xml` and `corenlp/constituency.xml` alongside the base tokens.

### Recognize named entities with CoreNLP (3.X) directly to a new KorAP-XML ZIP file

The German CoreNLP 3.9.2 models, including the NER model `german.conll.germeval2014.hgc_175m_600.crf.ser.gz`
(and also `german-fast.tagger` and `germanSR.ser.gz`), are in the models jar on Maven Central:

```shell script
curl -sLO https://repo1.maven.org/maven2/edu/stanford/nlp/stanford-corenlp/3.9.2/stanford-corenlp-3.9.2-models-german.jar
unzip -j -d libs stanford-corenlp-3.9.2-models-german.jar \
  edu/stanford/nlp/models/ner/german.conll.germeval2014.hgc_175m_600.crf.ser.gz

./build/bin/korapxmltool -t zip -D out \
  -N corenlp:libs/german.conll.germeval2014.hgc_175m_600.crf.ser.gz \
  app/src/test/resources/wud24_sample.zip
```

This writes `corenlp/ne.xml` with one span per entity covering all its tokens (e.g. `from` of *"New"* to `to` of *"York"*),
using the short CoNLL/ParlaMint/UNER class names (`PER`, `LOC`, `ORG`, `MISC`; outside `O` tags are omitted). `-N` can be
combined with `-T corenlp -P corenlp` to get all CoreNLP layers in one ZIP. In Krill, entities are indexed both as spans
(`<corenlp/ne=PER>`) and as bare token annotations (`[corenlp/ne=PER]`). The CoreNLP models tag in the IO scheme, so two
adjacent entities of the same class come out as one.

On the GermEval 2014 test set (96,499 tokens, the same pre-tokenized input for all systems, exact-match entity F1),
this model clearly outperforms both the older CoreNLP models and spaCy's `de_core_news_lg` 3.8, and is about 2.5×
faster than spaCy (single CPU thread, model loading excluded; it was trained partly on GermEval data, though):

| Model | PER | LOC | ORG | MISC¹ | PER/LOC/ORG | tokens/s |
|---|---|---|---|---|---|---|
| CoreNLP `german.conll.germeval2014.hgc_175m_600` (default) | 84.2 | 81.0 | 68.7 | 69.2 | **79.2** | 25,000 |
| spaCy `de_core_news_lg` 3.8 (NER only) | 80.4 | 66.1 | 57.0 | 40.8 | 68.7 | 9,800 |
| CoreNLP `german.dewac_175m_600` (3.5.2) | 71.7 | 63.8 | 45.1 | 38.2 | 62.3 | 19,500 |
| CoreNLP `german.hgc_175m_600` (3.5.2) | 70.0 | 61.7 | 45.6 | 35.9 | 60.7 | 22,700 |

¹ GermEval's `OTH` and derivations such as *deutsche* (`*deriv`) counted as MISC.

### Annotate with any external CoNLL-U tool

Any tagger or parser that reads CoNLL-U from stdin and writes annotated CoNLL-U to stdout can be plugged in with `-A`.
korapxmltool starts one instance of the command per job (`-j`) and sends it the documents in the CoNLL-U format shown
[above](#conversion-to-conll-u-format). The tool must pass the `# text_id`, `# start_offsets` and `# end_offsets`
comment lines through unchanged, because they are needed to map the annotations back to the text. Ideally, it also echoes the `# eot` line that follows each document and the `# eof` line at the end of the input,
so that each document's output can be passed on as soon as it is ready. A tool that ignores these lines and only
prints its output at the end of the input also works.
With `-t zip`, the annotations are written to `<foundry>/morpho.xml` (and `dependency.xml` if HEAD/DEPREL are set).
The foundry is the one given with `-F`, otherwise a name guessed from the command (`spacy`, `tree_tagger`, `marmot`,
`opennlp`, `corenlp`, `udpipe`, `stanza`), otherwise the tool's `# foundry` comment. A tool that just echoes the input's
`# foundry = base` therefore needs `-F`:

```shell script
./build/bin/korapxmltool -t zip -j4 -F tree_tagger \
  -A "docker run --rm -i korap/conllu-treetagger -l french" \
  app/src/test/resources/wdf19.zip
```

Without `-t`, the annotated CoNLL-U is written to stdout instead.

### Recognize named entities with an external CoNLL-U Plus tool

Like external taggers and parsers, an external named-entity recognizer can be run with `-A`. It reads CoNLL-U from
stdin and writes CoNLL-U Plus with an `NE` or `NER` column declared in `# global.columns` (see
[above](#conversion-from-conll-u--conll-u-plus-back-to-korap-xml)); it may print this header only once for all
documents. The tags are written to `<foundry>/ne.xml`; if the tool leaves the morpho columns empty, no `morpho.xml`
is written. The foundry is determined as [above](#annotate-with-any-external-conll-u-tool), so set it with `-F`:

```shell script
./build/bin/korapxmltool -t zip -F monapipe -A "my-ner-tool --conllu" ./app/src/test/resources/wud24_sample.zip
```

BIO/IO tags from the external tool are collapsed into multi-token entity spans with bare class names (`PER`, `LOC`, `ORG`, `MISC`), so `<monapipe/ne=PER>` matches full names and `[monapipe/ne=PER]` matches every token inside one.

### Mark direct speech with an external CoNLL-U Plus tool

Span annotations other than named entities use the same mechanism with their own column and layer. A `SPEECH`
column, namespaced as CoNLL-U Plus requires (e.g. `QM:SPEECH`), is written to `<foundry>/speech.xml` and indexed as
`<foundry>/speech:<tag>`. As in all span columns, `*` (CoNLL-U Plus's value for "known to be empty"), `_` and `O`
mark tokens outside any span. For example,
[conllu-speech](https://github.com/KorAP/conllu-speech) marks direct speech
by its quotation marks (`B-direct`/`I-direct`):

```shell script
./build/bin/korapxmltool -t zip -F qm -A "conllu-speech" ./app/src/test/resources/wud24_sample.zip
```

In KorAP, `<qm/speech=direct>` then matches a speech, and `contains(<qm/speech=direct>, [...])` searches within
speech (with `focus(contains(<qm/speech=direct>, {[...]}))`, the inner tokens are the matches). Unlike named
entities, such spans may cross sentence boundaries (`I-` at the start of a sentence continues the span), and the
tokens they cover get no annotation of their own. As with NE, a foundry has one such span layer.

### Parse using the integrated Maltparser directly to a new KorAP-XML ZIP file

You need to download the pre-trained MaltParser models from the [MaltParser model repository](http://www.maltparser.org/mco/mco.html).
Note that parsers take POS tagged input.

```shell script
./build/bin/korapxmltool -t zip -j2 -P malt:german.mco goe.tree_tagger.zip
```

### Tag with MarMoT and parse with Maltparser in one run directly to a new KorAP-XML ZIP file
```shell script
./build/bin/korapxmltool -t zip -T marmot:models/de.marmot -P malt:german.mco goe.zip
```

## Development and License

**Author**:

* [Marc Kupietz](https://www.ids-mannheim.de/digspra/personal/kupietz.html)

Copyright (c) 2024-2026, [Leibniz Institute for the German Language](http://www.ids-mannheim.de/), Mannheim, Germany

This package is developed as part of the [KorAP](http://korap.ids-mannheim.de/)
Corpus Analysis Platform at the Leibniz Institute for German Language
([IDS](http://www.ids-mannheim.de/)).

It is published under the GNU General Public License, Version 3, 29 June 2007.

## Contributions

Contributions are very welcome!

Your contributions should ideally be committed via our [Gerrit server](https://korap.ids-mannheim.de/gerrit/)
to facilitate reviewing (
see [Gerrit Code Review - A Quick Introduction](https://korap.ids-mannheim.de/gerrit/Documentation/intro-quick.html)
if you are not familiar with Gerrit). However, we are also happy to accept comments and pull requests
via GitHub.
