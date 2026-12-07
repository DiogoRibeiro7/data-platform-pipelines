> Copied from data-platform-lab at 41d96ff (docs/snap-arxiv-citation-networks-proposal.md).

# SNAP arXiv citation networks (HEP-PH, HEP-TH): platform proposal

Status: **external references registered, canonical snapshots and platform ingestion not enabled**.
This proposal defines the intended platform contract for two timestamped citation networks from the
Stanford Network Analysis Project: arXiv HEP-PH (34,546 papers, 421,578 citations) and arXiv HEP-TH (27,770
papers, 352,807 citations), papers submitted from 1992 to 2003. It does not enable ingestion, curation,
PostgreSQL publication or serving.

The registry holds the two sources as external references, `snap-cit-hepph` and `snap-cit-hepth`, added on
branch `source/snap-arxiv-citation-networks` of `DiogoRibeiro7/data` at commit `3884ac3` (record the merge
commit here once it exists). No bytes are stored in the registry: each record pins the files by URL, commit
and SHA-256, and the consumer downloads and verifies them.

## Why keep them

They are the standard public examples of growing networks with a time stamp on every node, which is what
any study of network growth needs: preferential attachment, aging, fitness, densification, citation
forecasting and link prediction over time. The first consumer is
`medium-blog/preferential-attachment-citations`, which measures the attachment rule month by month. A typed
event table (who cited whom, and in which month) would let later studies start from the same history
instead of reparsing the identifiers.

## Sources and pins

| Network | Papers | Citations | Pinned copy | Files and SHA-256 (first 12) |
| --- | --- | --- | --- | --- |
| HEP-PH | 34,546 | 421,578 | `centrality/ucpay-data` at `bea6341e126e1ec5baa21e3df871165f90c2e41e` | `Cit-HepPh.txt` `f031d7e711bd`, `cit-HepPh-dates.txt` `07d313535bb9` |
| HEP-TH | 27,770 | 352,807 | `MridulS/euroscipy-networkx` at `094ff65bfdf1f51637755f57934114cd0f17d3be` (mirror: `Azzaare/multiplex-carbonara` at `c911bd08aa4120a3ebf099b03eb1fa1670a3a255`) | `cit-HepTh.txt` `202f2e347722` (mirror `556bd671a7a0`) |

SNAP itself was not reachable when the companion was built, so both networks come from pinned GitHub
copies. The HEP-PH edge file carries SNAP's header with SNAP's counts. The two HEP-TH copies differ only in
their comment header.

### Rights

The SNAP pages state no licence. Both registry records leave redistribution unresolved. Cite Leskovec,
Kleinberg and Faloutsos (2005), Graphs over time, KDD 2005, and Gehrke, Ginsparg and Kleinberg (2003),
Overview of the 2003 KDD Cup, SIGKDD Explorations 5(2), 149-151. Terms of reuse must be confirmed with SNAP
before any canonical snapshot stores the bytes.

### Source characteristics to preserve

Measured on the pinned files. Silver keeps all of them as given.

- **Identifiers are integers.** SNAP stores old-style arXiv numbers as integers, so leading zeros are lost:
  `1001` is `hep-ph/0001001`. Keep the integer and add the zero-padded seven-digit string. The first four
  digits give the year and month of submission.
- **The month in the identifier is reliable.** For HEP-PH it equals the month in SNAP's dates file for 98.84%
  of the 30,558 papers that have a date there, and is within one month for 99.58%.
- **The HEP-TH dates file in circulation is the HEP-PH file.** The file named `Cit-HepTh-dates.txt` in the
  Azzaare copy is byte-identical to the HEP-PH dates file, and the one in the MridulS copy has the same rows
  without the header. Their identifiers cover 30,558 of the 34,546
  HEP-PH papers and, in HEP-TH, only numbers that happen to be shared with HEP-PH papers. Never join them to
  HEP-TH. Use the identifier month, or a dates file taken from SNAP directly.
- **Cross-listed papers.** The dates file gives cross-listed papers ids `11<id>`. Keep them as published.
- **Citations that go forward in time.** Some edges point to a paper from the same month (5,215 in HEP-PH,
  7,338 in HEP-TH) or a later month (1,615 and 943), because arXiv papers are revised after submission.
  Keep them and flag them. Whether to drop them is a study decision.

## Proposed platform contract after approval

These are implementation requirements, **not available commands or tables**. They use the established
[registry handoff and BlobStore/S3 path](../registry-handoff-ingestion.md). The
[generic Silver recipes](https://github.com/DiogoRibeiro7/data-platform-lab/blob/41d96ffee3c3b6e59334e2a74820c529ff53e0eb/docs/generic-silver-curation.md) accept comma-separated CSV only, so the
tab-separated SNAP files need either a canonical CSV conversion in the registry or a new reader.

| Layer | Proposed contract |
| --- | --- |
| Bronze | Exact canonical files in the content-addressed BlobStore, every hash verified before promotion, source commit and lineage retained. |
| Silver | Per network, a paper table (integer id, padded id, identifier month, SNAP date where present) and a citation table (citing id, cited id, citing month, cited month, a flag for same-month and later-month citations). Natural grain: paper id, and the citing-cited pair. Expected rows 34,546 and 421,578 (HEP-PH), 27,770 and 352,807 (HEP-TH). |
| Gold | A monthly panel per network: papers at risk, citations received in the month, citations received before it, age in months. This is what growth studies fit. |
| Vintage | Dataset ID, registry commit, source hashes and model version. A dates file obtained from SNAP is a separate vintage. |

Before enabling any adapter, add bounded fixtures for the comment header, integer identifiers with lost
leading zeros, `11`-prefixed cross-listed ids and forward citations, and verify exact-source replay. No
publication or acceptance result exists yet.
