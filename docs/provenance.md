# Source provenance inventory

Status: **technical provenance review and maintainer attestation complete for the initial experimental release; separate publication checks outstanding**.

This inventory complements [protocol research](protocol.md). A reference listed here is not evidence that its code was copied, nor proof that no code was copied. Exact revisions consulted during development have not yet been established; review snapshots are recorded below. Preserve any required third-party copyright and license notices for incorporated material.

| Reference | License status (prior review) | Research relevance | Revision actually consulted / incorporation |
| --- | --- | --- | --- |
| [ge-ethernet-SRTP](https://github.com/TheMadHatt3r/ge-ethernet-SRTP), Collin Matthews | MIT | Session initialization, short register reads | Unknown / pending |
| [uGESRTP](https://github.com/kkuba91/uGESRTP) | MIT | Typed memory access and transfer behavior | Unknown / pending |
| [ICSNPP GE SRTP](https://github.com/cisagov/icsnpp-ge-srtp) | BSD-3-Clause | Passive protocol parsing and field interpretations | Unknown / pending |
| [jGESRTP](https://github.com/Campajroska/jGESRTP) | Not established | Additional protocol research | Unknown / pending; no incorporation authorized until resolved |
| [Denton et al., 2017](https://doi.org/10.1016/j.diin.2017.06.005) | CC BY-NC-ND 4.0 (article) | Published protocol findings | DOI identifies publication; historical access date unknown |
| [Horner SRTP documentation](https://cscapehelp.hornerautomation.com/Content/HW_Config/ETN-SRTP.htm) | Documentation; reuse rights not established | Selector and addressing research | Historical version/date unknown; public page reviewed 2026-12-16 |
| [pycomm3](https://github.com/ottowayi/pycomm3) | MIT | Architecture reference | Historical revision unknown |
| [ciplink](https://github.com/rowanrama/ciplink) | MIT | Architecture reference | Historical revision unknown |
| [Python issue 35751](https://bugs.python.org/issue35751), [issue 29211](https://bugs.python.org/issue29211) | Public issue reports; no code reuse asserted | Runtime exception delivery behavior | Cited in architecture notes; historical access dates unknown |

## Ownership confirmation

On 2026-12-16, Jesse Bolognini confirmed that gecomm is an independently developed personal project and that he has the right to publish it outside his employment. The project copyright notice now identifies him. Upstream research acknowledgments are retained in the documentation. This is the maintainer's confirmation, not an independent legal opinion.

## Targeted source comparison (2026-12-16)

The following upstream repository snapshots were retrieved for this review. These are review revisions, not proof of the revisions originally consulted during development.

| Repository | Review commit | Files inspected | License / attribution |
| --- | --- | --- | --- |
| ge-ethernet-SRTP | [280a03c](https://github.com/TheMadHatt3r/ge-ethernet-SRTP/tree/280a03c5ac7a4f4f5489a1e539adcb22558c40a9) | LICENSE, lib/GE_SRTP.py, lib/GE_SRTP_Messages.py | MIT; Collin Matthews (2020) |
| uGESRTP | [c13c0a7](https://github.com/kkuba91/uGESRTP/tree/c13c0a7b63d18073517c4c9bc98a69c2c4ec1b79) | LICENSE, uGESRTP.cs | MIT; kkuba91 (2020) |
| ICSNPP GE SRTP | [cc28a31](https://github.com/cisagov/icsnpp-ge-srtp/tree/cc28a311bf8dbb64b2fa83610f609992df3f8281) | LICENSE.txt, analyzer/ge_srtp.spicy, analyzer/ge_srtp_enums.spicy, analyzer/ge_srtp_functions.spicy | BSD-3-Clause; Battelle Energy Alliance, LLC (2024) |
| jGESRTP | [33ac9f2](https://github.com/Campajroska/jGESRTP/tree/33ac9f2c6a7b8d7479c3ae7b219f5eb4b3594686) | jGESRTP/src/main/java/com/gesrtp/jgesrtp/JGESRTP.java | No explicit license identified in the retrieved tree and source header |

Compared upstream implementation text against gecomm/protocol.py, gecomm/addressing.py, gecomm/transport.py, tests/test_protocol.py, tests/test_protocol_blocks.py, tests/test_protocol_writes.py and tests/test_session.py. The comparison trimmed lines, collapsed whitespace, excluded lines shorter than 12 characters and punctuation-only lines, and searched for identical normalized lines. Only the generic statement `import struct` matched. This is a targeted exact-line screen, not a semantic, translated-code, complete-tree or historical provenance audit. Common wire constants, layouts and selectors can reflect the same protocol without demonstrating copying.

Collin Matthews is credited in the research acknowledgments and upstream inventory. No additional third-party implementation license notices are asserted on the basis of this screen alone. Determine whether source, expressive tables, documentation or fixtures were adapted before deciding final attribution. Do not incorporate unlicensed jGESRTP implementation material. The research paper and Horner documentation were not compared in this screen.

## Focused Matthews implementation comparison (2026-12-16)

Compared the original Python client's `readSysMemory`, `fastDecodeResponseMessage`, `initConnection`, `sendSocketCommand`, message template and selector mappings against gecomm's stateless codec, typed reference descriptors, asynchronous transport and fixed synthetic short-message fixtures. Matthews copies a predefined list of byte values, edits single-word request fields and extracts status and a single register from a socket response. gecomm constructs a zero-initialized frame, packs explicit little-endian offsets and counts, validates framing, sequence, acknowledgment and payload length, and separates transport from protocol logic.

The common initialization bytes, selectors, conventional mailbox bytes, reserved header defaults and field offsets are wire-format similarities. In particular, the synthetic R100 request uses the same conventional header defaults as the upstream template. The reviewed implementation sections do not show substantial copied expressive code; this observation cannot establish the complete historical origin of every constant, fixture or adapted implementation.

The project's MIT LICENSE identifies Jesse Bolognini. Following maintainer direction, the standalone Matthews license copy was removed from the current source and distribution inventory because the targeted review supports research-reference attribution rather than inclusion of upstream implementation code. The upstream copyright, license identification and pinned source link remain recorded here and acknowledged in README. This decision assumes no copyrightable upstream material was incorporated; it is not a definitive historical or legal clearance. If incorporated material is identified, restore all applicable notices and permissions before distribution. Other upstream review gates remain open.

## Current-tree technical review (2026-12-16)

Reviewed commit `8205395fc34f567b56334ff35c48c93ebe48f0ba` (tree `a3986759748c7a669cc5323da5daf863bc7b3596`). The inventory contained 97 tracked files, including 26 library modules, 40 test modules and 13 documentation files. All tracked paths are text source, tests, documentation, release scripts or configuration. No standalone PLC project exports, captured traffic, binary firmware, vendor libraries or customer data files were identified by the path inventory.

The review retrieved the tracked text and screened for source-attribution markers, external references, capture and proprietary-data markers, known example identifiers, IP addresses and local-path patterns. This is a heuristic screen, not a formal secrets scan, complete semantic review, or a proof of the origin of each line. Generic private IPv4 examples appear in documentation; these are not evidence of specific customer endpoints. No customer-specific export or captured traffic was identified in the screened material. Existing packaging exclusion rules also prohibit packet captures.

The prior normalized-line comparison against seven upstream implementation files was extended to thirteen library modules covering addressing, catalog, driver, datatypes, execution, planning, PME parsing, protocol, session, transport and write lifecycle. The only identical normalized line found was the generic Python import of struct. Other library modules were screened for source markers and references, not compared exhaustively against all upstream code. This does not prove absence of translated or adapted material.

### Reference disposition

| Reference | Current-tree assessment | Evidence and limitations |
| --- | --- | --- |
| ge-ethernet-SRTP | Research reference | Focused codec and transport comparison above; shared functional wire fields |
| uGESRTP | Research reference | Distinct Python descriptor and codec design; shared protocol and transfer facts; exact-line screen |
| ICSNPP GE SRTP | Research reference | Parser field meanings and selector values; project implements its own client, not a Zeek analyzer; exact-line screen |
| jGESRTP | Research reference only | Extended-response notes and deferred extended-write research; no explicit license identified and no incorporation authorized |
| Denton et al. | Academic reference | Published article has CC BY-NC-ND 4.0 license, as stated on page 1 of [the public PDF](https://www.fit.vut.cz/research/publication-file/11520/denton-leveraging.pdf). Cite technical findings rather than reproduce the article, expressive tables or figures; no paper or figures are bundled. Full textual similarity was not measured. |
| Horner SRTP documentation | Vendor documentation reference | Public page supplies service and selector facts; no vendor documentation or images bundled; no redistribution permission assumed |
| pycomm3 | Design reference | Architecture notes explicitly identify it as a reference, not a dependency. Reviewed license at [36aeb19](https://github.com/ottowayi/pycomm3/blob/36aeb19b5cb47495df9fd1caa38ce9d2f6d12ea3/LICENSE): MIT, Ian Ottoway (2020) and Agostino Ruscito (2014). No implementation comparison performed. |
| ciplink | Design reference | Architecture notes explicitly identify it as a reference, not a dependency. Reviewed license at [ff53dcf](https://github.com/rowanrama/ciplink/blob/ff53dcf6c921ea64f9a5ba16f99387f2710a83b5/LICENSE): MIT, Rowan Ramamurthy (2026), Ian Ottoway (2020), Agostino Ruscito (2014). No implementation comparison performed. |
| Python issue reports | Runtime behavior references | Architecture citations explain exception delivery risks; no copied issue text or code identified by the marker screen |

These classifications are supported by the current source and documentation, not a reconstruction of the development chronology. The original revisions or access dates are unknown where not recorded; do not substitute review revisions for historical ones.

### Fixture and example disposition

- Protocol tests contain manually constructed fixed synthetic frames and independent synthetic response builders, rather than external capture files. Some request defaults necessarily match public wire-format observations.
- Session, transport, polling and write tests exercise scripted loopback endpoints. Benchmarks use synthetic loopback data; hardware acceptance is a separate opt-in read-only utility.
- PME import tests generate fictional variable records in temporary CSV and XML files. The format and field names model a vendor export schema; no real AllVars export is tracked. This screen cannot establish the origin of every example value or schema observation.
- Documentation examples use generic tags, addresses and local example endpoints. No actual hardware compatibility report is bundled. Synthetic tests are not physical interoperability evidence.

No additional third-party implementation notice is indicated by the reviewed material. Keep the project's single MIT license and research acknowledgments, consistent with the maintainer's confirmation below that no copyrightable upstream implementation or unauthorized data was incorporated. If that confirmation identifies an exception, document the exact material and obtain permission, include required notices or remove it before release.

## Maintainer provenance attestation (2026-12-16)

Jesse Bolognini confirmed, to the best of his knowledge, that third-party projects were used as research and architecture references, not as sources of copied or adapted copyrightable implementation code, and that no unauthorized customer data, proprietary vendor code, actual PLC exports or packet captures were incorporated into the distributed project. No exceptions were reported. This confirmation supplements the technical review and is not a legal opinion. Historical access dates and revisions remain unknown where not recorded.

## Before publication

- [x] Confirm copyright ownership and independent publication rights with the maintainer.
- [x] Replace the copyright placeholder in LICENSE.
- [x] Record review revisions, source locations, licenses and current-tree reference dispositions. Original historical revisions and access dates are unknown where not recorded.
- [x] Perform current-tree file inventory, text-marker screen and targeted source comparisons; inspect fixture generation and packaging exclusions.
- [x] Obtain maintainer confirmation of research/design-only use and absence of unauthorized incorporated implementation or data; no exceptions reported.
- [ ] Review the full Git history, metadata, source inventory and release artifacts for confidential material and credentials.
- [x] Record maintainer provenance sign-off for the reviewed snapshot; repeat the review for material changes before publication.

Do not treat this checklist, the MIT project metadata or passing tests as legal clearance. This document does not grant permission to redistribute third-party material.
