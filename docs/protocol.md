# GE SRTP protocol research

## Status

Working research notes for an independently
implemented application-level SRTP client.

This document is not an official protocol
specification.

Distinguish public implementation evidence,
synthetic tests and actual hardware observations.

## Public sources

### S1 - Original Python client

https://github.com/TheMadHatt3r/ge-ethernet-SRTP

Author: Collin Matthews.

License: MIT.

Relevant source files:

- lib/GE_SRTP.py
- lib/GE_SRTP_Messages.py

The project reports register-read testing on
Series 90-30 and Series 90-70 hardware.

Its implementation provides evidence for basic
TCP initialization, single-register reads and
short-response interpretation.

### S2 - uGESRTP

https://github.com/kkuba91/uGESRTP

Language: C#.

License: MIT.

Relevant source file:

- uGESRTP.cs

The author reports testing on PACSystems RX3i.

This implementation is a useful additional reference
for typed memory access, discrete addressing and
multiword transfers.

### S3 - ICSNPP GE SRTP

https://github.com/cisagov/icsnpp-ge-srtp

License: BSD-3-Clause.

A network protocol analyzer for Zeek.

Useful for checking field meanings, message
classification and packet structure.

A passive analyzer is not necessarily evidence
that a particular request can be generated and
accepted by every controller.

### S4 - Published research

George Denton, Filip Karpisek, Frank Breitinger
and Ibrahim Baggili.

Leveraging the SRTP protocol for over-the-network
memory acquisition of a GE Fanuc Series 90-30.

Digital Investigation, 2017.

https://doi.org/10.1016/j.diin.2017.06.005

The article is published under CC BY-NC-ND 4.0.
Use protocol facts as research evidence; do not
redistribute or adapt the article's expressive
content without applicable permission.
Detailed field interpretations require review
against the full publication.

### S5 - jGESRTP

https://github.com/Campajroska/jGESRTP

Additional implementation to investigate.

License and individual source revisions must be
verified before any source incorporation.

## Evidence levels

Each protocol finding should be classified as:

- PUBLIC: supported by a named public source.
- CORROBORATED: supported by multiple public sources.
- SYNTHETIC: verified using independent test fixtures.
- HARDWARE: reproduced on identified physical hardware.
- INFERRED: plausible but not independently established.
- UNKNOWN: insufficient evidence.

A successful synthetic test is not hardware evidence.

## Initial protocol observations

| Finding | Evidence |
|---------|----------|
| TCP port 18245 | S1, S3 |
| Initial session exchange | S1, S2 |
| Fixed 56-byte base message | S1, S3 |
| Request/reply correlation fields | S1, S3 |
| Additional payload length field | S1, S3 |
| Zero-based memory offsets | S1, S3 |
| Distinct word and discrete memory selectors | S1 |
| Short memory response status fields | S1 |
| Multiword numeric access | S2 |
| Longer memory transfers | S2, S3 |

These observations are a starting point, not a
complete wire specification.

## Short reference-memory wire profile

This initial profile is based on publicly
available implementations and protocol analysis.

Additional source locations:

https://github.com/TheMadHatt3r/ge-ethernet-SRTP/blob/280a03c5ac7a4f4f5489a1e539adcb22558c40a9/lib/GE_SRTP_Messages.py

https://github.com/kkuba91/uGESRTP/blob/main/uGESRTP.cs

https://github.com/cisagov/icsnpp-ge-srtp/blob/main/analyzer/ge_srtp.spicy

https://github.com/cisagov/icsnpp-ge-srtp/blob/main/analyzer/ge_srtp_enums.spicy

These sources describe observed protocol behavior,
not an official universal hardware specification.

### Base framing

| Offset | Width | Interpretation |
|--------|-------|----------------|
| 0 | 1 | Message direction/type |
| 2 | 1 | Primary sequence number |
| 4 | 2 | Additional payload length |
| 30 | 1 | Secondary request sequence |
| 31 | 1 | Mailbox message type |

The base header occupies 56 bytes.

The additional payload length is interpreted
as an unsigned little-endian 16-bit value.

The total frame length is therefore:

    56 + additional_payload_length

This does not depend on TCP segment boundaries.

The initial client uses an 8-bit sequence number,
consistent with the published CISA parser.

Reserved fields are not interpreted as an
extension of the sequence number.

The secondary response sequence field is not
assumed to match the request.

### Initialization

Send 56 zero bytes.

The expected reply begins with 0x01.

Initialization-specific reserved bytes remain
uninterpreted.

### Short memory requests

| Offset | Width | Interpretation |
|--------|-------|----------------|
| 31 | 1 | Short mailbox, 0xC0 |
| 36 | 4 | Conventional destination mailbox |
| 40 | 1 | Packet number |
| 41 | 1 | Total packet count |
| 42 | 1 | Reference-memory read, 0x04 |
| 43 | 1 | Memory selector |
| 44 | 2 | Zero-based memory offset |
| 46 | 2 | Selector-specific transfer count |

For word-oriented memory, the transfer count is
a count of physical 16-bit registers.

The codec supports contiguous reads of up to
512 words under its initial local safety ceiling.

The eventual controller profile and request
planner may impose smaller operational limits.

### Short memory responses

| Offset | Width | Interpretation |
|--------|-------|----------------|
| 31 | 1 | Mailbox acknowledgment/error |
| 40 | 1 | Packet number |
| 41 | 1 | Total packet count |
| 42 | 1 | Major service status |
| 43 | 1 | Minor service status |
| 44 | 6 | Inline response data capacity |
| 50 | 6 | Controller diagnostic information |

Mailbox values:

- 0xD4: short acknowledgment.
- 0xD1: error response.
- 0x94: acknowledgment with additional payload.

The short decoder uses the requested transfer
size to determine how many inline bytes are data.

It must not mistake unused inline bytes or
diagnostic information for requested memory.

Nonzero service status is an operation failure.

Unknown mailbox formats, incomplete frames and
unexpected sequence numbers are protocol failures.

### Extended memory responses

The conventional read request remains 56 bytes
even when a larger response is expected.

For responses that carry additional memory data:

- Mailbox type is 0x94.
- The additional payload length is in bytes 4-5.
- Memory data begins at offset 56.
- The exact payload size must match the requested
  physical memory transfer.

The current decoder provisionally interprets
packet counters and service status using the
common acknowledgment fields described by the
CISA parser.

This interpretation requires hardware validation.
Do not silently accept alternate extended
header layouts.

The client must acquire the full response before
issuing another request on that connection.

The additional data is not a second application
request, even when delivered in another TCP segment.

Public corroborating evidence:

https://github.com/kkuba91/uGESRTP

https://github.com/Campajroska/jGESRTP

https://github.com/cisagov/icsnpp-ge-srtp

The Java implementation describes extended register
reads on multiple GE controller families.

Its sequence-field usage differs from the initial
gecomm profile. Track this as an interoperability
question rather than changing sequence conventions
automatically.

### Aligned discrete-memory reads

Discrete public references use one-based bit
addresses.

The provisional byte-oriented acquisition profile
uses:

    offset = (start - 1) // 8

    shift = (start - 1) % 8

    wire_count = (shift + count + 7) // 8

Here count is the requested number of Boolean
values and wire_count is the number of bytes
required to acquire the complete range.

For example, I7 through I16 requires two bytes
beginning at byte offset zero.

After acquisition, remove unrequested leading
and trailing bits.

The normalized payload starts at bit zero and
uses least-significant-bit-first packing.

This normalization occurs locally.

Native unaligned bit-selector reads and writes
remain deferred pending independent validation.

The byte-offset convention is based on public
implementations and conventional packed memory
addressing. Some published implementations use
inconsistent boundary calculations.

Test I1, I8, I9, I16 and I17 explicitly during
hardware acceptance.

A byte-oriented read may acquire neighboring
bits outside the logical requested range.
Known controller memory bounds must therefore
be enforced by the eventual request planner.
### Short register writes

The initial offline write codec supports one
or two physical R memory words.

Public implementation evidence:

https://github.com/kkuba91/uGESRTP/blob/main/uGESRTP.cs

General acknowledgment structure:

https://github.com/cisagov/icsnpp-ge-srtp/blob/main/analyzer/ge_srtp.spicy

The public uGESRTP implementation describes
short writes for 16-bit and 32-bit values.

The reference-memory write service is 0x07.

The initial implementation uses the conventional
short request header with inline write data.

The physical word count must agree exactly with
the encoded payload length.

Application values are encoded before construction
of the immutable physical write descriptor.

The initial descriptor permits R memory only.

This restriction is a local implementation
policy, not an SRTP capability statement.

The short acknowledgment decoder provisionally
uses the common response fields:

- Response message type.
- Primary sequence correlation.
- Short acknowledgment or error mailbox.
- Single-packet response indicators.
- Major and minor service status.

The published common acknowledgment layout is
not independent proof of every controller's
write acknowledgment behavior.

Hardware validation is still required.

A valid acknowledgment is distinct from
independent readback verification.

The acknowledgment data field is not interpreted
as an echo of the written memory value.

Malformed or missing acknowledgments cannot
establish that a transmitted write failed.

The session execution layer must distinguish
explicit rejection from uncertain completion.

The initial codec does not implement:

- Extended block writes.
- Native Boolean writes.
- Implicit byte read-modify-write.
- Controller privilege changes.
- Controller operating-mode changes.

All initial write-codec fixtures are synthetic.
No write is transmitted by the codec tests.
### Native marker-bit write profile

Public protocol evidence:

https://cscapehelp.hornerautomation.com/Content/HW_Config/ETN-SRTP.htm

https://github.com/kkuba91/uGESRTP/blob/main/uGESRTP.cs

The native M-memory bit selector is distinct
from the M-memory byte selector.

The initial native write implementation uses
one bit per short physical request.

The write descriptor uses a one-based bit
address, limited by the 16-bit wire offset.

Byte-addressed reads can cover a larger
theoretical discrete address range.

This distinction must not be hidden by the
public addressing model.

Native bit-write encoding and normalized
application BOOL encoding are different.

Verification uses an independent byte-oriented
read followed by extraction of the requested bit.

Neighboring bits are neither rewritten nor
included in the verification comparison.

The initial profile permits M memory only.

No byte-level read-modify-write fallback is
implemented.

All included tests use synthetic fixtures and
independent loopback endpoints.

Physical-controller behavior and preservation
of neighboring bits still require hardware
validation.

### Extended register-write research

Public implementation evidence:

https://github.com/Campajroska/jGESRTP

The project documents register-array writes
using a long request header and appended
memory payload.

Its initialization sequence and some header
field conventions differ from the existing
short-request implementation.

Additional corroboration is required before
selecting the extended-write header profile.

Do not interpret TCP send boundaries as
application protocol message boundaries.

Do not enable extended writes merely because
extended read responses are implemented.

Extended writes remain unsupported.
### Published selector inventory

| Area | Word selector | Byte selector | Bit selector |
|------|---------------|---------------|--------------|
| R | 0x08 | - | - |
| AI | 0x0A | - | - |
| AQ | 0x0C | - | - |
| I | - | 0x10 | 0x46 |
| Q | - | 0x12 | 0x48 |
| T | - | 0x14 | 0x4A |
| M | - | 0x16 | 0x4C |
| SA | - | 0x18 | 0x4E |
| SB | - | 0x1A | 0x50 |
| SC | - | 0x1C | 0x52 |
| S | - | 0x1E | 0x54 |
| G | - | 0x38 | 0x56 |

This inventory follows the published CISA
selector enumeration.

Word selectors also agree with the original
Python client and uGESRTP.

Some system-memory byte selector definitions
differ in uGESRTP.

Treat the discrete inventory as public-source
evidence, not a hardware-validated capability list.

### Unresolved behavior

The following require further research:

- Hardware validation of extended acknowledgment fields.
- Extended request field placement.
- Multipart response handling.
- Hardware validation of discrete byte offset conventions.
- Unaligned bit transfer representation.
- Controller-specific maximum transfer sizes.
- Controller-specific sequence behavior.

A 1024-byte initial framing safety limit is a
local implementation choice, not a statement
of universal SRTP hardware capacity.

The codec rejects unsupported response formats,
incorrect payload lengths and unrecognized
multipart responses explicitly.

### Fixture provenance

Initial tests use independently authored synthetic
frames based on publicly documented field layouts.

They are not captured hardware packets.

They establish encoding and decoding consistency,
not physical controller compatibility.

No proprietary source code or customer PLC data
is required by these tests.
## Public addressing model

gecomm exposes one-based PLC reference addresses.

Word areas use 16-bit native register units.

Discrete areas use individual bit units.

Wire-level offsets, selector-specific counts and
byte order will be handled by the protocol layer.

A physical reference does not by itself establish
the data type assigned by a PLC application.

The default interpretation is therefore:

- Word memory: unsigned raw WORD.
- Discrete memory: BOOL.

Signed and multiword numeric interpretations require
an explicit data type or a trusted local symbol map.

## Research priorities

Before implementing the network client:

1. Review initial session request and reply behavior.
2. Establish request/reply sequence field widths.
3. Confirm short response boundaries and status fields.
4. Establish word-selector transfer count semantics.
5. Define the behavior of extended response lengths.
6. Investigate discrete byte and bit selector offsets.
7. Compare unaligned Boolean transfer interpretations.
8. Establish configurable maximum transfer limits.
9. Record independent request and response fixtures.
10. Document unresolved hardware-specific behavior.

Before enabling writes:

- Confirm acknowledgment interpretation.
- Confirm write count and payload semantics.
- Confirm discrete writes preserve neighboring bits.
- Distinguish rejected writes from uncertain completion.
- Validate against designated test memory.

## Compatibility rules

Do not silently change addressing conventions when
a request fails.

Do not assume an undocumented response field is zero.

Do not assume all controller families share the
same maximum reference capacities or transfer sizes.

Do not infer universal hardware compatibility from
successful communication with a test endpoint.

## Provenance

The sources listed here are research references.

The current-tree technical review and its limitations
are recorded in [source provenance](provenance.md).
The references inform protocol facts and design;
any actual implementation incorporation requires
separate permission and attribution review.

Record the source revision and applicable license
before incorporating third-party code or fixtures.

Public test fixtures must be synthetic, explicitly
licensed or obtained with authorization for release.
