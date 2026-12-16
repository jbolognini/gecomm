# Contributing

gecomm is an experimental, dependency-free Python 3.10+ SRTP library. Contributions are welcome via issues and pull requests.

- Keep runtime code standard-library only and portable across supported Python versions.
- Use a focused branch and explain the behavior change, design rationale and tests.
- Run `python run_tests.py` and `python run_release_check.py` before requesting review.
- For packaging changes, follow [release preparation](docs/releasing.md), including the distribution build audit.
- Add deterministic synthetic regression coverage. Do not require hardware, network access outside loopback or proprietary tools in the standard test suite.
- Preserve single-owner wire exchanges, bounded deadlines/admission, explicit write authorization and uncertain-write outcomes. Never automatically replay uncertain writes.
- Document protocol evidence and unresolved hardware assumptions. Do not represent synthetic tests as physical PLC validation.
- Contribute only material you are entitled to distribute. Identify third-party sources, exact revisions, licenses and any incorporated code or fixtures; see [provenance](docs/provenance.md).
- Never include customer projects, credentials, site identifiers, proprietary files or unapproved captures. Follow [security reporting](SECURITY.md) for vulnerabilities.

Hardware reports should use authorized isolated test equipment and the [hardware testing guide](docs/hardware-testing.md). Read-only testing comes first; writes require explicit authorization and designated harmless test memory.
