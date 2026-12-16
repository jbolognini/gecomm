# Controller compatibility

gecomm is in pre-alpha development.

No controller family is currently hardware-certified
or independently validated by this project.

| Controller family | Target status |
|-------------------|---------------|
| GE Series 90-30 | Initial target |
| GE Series 90-70 | Initial target |
| GE VersaMax | Future evaluation |
| PACSystems RX3i | Future evaluation |
| PACSystems RX7i | Future evaluation |

The source distribution provides an explicitly
configured read-only acceptance utility:

    python run_hardware_check.py --help

See [hardware acceptance](hardware-testing.md)
for testing procedures and report limitations.

A successful utility run does not independently
identify the endpoint as physical hardware.
For each successful hardware acceptance test,
record:

- Controller family and CPU catalog number.
- Ethernet interface model.
- CPU and Ethernet firmware versions.
- Supported reference areas.
- Verified transfer sizes.
- Verified data types.
- Connection and recovery behavior.
- Read and write results.
- Test date and gecomm version.

Do not publish controller IP addresses, customer
identifiers or proprietary program details.