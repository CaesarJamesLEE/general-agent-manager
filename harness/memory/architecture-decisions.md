# Decision index

| Decision | Scope | Consequence |
| --- | --- | --- |
| [0001](../specs/decisions/0001-bootstrap.md) | Phase 0 validation | Python 3.11+ and a separate non-root container check |

Add an entry when a reviewed decision changes the contract. Link superseded
decisions and the requirement revision that replaced them.

Revision 2027-01-01.2: [0002](../specs/decisions/0002-dot-manager.md) selects
Dot through the local CLI as preferred General Manager and defers full
external Agent Adapters. The initial bootstrap commit remains historical.

Revision 2027-01-01.3: [0003](../specs/decisions/0003-p0-quality-security.md)
establishes P0 test, security and authorization gates from the first product
change; source and runtime implementation stay disabled during bootstrap.

Revision 2027-01-01.4: [0004](../specs/decisions/0004-runtime-safety.md)
fixes milestone sequencing and defines trusted runtime admission, atomic
dispatch, external outcome reconciliation, watchdog and test boundaries.

Revision 2027-01-02.1 [decision 0005](../specs/decisions/0005-v00-freeze.md)
adds consent, installation, runtime, context and reset requirements. It
preserves the original registers and splits M2 into offline and live steps.
