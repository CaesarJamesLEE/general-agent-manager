# Provenance and third-party notices

## License template

The [project license](LICENSE) uses the supplied MIT + No Capture License
(MITNC-1.1) template, identifier `LicenseRef-MITNC-1.1`. The template attributes
copyright to The Shop (2026). Only the copyright line was filled in for this
project. The upstream template's SHA-256 is
`0949c23956044756098dd944286457dcaceb2d894a81a5b9e5705468c3a9b35b`.

## Orca

[Orca](https://github.com/stablyai/orca) inspired the headless runtime and
session research plan. No Orca code, assets, or dependencies are included.
The recorded [research candidate](https://github.com/stablyai/orca/commit/7b0d64c7ed0de1d69f243df55e1a80e655fe39bb)
has not been checked out or verified here.

Before any fork or reuse, pin and review the source and license at the selected
revision, trace dependencies, check compatibility, and document the specific
files and obligations. Preserve original licenses, copyright, attribution,
and notices with any reused material. The GAM license covers original material
only. See the [baseline evaluation](harness/baseline/report.md).

## Build tools

The container uses the official Python base image. GitHub Actions checks out
the repository and selects Python. These external tools retain their own
licenses. Their source is not vendored here.
