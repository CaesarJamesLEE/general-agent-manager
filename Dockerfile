FROM python:3.12.12-slim-bookworm

WORKDIR /workspace
COPY --chown=65532:65532 AGENTS.md README.md LICENSE THIRD_PARTY_NOTICES.md Dockerfile .dockerignore .gitignore .gitattributes ./
COPY --chown=65532:65532 .github/workflows/ci.yml .github/workflows/ci.yml
COPY --chown=65532:65532 harness/ harness/

USER 65532:65532
ENTRYPOINT ["python", "-I", "-B", "harness/scripts/validate.py"]
