# Accessible Document Pipeline

Blank 0-1 baseline for converting legal documents into structured, screen-reader-friendly artifacts while redacting sensitive fields. There is no solution code.

## Source material

`materials/document-jobs.json` defines stable document/page IDs, fake converter outcomes, redaction versions, expected artifact manifests, and worker-lease cases.

## Required delivery contract

- Python 3.12, FastAPI, and SQLite. Automated tests must not use the network or a system OCR binary.
- Domain code depends on converter, OCR, and storage ports rather than FastAPI or supplier SDKs.
- Native verification: `python -m pytest` and `uvicorn app.main:app`.
- Document setup, API flow, worker execution, recovery, cancellation, and data-minimization behavior.

Docker is not part of acceptance.

