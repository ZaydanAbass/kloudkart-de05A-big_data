# AI-use log

One row per piece of AI-assisted work: what the assistant did, and what I
kept, fixed or rejected. No credentials or client data are ever pasted into
an assistant.

| Date | Deliverable | What the assistant did | Kept / fixed / rejected | How I checked it |
|---|---|---|---|---|
| 2026-12-14 | Execution plan | Read the brief, learning path and supplied files; drafted a phase plan and a list of suspected data problems from the generator source | Kept as a plan only. The suspected problems are hypotheses until each is proven with counts from the data | Not yet verified against the data (Phase 1) |
| 2026-12-14 | Repo scaffold: `.gitignore`, `config.py`, `spark_session.py`, `run_baseline.sh` | Wrote the files | Kept; line endings of supplied files left unchanged so the compose file can be proven identical | Staged blobs compared with the files on disk by hash; scripts to be run inside the container |
