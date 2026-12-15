# TV4 Storage Report Contributions

## December 15

`progress_2026-12-15.tex` is a ready-to-paste short status note for team
coordination. It is not the final speed-layer chapter and does not claim
completed scoring or benchmarks. The explicit December 15 three-page progress
submission belongs to Web Mining; TV1 can use this separate Storage note if useful.

Build a standalone preview:

```bash
mkdir -p data/handoffs/2026-12-15
tectonic --outdir data/handoffs/2026-12-15 \
  report/tv4/storage_progress_2026-12-15.tex
```

Paste only the fragment into an existing Murfy/LaTeX report, not the wrapper's
preamble or `document` environment. Current evidence is in
`docs/SPEED_FOUNDATION.md`; messages and recipients are in
`docs/handoffs/2026-12-15_tv4_storage.md`.

## Final Report, December 23-24

TV1 prepares the shared LaTeX skeleton around December 21. TV4 writes:

- **Chapter 4, speed layer:** event contract/clock, token state and event-time
  timers, all four checkpoints, state cleanup, reputation refresh, shared
  feature/model application, deterministic document IDs, checkpoints and retries.
- **Chapter 6, streaming experiments:** same-day batch/stream score parity,
  replay at 1x/10x/60x and the saturation point, p50/p95 checkpoint latency,
  consumer lag, machine/runtime details and limits.

Finish the contribution by the evening of December 24 for TV1's December 25
submission. Add only results actually measured; the G1 smoke proves none of the
later accuracy, parity or scale claims.
