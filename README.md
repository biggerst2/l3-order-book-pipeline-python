# l3-order-book-pipeline-python

## What it is

A real-time market-data substrate for CME Nasdaq-100 futures (NQ), written from scratch in Python. It takes a broker's order-by-order (L3) feed, translates it into Databento-style MBO messages, maintains a per-order limit order book, computes one-second order-flow features, and feeds a decision loop with a simple fill model and a safety brake. The design goal was determinism: the same raw capture must produce bit-identical book states and features whether it is replayed in batch or streamed, and whatever chunk boundary the stream is cut at.

I built it in May 2026 as "phase 0" of a rebuild, after finding that an older batch feature pipeline read future book state (see the companion repository `lightgbm-order-flow-direction-with-controls`).

## Architecture

The package is `v5/` (about 14,000 lines of Python, of which about 6,200 are tests).

- `parser/`: `envelope.py` walks a length-prefixed capture stream (session headers, records, mid-stream restarts); `proto_dispatch.py` maps template ids to the broker's protocol-buffer classes and normalises them into an intermediate message (`V5IRMsg`). Unknown template ids become telemetry records instead of being dropped.
- `sequencer/`: `atomic_batcher.py` groups messages that belong to one exchange event, `intra_seq.py` gives a deterministic intra-timestamp order, `timestamp_norm.py` puts everything on the matching-engine clock.
- `translator/`: `rithmic_to_dbn.py` turns depth-by-order updates into add / cancel / modify / fill / trade messages in Databento MBO semantics; `snapshot_reconciler.py` reconciles a book snapshot with the incremental stream; `trade_correlator.py` pairs trades with the resting orders they filled; `blackout.py` marks windows where the book is crossed or unreliable.
- `book/`: `l3_book.py` is a per-order book with `SortedDict` price levels (O(log N) add and delete, cached best bid and ask); `invariants.py` checks book health (no cross, sizes consistent with orders); `bbo_ring.py` keeps a ring buffer of top-of-book snapshots for as-of lookups.
- `features/`: `ofi.py` is a six-term order-flow-imbalance decomposition (arrivals, cancels and fills on each side kept separate, modifies deliberately excluded) that fixed a bug in my earlier pipeline where cancels and fills were mixed; `pipeline.py` builds one-second bars with OHLC, buy and sell volume, book snapshot and OFI; `frame.py` is the immutable feature frame.
- `exec/`: `fill_model.py` (touch plus linear impact, 1 ms routing latency), `router_core.py` (entry, exit, flip, cooldown, minimum hold, warm-up and maximum signal age rules), `decision_poll.py` (100 ms decision loop), `time_sync.py`.
- `daemon/`: orchestrator, reconnect state machine, safety brake (daily loss, position count, order rate, crossed-book rate, NaN-feature rate; fails closed), state snapshots, telemetry with file rotation, a stub bridge to the execution platform, and a LightGBM scorer adapter. The live WebSocket side (`daemon/main.py`) is a scaffold only.
- `validate/`: a replay harness (batch and streaming mode), a determinism gate that replays the same capture at three different chunk alignments and requires identical output, and three tiers of comparison against the vendor's own MBO data (event counts, book state, features).

There is no learned model in this repository. The scorer adapter loads a LightGBM model file that is not included.

## What I ran and what happened

- The test suite has 76 test modules plus shared helpers. At the time I closed phase 0 (git, 2026-05-17) my project log records 347 tests passing. I have not re-run them for this release.
- The substrate itself did what it was built for. The model it was meant to serve did not survive: the direction model trained on the old batch pipeline turned out to depend on look-ahead in that pipeline and was dropped. So this repository is an engineering artefact, not part of a working trading system.

## Repository layout

```
v5/
  parser/  sequencer/  translator/  book/  features/  exec/  daemon/  validate/
  tests/        76 test modules, conftest.py, helpers
```

## How to run

```
pip install -r requirements.txt
python -m pytest v5/tests -q          # run from the repository root
```

What is needed and not included:

- The broker's protocol-buffer modules (`*_pb2.py`). They come with the broker's API SDK, which is licensed by the vendor and not redistributable. The code expects them under `rithmic_api/0.89.0.0/samples/samples.py/` relative to the repository root (the folder name is the one the SDK uses). Without them `v5.parser` cannot be imported, and every test that imports the parser, translator, sequencer or replay harness fails at collection (28 of the 76 modules import them directly).
- Raw feed captures (`live_shadow/raw/...pb.zst`) and the vendor's MBO files (`.dbn.zst`). These are licensed market data and must be obtained from the data vendor. Tests that need them are marked `skipif` and skip when the file is absent.
- The LightGBM model directory used by two adapter tests. Those tests skip when it is missing.

All the other tests build synthetic messages in code and need no data.

## Limitations

- The live connection is a scaffold; nothing here has traded.
- The fill model's impact constant (50 contracts per tick) was a placeholder to be calibrated on live data, which never happened.
- The translator is written for one broker's depth-by-order message layout; another feed needs a new translator.
- Comments refer to an internal specification (`reports/v5_spec_v2_1.md`) that is not part of this repository.
- Paths to data are relative to the repository root, so tests are meant to be run from there.
