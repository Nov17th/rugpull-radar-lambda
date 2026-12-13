# Conventions

These definitions are shared by every job. `common/config.py` holds the matching constants.
Change them only by pull request, updating this file and `common/config.py` together.

| Item | Convention |
|---|---|
| Time | All timestamps and day boundaries are UTC; ranges are `[start, end)`. A token belongs to the day it was created. |
| Label | A token survives if it graduates within 24 h, or if it is not drained in hour 1 and hours 1-24 contain >= 5 trades from >= 3 wallets other than the creator. Drained = at the last trade of hour 1, the bonding curve holds <= 1% of that hour's peak. Tokens that graduate within 5 s are excluded. |
| Timestamps | `rug_ts`: when the token was drained; `graduated_ts`: when it graduated; `outcome_ts`: when the outcome became certain (graduation, drain, or end of the 24 h window). |
| Checkpoints | 0 ("<= 1 s", every trade in the creation second), 30 s, 60 s, 300 s. Checkpoint t uses trades with `offset_s <= t` only. |
| Open tokens | `open_t = 1` when (`graduated_ts` is null or `graduated_ts > created_ts + t`) and (`real_sol_max = 0` or `real_sol_now > 1% real_sol_max`). The batch and speed layers compute it the same way. Never filter on `outcome_ts`, since it uses information after the checkpoint. |
| Evaluation set | Training, MCC threshold selection and evaluation use open tokens only. |
| Split (UTC, by creation time) | History 8-14 Aug (never scored); train 15-31 Aug; validation 1-10 Sep excluding 4-5 Sep; test 14 Sep - 7 Oct. |
| Test set | Nothing runs on 11 Sep - 7 Oct before 22 Dec. Each model runs on test exactly once, after its configuration is frozen on validation. 11-13 Sep were used in the feasibility checks, so they are only reported together with the test period. Replays before 22 Dec use train or validation days only. |
| Metrics | PR-AUC (primary); MCC with the threshold chosen on validation; precision among the 100 highest survival scores per day among open tokens. 95% confidence intervals by block bootstrap over 1-hour blocks. |
| Cleaning | A null `is_buy` means a sell. Source files overlap, so trades are de-duplicated on (mint, wallet, slot, tx_index, side, SOL amount). The trade table has a 12.8 h gap on 5 Sep. |
| Leakage | No feature may use a trade after the checkpoint. Creator and buyer reputation only use outcomes known before the scored token's checkpoint. |
