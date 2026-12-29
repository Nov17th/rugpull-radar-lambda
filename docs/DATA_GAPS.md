# Data gaps in the history

This page lists the gaps found in the tables `create`, `trade` and `graduate` of `Slinky21/Pumpfun_v2_dataset`
(checked on 14 Dec 2026) and the measurements behind the exclusion rules. The definition of a gap, the gap
columns and the rules are in `docs/CONVENTIONS.md`. All times are UTC.

The three tables run from 8 Aug 21:15 to 8 Oct 03:30. Tokens created after 03:30 on 7 Oct do not have 24 h of
trades and are excluded.

## Gaps

Normal activity is about 17 new tokens per minute, thousands of trades per minute and 15 graduations per hour.

| Missing period | Table | Effect |
|---|---|---|
| 12 Aug 03:48 - 04:35 | create, trade | small |
| 25 Aug (5 min), 26 Aug 02:21 - 02:59 | trade | first 24 h of some tokens of 24-26 Aug |
| 28 Aug 22:02 - 23:37 | create, trade, graduate | tokens of 27 Aug 22h - 28 Aug 23h |
| 2 Sep 21:48 - 3 Sep 14:56 (17 h) | create | tokens created then are missing (their trades remain) |
| 5 Sep 03:24 - 16:10 (13 h), plus many 5-29 min gaps | trade | tokens of 4 Sep 03h - 5 Sep 16h lack trades |
| 6-7 Sep: about 30 gaps of 5-150 min | create, trade | scattered missing tokens and trades |
| 6 Sep 11:45 - 7 Sep 16:28 (29 h); 8 Sep 04:10 - 10:58 (7 h) | graduate | graduations have no `graduated_ts` and would be labelled as not surviving |
| 18 Sep 01h - 17h, scattered (about 25% of new tokens) | create | below the 10 min threshold, only visible in hourly counts |
| 19 Sep 18:44 - 23:55 (4 parts, about 2 h); 20 Sep 02:40 - 07:51 (2 parts) | create, trade, graduate | graduations cannot be inferred, since trades are missing too |
| 3 Oct 02:53 - 03:27 and three 6-9 min gaps | create, trade | small |

Scattered create loss shows up as graduations without a create on the same day. Normally there are 20-70 of
them a day; only 3 Sep (683) and 18 Sep (195) stand out. Low create counts on other days, such as 22-23 Aug,
come from a quiet market.

The development days (10-27 Aug) and the final test days (21 Sep - 6 Oct) were chosen to avoid the large gaps of
28 Aug - 20 Sep. The creator history of tokens from 21-25 Sep still reaches into the gaps of 18-20 Sep, so the
final results are also reported without 21-24 Sep.

## Excluded tokens

| Rule | Development test | Final test |
|---|---|---|
| Trade gaps (`gap1h_min > 0` or `gaplate_min >= 60`) | 5.2% | 2.1% |
| All rules in `docs/CONVENTIONS.md` | 8.9% | 12.6% |

With a threshold of 30 min for hours 1-24, trade gaps would exclude 27.4% of the development test tokens, because
of the gaps of 25-26 Aug. Daily charts shade the gaps, and days with gaps are not used for conclusions.

## Effect of trade gaps on the label

Trades in a random window inside hours 1-24 were removed from the 149,462 train tokens that are not excluded and
have no gap, and the label was computed again. The table gives the share of the 5,853 surviving tokens whose label
turns into 0, averaged over five random draws. A label 0 never changes, since missing trades only lower the
trade count.

| Window | 5 min | 10 min | 30 min | 60 min | 120 min |
|---|---|---|---|---|---|
| Labels changed | 0.06% | 0.21% | 0.58% | 1.15% | 2.11% |

## Choice of the 0.1 SOL floor

In the development test set, 4,267 tokens did not graduate but meet the trade and wallet conditions of the label.
The 24 h peak of their curve is at most 0.01 SOL for the lowest 3%, 0.32 SOL at the 5th percentile and 2.0 SOL
at the 10th. A floor of 0.1 SOL lies between the first two values. It changes the label of 158 of the 7,022
surviving tokens to 0 (2.3%).

## Properties of the source files

- `is_buy` is null for 48% of the trades. All of them have `ix_name = 'sell'`.
- `tx_index` is null for 152,954 trades (0.08%).
- 11 files store `tx_index` as int64 instead of int32, so the cleaning job has to read both.
- 3,325 graduated tokens have a curve peak of 0. They are priced in another currency than SOL, so the SOL amounts
  and reserves of all their trades are 0. The quote currency rule excludes them.
