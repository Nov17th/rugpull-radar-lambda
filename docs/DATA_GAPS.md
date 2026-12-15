# Data gaps in the history and how they are handled

Dataset: `Slinky21/Pumpfun_v2_dataset`, tables `create`, `trade` and `graduate`, checked on 14 Dec 2026
over 8 Aug - 8 Oct 2026. All times are UTC. The batch layer recomputes the gap table from the raw zone
(`GAPS` in `common/config.py`); this page records what the check found and the rules that follow from it.

## Coverage

| Table | From | To |
|---|---|---|
| create | 8 Aug 21:15 | 8 Oct 03:30 |
| graduate | 8 Aug 21:16 | 8 Oct 03:29 |
| trade | 8 Aug 21:15 | 8 Oct 03:30 |

History is usable from 9 Aug. Tokens created after 03:30 on 7 Oct do not have 24 h of trades and are excluded.

## Gaps

For each table, a gap is the time between two consecutive distinct timestamps that lasts at least:
create 10 min (normally about 17 new tokens per minute), trade 5 min (normally thousands of trades per
minute), graduate 1 h (normally about 15 per hour). Trade gaps are computed on the trades kept for labels
(tokens in the create table, first 24 h), so a check on the full raw trade table can find slightly
different gaps. Only trade gaps change labels and `exclude`; graduate gaps are reported only.

| Missing period | Table | Effect |
|---|---|---|
| 12 Aug 03:48 - 04:35 | create, trade | small |
| 25 Aug (5 min), 26 Aug 02:21 - 02:59 | trade | first 24 h of some tokens of 24-26 Aug |
| 28 Aug 22:02 - 23:37 | create, trade, graduate | tokens of 27 Aug 22h - 28 Aug 23h |
| 2 Sep 21:48 - 3 Sep 14:56 (17 h) | create | tokens created then are missing (their trades remain) |
| 5 Sep 03:24 - 16:10 (13 h), plus many 5-29 min gaps | trade | tokens of 4 Sep 03h - 5 Sep 16h lack trades |
| 6-7 Sep: about 30 gaps of 5-150 min | create, trade | scattered missing tokens and trades |
| 6 Sep 11:45 - 7 Sep 16:28 (29 h); 8 Sep 04:10 - 10:58 (7 h) | graduate | graduations then have no `graduated_ts` and would be labelled as not surviving |
| 18 Sep 01h - 17h, scattered (about 25% of new tokens) | create | no continuous gap, so the 10 min threshold misses it; seen in hourly counts |
| 19 Sep 18:44 - 23:55 (4 parts, about 2 h); 20 Sep 02:40 - 07:51 (2 parts) | create, trade, graduate | cannot be filled, since trades are missing too |
| 3 Oct 02:53 - 03:27 and three 6-9 min gaps | create, trade | small |

Scattered create loss shows up as many graduations without a create on the same day: normally 20-70 a day,
only 3 Sep (683) and 18 Sep (195) stand out. Low hourly create counts on other days (e.g. 22-23 Aug) are a
quiet market, not missing data.

## Things that look wrong but are not

- `is_buy` is null for 48% of trades: all of them have `ix_name = 'sell'`, so a null is a sell.
- `tx_index` is null for 152,954 trades (0.08%): the trade order puts them last.
- 11 files store `tx_index` as int64 instead of int32; the cleaning job has to read both.
- No token trades on the bonding curve more than 60 s after graduation.

## Measurements behind the rules

**How many labels does a trade gap flip?** On 125,849 train tokens without gaps, trades in a random window
of L minutes inside hours 1-24 were removed and the label recomputed. Labels 0 never flip, since missing
trades only lower the late-trade count. Share of labels 1 that flip: 0.14% (5 min), 0.34% (10),
0.70% (30), 1.49% (60), 2.86% (120).

**Survival floor.** Among surviving tokens that did not graduate, the 24 h peak of the curve has a clear
gap: the lowest 5% are below 0.02 SOL, while the 10th percentile is already 1.2 SOL. The floor of 0.1 SOL
removes 3.3% of the positive labels in the development test set.

**Inferring graduation from trades.** On days without graduate gaps, the first trade reaching 84.9 SOL
matches `graduated_ts` to the second. This does not work for mayhem tokens, which graduate with a low
curve. The rule is not needed for the chosen split.

## Rules

Gap columns per token:

- `gap1h_min`: minutes of trade gaps overlapping [creation, creation + 1 h];
- `gaplate_min`: minutes of trade gaps overlapping [creation + 1 h, creation + 24 h];
- `histgap_h`: hours of create gaps in the 5 days before creation (reporting only).

A token is excluded when `gap1h_min > 0` (hour 1 decides the drain label and every feature) or
`gaplate_min >= 60`. A 30 min threshold would exclude 28% of the development test tokens (gaps of
25-26 Aug); 60 min excludes 6.2% (final test: 3.3%). 30 and 120 min are kept as sensitivity runs.
Daily charts shade the gaps, and days with gaps are not used for conclusions.

## Split

The development split (15-27 Aug) and the final test (21 Sep - 6 Oct) avoid the graduate gaps of 6-8 Sep,
so graduation times do not need filling; the 28 Aug graduate gap coincides with a 95 min trade gap. Purging
follows López de Prado (*Advances in Financial Machine Learning*, ch. 7) and drops tokens by creation time.
The history of 21-25 Sep includes the 18-20 Sep gaps; results without 21-24 Sep are reported as a check.

## Open question

3,325 graduated tokens over the whole period have a curve peak of 0 in their trades; the cause is not yet
known. In the development test set, 187 mayhem tokens that graduated within 24 h are in this group; the
mayhem share over the whole period has not been counted. For these tokens `open_t` turns off only at
graduation. A check on the raw trade table (`ix_name`, virtual reserves, mayhem flag) is planned.

## Distribution shift (not an error)

The share of new creators and of mayhem tokens rises in September, so results are also reported per week,
and the MCC threshold chosen on validation may shift.
