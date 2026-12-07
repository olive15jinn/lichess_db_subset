# Lichess classical extract

Pulls strong classical games out of the monthly Lichess database dumps
(https://database.lichess.org) on GitHub Actions. Each month runs as its own job on
GitHub's machines, several months at a time. Nothing needs to stay open on your computer.

Lichess game data is public domain (CC0).

## Files

| File | What it is |
|---|---|
| `lichess_extract_011.py` | The extract script. It also runs in Google Colab or on a PC. |
| `.github/workflows/lichess_extract.yml` | Tells GitHub how to run the script, one job per month. |

## Running it

1. Open the **Actions** tab, choose **Lichess extract**, and click **Run workflow**.
2. Enter the months to run:
   - one month: `2026-06`
   - a list: `2026-01,2026-03`
   - a range: `2026-01..2026-06`
3. Leave **days_limit** empty to get whole months. Enter `3` for a quick test that reads only days 1–3.
4. Click the green **Run workflow** button.

Each month takes up to about 4 hours, and all the months run at the same time.
When a month finishes:
- Its **stats** appear on the run's **Summary** page.
- Its **zip** appears under **Artifacts** at the bottom of the run's page. GitHub wraps it in a
  second zip: unzip once to get `classical_<YYYY-MM>.zip`, which holds the `.pgn` and a
  `_stats.txt`.

Artifacts are kept for 90 days, so download them before then.

## Changing the filter

Edit the SETTINGS block at the top of `lichess_extract_011.py`:
1. Open the file on GitHub.
2. Click the pencil icon.
3. Change the values.
4. Click **Commit changes**.

The next run uses the new values. The current defaults are:
- rated games, classical only;
- higher-rated player ≥ 1800 and lower-rated player ≥ 1700;
- no bots;
- no provisional ratings (a rating change of more than 40 points in the game counts as provisional);
- no abandoned, rules-infraction or unterminated games;
- at least 20 half-moves.

## Limits (free GitHub account, public repository)

- Actions minutes are free and unlimited for public repositories.
- Each job (one month) can run for at most 6 hours.
- Up to 20 jobs run at the same time; any extra months wait in a queue.
