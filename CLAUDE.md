# High Council Hub

Flask + plain JavaScript app for SMITE 2 council ratings, rankings, match history and item analysis. Layout and local start are in `README.md` (its clone path is out of date), recurring jobs in `docs/processes.md`, tables in `docs/data-model.md`.

## Commands
There is no test suite. Run from this folder:

```bash
node --check static/core.js && node --check static/app.js
.venv/Scripts/python.exe -m py_compile hub/config.py hub/http.py hub/snapshots.py hub/supabase.py
```

- Local runs use port 5000, the same as PokéRanker. **`secrets/app_secrets.toml` points at the live database.**

## Rules
- Before any import, backfill, dedupe or cleanup: back up, run with `--dry-run` where the tool has it, show the result, then ask before the real run.
- `tools/backup_supabase_tables.py` reads pages without a fixed order. Compare its row counts and unique keys with the database before relying on a backup.
- Do not send recap emails without approval.
- Never commit `secrets/`, HAR files or database backups.
- Vercel's filesystem is read-only. Anything that must persist goes to Supabase. JSON files in `data/` are fallbacks, so a page that loads does not prove the database is up: check that `/api/bootstrap` has an empty `errors` list.

## Database security
Another app shares this Supabase project and publishes its public key in browser code. Every table here must keep row-level security on, with no public read policy. This app reaches its data with a private server key. The `playthroughs` table belongs to the other app: leave it alone.

## Deployment
Vercel deploys `master` (not `main`) through `vercel.json`.
