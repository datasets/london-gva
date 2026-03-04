# Update Script Maintenance Report

Date: 2026-03-04

- Re-ran `london-gva.py` to verify the pipeline still executes and reproduces current published output.
- Fixed Python string comparison warning in `filter_gva` (`!=` instead of identity comparison).
- Added first GitHub Actions automation workflow at `.github/workflows/actions.yml` with:
  - monthly schedule,
  - manual `workflow_dispatch`,
  - `contents: write` permissions,
  - commit-if-changed behavior for `data/gva.csv` and `datapackage.json`.
- Current upstream London Datastore source remains capped at 1997-2014 in NUTS geography; a substantive freshness upgrade requires migration to newer ONS ITL-based releases.
