# Live Checklist

Before switching to `DRY_RUN=false`:

## Pre-flight

- [ ] Account API healthy (`/fapi/v2/account`, `/fapi/v2/positionRisk`)
- [ ] DNS/API stability acceptable (low timeout/error rate over 24h)
- [ ] TP/SL order lifecycle tested with minimal position size
- [ ] ADJUST_SL live cancel/replace verified (breakeven + trailing)
- [ ] Position reconciliation alert path verified
- [ ] Latency dashboard healthy (p95 decision+exec under 500ms)
- [ ] Daily loss limit tested (triggers at configured %)
- [ ] Telegram alerts working for opens, closes, and digest
- [ ] File rotation confirmed working (no unbounded growth)

## Switch

```bash
# in .env
DRY_RUN=false
ASTERDEX_ENV=live

systemctl --user restart asterdex-dryrun.service
journalctl --user -u asterdex-dryrun.service -f
```

## Post-switch monitoring

- [ ] First trade executes with correct leverage and SL/TP orders
- [ ] Position appears in exchange UI
- [ ] Close (TP or SL) triggers correctly
- [ ] PnL matches between bot log and exchange
- [ ] Funding payments logged
- [ ] No duplicate positions (single-instance lock working)

## Emergency

```bash
# Stop bot immediately
systemctl --user stop asterdex-dryrun.service

# Close all positions manually
# (use exchange UI or API)
```
