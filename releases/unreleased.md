# Unreleased

## Added

## Fixed
## Diagnostics

- Investigated the four global VPSMonitor alerts displayed on manibot02: three instance CPU threshold breaches and one instance swap threshold breach on monitored hosts. The separate per-bot daily error counter is not the global active-alert count. No runtime changes were made.
- Investigated CPU usage of the three alerted PB8 instances using read-only process samples, selected configuration fields and logs: CPU percentages represent one logical core; `hl_manicpt` monitors a 33-coin approved universe, while the two HYPE instances are configured for one coin. Frequent HSL stale/current transitions were observed for `hl_HYPErQuantum5`; the exact CPU hotspot remains unprofiled. No bot, configuration or host changes were made.
