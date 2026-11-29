# Unreleased

## Added

## Fixed
- Vast job preparation no longer fails with "Local PB8 first-candle cache is missing or invalid" on a fresh install without `pb8/caches`; an empty cache is initialized and the exported markets are resolved locally before renting.
