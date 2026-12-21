// One preview per editor. Merge venue results independently for each trading side.
function editorCoinFilters(shared, bot, endDate, nativeLabel) {
  const generation = (editorCoinFilters.generation || 0) + 1;
  editorCoinFilters.generation = generation;
  const age = side => Number(bot?.[side]?.universe?.minimum_coin_age_days
    ?? bot?.global?.universe?.minimum_coin_age_days ?? shared ?? 0);
  const long = age('long'), short = age('short');
  if (![long, short].every(value => Number.isFinite(value) && value >= 0)) {
    throw new Error('Minimum coin age must be a non-negative number.');
  }
  let query = '&minimum_coin_age_days=' + long;
  if (long !== short) query += '&short_age_days=' + short;
  if ((long || short) && endDate) query += '&end_date=' + encodeURIComponent(endDate);
  const approved = [new Set(), new Set()], ignored = [new Set(), new Set()];
  const unresolved = new Set(), unknown = new Set();
  return {
    query,
    current: () => generation === editorCoinFilters.generation,
    add(data) {
      for (const side of [0, 1]) {
        const suffix = side ? '_short' : '';
        for (const coin of data['approved' + suffix] || data.approved || []) approved[side].add(coin);
        for (const coin of data['ignored' + suffix] || data.ignored || []) ignored[side].add(coin);
      }
      for (const coin of data.unresolved || []) unresolved.add(coin);
      for (const coin of data.age_unknown || []) unknown.add(coin);
    },
    apply(set, approvedPrefix, ignoredPrefix) {
      if (!this.current()) return;
      for (const [index, side] of ['long', 'short'].entries()) {
        for (const coin of approved[index]) ignored[index].delete(coin);
        set(approvedPrefix + side, Array.from(approved[index]).sort());
        set(ignoredPrefix + side, Array.from(ignored[index]).sort());
      }
      const counts = i => approved[i].size + ' approved, ' + ignored[i].size + ' ignored';
      let summary = long === short ? counts(0) : 'Long ' + counts(0) + ', Short ' + counts(1);
      if (unresolved.size) summary += '; ' + unresolved.size + ' unavailable ' + nativeLabel + ' symbols skipped';
      if (unknown.size) summary += '; age unverified for ' + unknown.size + ' symbols on one or more exchanges';
      toast('Filters applied: ' + summary, unresolved.size || unknown.size ? 'info' : 'ok');
    }
  };
}
