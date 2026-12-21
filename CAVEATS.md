# Caveats

Known cases where results can be wrong or misleading. Planned fixes are in [TODO.md](TODO.md).

## Reversals that enter at the open and exit at the close

**Settings:** `buy_on` or `short_on` is `"Open"`, while `sell_on` or `cover_on` is `"Close"`, in a
strategy that goes straight from long to short or back.

**What happens:** an asset holds one position at a time, so the old position is closed before the
new one opens, even though its exit price is that day's close.

- The trade list shows both positions on that day: the new one from the open, the old one until the
  close.
- The money from the old position is available at the open, before it was really sold. The new
  position and entries in other stocks can use it, so some trades may be too big or should have
  been skipped.

**What to do:** use the same timing for entries and exits, for example the next open for all four.

Strategies that only go long or only go short are not affected.
