// THE LEAGUE'S SAVES: the league as it was every day, at the end of every
// season, and in the moment before a commissioner took it back to one of them.
//
// Each is a full copy (league.ts packCopy) in the server's own storage, which
// no device gets to. What there is of them, and who rewound the league when,
// is in the room for everybody to see. Nothing a device can ask for deletes
// one: a daily one goes by itself after a month, and the others stay.
//
// A REWIND is a change of the league like any other: what differs between the
// league now and the save, as its next versions (league.ts goBackTo). So every
// device follows it as it follows a sim, and it is undone by a rewind to the
// moment before it.

import type { OnlineSave, OnlineSaves } from "../src/common/onlineLeague.ts";

export const DAY_MS = 24 * 60 * 60_000;
const DAILY_KEPT_MS = 30 * DAY_MS;
// The most files a day that rewinds make: whoever has got hold of a
// commissioner's link can't fill its owner's storage with them.
export const MOST_REWOUND_A_DAY = 10;
// The saves of a league that has ended go after this long. (Google holds on to
// a wake-up for 30 days at most.)
export const ENDED_KEPT_MS = 28 * DAY_MS;

// With this one in it. (The same league can be saved for two reasons: it's one
// save, kept if either says so.)
export const withSave = (
	{ saves, rewinds }: OnlineSaves,
	save: OnlineSave,
): OnlineSaves => ({
	saves: saves.some(({ id }) => id === save.id)
		? saves.map((there) =>
				there.id === save.id && save.kept ? { ...there, kept: true } : there,
			)
		: [...saves, save],
	rewinds,
});

export const isOldSave = ({ at, kept }: OnlineSave) =>
	!kept && at < Date.now() - DAILY_KEPT_MS;
