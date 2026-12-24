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

import { PHASE } from "../src/common/constants.ts";
import type { OnlineSave, OnlineSaves } from "../src/common/onlineLeague.ts";
import { bySport } from "../src/common/sportFunctions.ts";
import type { PlayoffSeries } from "../src/common/types.ts";
import { season } from "../src/worker/core/index.ts";
import { idb } from "../src/worker/db/index.ts";
import { g } from "../src/worker/util/index.ts";
import { phaseTextOf } from "../src/worker/util/updatePhase.ts";

export const DAY_MS = 24 * 60 * 60_000;
const DAILY_KEPT_MS = 30 * DAY_MS;
// The most files a day that rewinds make: whoever has got hold of a
// commissioner's link can't fill its owner's storage with them.
export const MOST_REWOUND_A_DAY = 10;
// The saves of a league that has ended go after this long. (Google holds on to
// a wake-up for 30 days at most.)
export const ENDED_KEPT_MS = 28 * DAY_MS;

const playoffRound = ({ currentRound }: PlayoffSeries) =>
	currentRound === -1 ? "play-in" : `round ${currentRound + 1}`;

// Where in its season the league is.
export const stageText = async () => {
	const phase = g.get("phase");
	let more: string | undefined;
	if (phase === PHASE.REGULAR_SEASON || phase === PHASE.AFTER_TRADE_DEADLINE) {
		const next = (await season.getSchedule())[0];
		more =
			next && `${bySport({ football: "week", default: "day" })} ${next.day}`;
	} else if (phase === PHASE.PLAYOFFS) {
		const series = await idb.cache.playoffSeries.get(g.get("season"));
		more = series && playoffRound(series);
	} else if (phase === PHASE.FREE_AGENCY) {
		const days = g.get("daysLeft");
		more = `${days} ${days === 1 ? "day" : "days"} left`;
	}
	return more === undefined
		? phaseTextOf(phase)
		: `${phaseTextOf(phase)}, ${more}`;
};

// The season whose end this is after, if it's after one.
export const seasonOver = () =>
	g.get("phase") > PHASE.PLAYOFFS ? g.get("season") : undefined;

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
