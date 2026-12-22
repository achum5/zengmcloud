import { isCollegeGid } from "../../../common/college.ts";
import { PHASE } from "../../../common/constants.ts";
import { isOffDay } from "../../../common/specialGames.ts";
import type { Game } from "../../../common/types.ts";
import { idb } from "../../db/index.ts";
import { g } from "../../util/index.ts";
import { dueThisSeason, type DayCloseDue } from "./dayClose.ts";

// THE DAY WAITING FOR ITS END, if one is (dayClose.ts).
//
// The sim that plays a day's last game either ends the day or keeps it as due.
// But two devices can play a day's last two games at the same moment - a user
// his own, the device in charge of simming one that has just tipped - each
// with the other's still on its schedule, and then neither had the last one.
// So a day no device ended is known from the league itself: its last day with
// a game played has nothing left on the schedule, and was never counted
// (lastDailyCountdownDay).
export const getDayDue = async (): Promise<DayCloseDue | undefined> => {
	const season = g.get("season");
	const due = g.get("dayCloseDue");
	if (dueThisSeason(due, season)) {
		return due;
	}

	const phase = g.get("phase");
	const counted = g.get("lastDailyCountdownDay");
	if (
		// (A league that has never counted a day by its number.)
		counted === undefined ||
		counted.season > season ||
		(phase !== PHASE.REGULAR_SEASON &&
			phase !== PHASE.AFTER_TRADE_DEADLINE &&
			phase !== PHASE.PLAYOFFS)
	) {
		return undefined;
	}

	let last: (Game & { day: number }) | undefined;
	for (const game of await idb.cache.games.getAll()) {
		if (
			game.season === season &&
			game.day !== undefined &&
			(last === undefined || game.day > last.day) &&
			!isCollegeGid(game.gid)
		) {
			last = game as typeof last;
		}
	}
	if (
		last === undefined ||
		(counted.season === season && counted.day >= last.day) ||
		// (Never a day of the regular season's once the playoffs are on.)
		(last.playoffs === true) !== (phase === PHASE.PLAYOFFS)
	) {
		return undefined;
	}
	const { day, date } = last;
	const left = (await idb.cache.schedule.getAll()).some(
		(row) => row.day <= day && !isOffDay(row.homeTid, row.awayTid),
	);
	return left
		? undefined
		: {
				season,
				phase,
				day,
				...(date !== undefined ? { date } : {}),
				quiet: [],
			};
};
