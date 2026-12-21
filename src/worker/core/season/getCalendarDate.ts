import { idb } from "../../db/index.ts";
import { g } from "../../util/index.ts";
import { isOffDay } from "../../../common/specialGames.ts";
import { dueThisSeason } from "../game/dayClose.ts";

// The night of a day whose games are all played but which hasn't ended yet
// (game/dayClose.ts).
export const getHeldDate = () => {
	const due = g.get("dayCloseDue");
	return dueThisSeason(due, g.get("season")) ? due.date : undefined;
};

// TODAY ON THE LEAGUE'S CALENDAR: the night of the next games, or undefined
// on classic numbered days and between seasons. A night stays today till it
// has ended.
const getCalendarDate = async () => {
	const held = getHeldDate();
	if (held !== undefined) {
		return held;
	}
	let day = Infinity;
	let date: string | undefined;
	for (const game of await idb.cache.schedule.getAll()) {
		// (A date with no games is skipped - offDays.ts.)
		if (isOffDay(game.homeTid, game.awayTid)) {
			continue;
		}
		if (game.day < day) {
			day = game.day;
			date = game.date;
		} else if (game.day === day && date === undefined) {
			date = game.date;
		}
	}
	return date;
};

// The season's opening night on the calendar: its first night of games,
// played or still to come (the scores bar starts there, the user's team
// playing that night or not). Undefined on classic numbered days.
export const getOpeningNight = async () => {
	const season = g.get("season");
	let first: string | undefined;
	const see = (date: string | undefined) => {
		if (date !== undefined && (first === undefined || date < first)) {
			first = date;
		}
	};
	for (const game of await idb.cache.games.getAll()) {
		if (game.season === season) {
			see(game.date);
		}
	}
	for (const game of await idb.cache.schedule.getAll()) {
		see(game.date);
	}
	return first;
};

export default getCalendarDate;
