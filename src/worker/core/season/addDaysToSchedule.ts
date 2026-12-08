import type { Game, ScheduleGameWithoutKey } from "../../../common/types.ts";
import { g } from "../../util/index.ts";
import {
	isAllStarGame,
	isTradeDeadline,
} from "../../../common/specialGames.ts";

const addDaysToSchedule = (
	games: {
		homeTid: number;
		awayTid: number;
		// The night it's played, on a calendar schedule. Each night is its own
		// day.
		date?: string;
	}[],
	existingGames?: Game[],
	// A level whose days are its own calendar's (the college level: a game's
	// day is its college night, common/college.ts collegeDayOf): each game's
	// day is its date's, and the row keeps no date, as that level's pages date
	// a night by its own clock (collegeLevel/proDays.ts).
	dayOf?: (date: string) => number,
): ScheduleGameWithoutKey[] => {
	if (dayOf) {
		return games.map(({ homeTid, awayTid, date }) => {
			if (date === undefined) {
				throw new Error("A game without its night");
			}
			return { homeTid, awayTid, day: dayOf(date) };
		});
	}

	const dayTids = new Set<number>();
	let prevDayAllStarGame = false;
	let prevDayTradeDeadline = false;
	let prevDate: string | undefined;

	let day = 1;

	// If there are other games in already played this season, start after that day
	if (existingGames) {
		const season = g.get("season");
		for (const game of existingGames) {
			if (
				game.season === season &&
				typeof game.day === "number" &&
				game.day >= day
			) {
				day = game.day + 1;
			}
		}
	}

	return games.map((game) => {
		const { awayTid, homeTid, date } = game;

		const allStarGame = isAllStarGame(homeTid, awayTid);
		const tradeDeadline = isTradeDeadline(homeTid, awayTid);
		if (
			dayTids.has(homeTid) ||
			dayTids.has(awayTid) ||
			allStarGame ||
			prevDayAllStarGame ||
			tradeDeadline ||
			prevDayTradeDeadline ||
			(prevDate !== undefined && date !== prevDate)
		) {
			day += 1;
			dayTids.clear();
		}

		dayTids.add(homeTid);
		dayTids.add(awayTid);

		prevDayAllStarGame = allStarGame;
		prevDayTradeDeadline = tradeDeadline;
		prevDate = date;

		const out: ScheduleGameWithoutKey = {
			homeTid,
			awayTid,
			day,
		};
		if (date !== undefined) {
			out.date = date;
		}
		return out;
	});
};

export default addDaysToSchedule;
