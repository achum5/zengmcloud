import getSchedule from "./getSchedule.ts";
import {
	isAllStarGame,
	isTradeDeadline,
} from "../../../common/specialGames.ts";
import { PHASE } from "../../../common/constants.ts";
import { idb } from "../../db/index.ts";
import g from "../../util/g.ts";
import {
	collegeCalendar,
	confProfile,
	confTourneyDays,
	confTourneyRounds,
} from "../collegeLevel/calendar.ts";
import { collegeOnlyDates, proDaysBefore } from "../collegeLevel/proDays.ts";
import { getCollegeSeasonTournaments } from "../collegeLevel/read.ts";
import { collegeTonightThrough } from "../collegeLevel/season.ts";

// The college level's stops, the Play menu's on its side of the Pro/College
// switch in place of the pros' trade deadline, All-Star break and playoffs:
// its conference tournaments starting, its national tournament starting, and
// its title game played.
export type CollegeDaysTarget =
	| "confTourneys"
	| "nationalTourney"
	| "nationalTitle";

const COLLEGE_TARGETS = new Set<unknown>([
	"confTourneys",
	"nationalTourney",
	"nationalTitle",
]);

// Days to the college level's stop, on the one clock both levels play on (a
// college night goes with a pro day, collegeLevel/proDays.ts): 0 when it's
// not ahead.
const collegeDaysLeft = async (target: CollegeDaysTarget) => {
	const phase = g.get("phase");
	if (phase !== PHASE.REGULAR_SEASON && phase !== PHASE.AFTER_TRADE_DEADLINE) {
		return 0;
	}
	const through = await collegeTonightThrough();
	if (through === undefined) {
		return 0;
	}
	const season = g.get("season");
	const calendar = collegeCalendar(season);
	const rows = await getCollegeSeasonTournaments(season);
	const national = rows.find((row) => row.college.kind === "ncaa");
	if (national?.college.champion !== undefined) {
		return 0;
	}

	if (target === "confTourneys") {
		if (rows.some((row) => row.college.kind === "confTourney")) {
			return 0;
		}
		const sizes = new Map<number, number>();
		for (const s of await idb.cache.schools.getAll()) {
			sizes.set(s.cid, (sizes.get(s.cid) ?? 0) + 1);
		}
		let start = Infinity;
		for (const conf of g.get("collegeConfs") ?? []) {
			const size = sizes.get(conf.cid) ?? 0;
			if (size < 2) {
				continue;
			}
			const profile = confProfile(conf, size);
			const field = profile.field > 0 ? Math.min(profile.field, size) : size;
			const night = confTourneyDays(
				calendar,
				profile,
				confTourneyRounds(field),
			)[0]?.[0];
			if (night !== undefined) {
				start = Math.min(start, night);
			}
		}
		return Number.isFinite(start) && start > through
			? await proDaysBefore(start)
			: 0;
	}

	const nights = national?.college.nights;
	if (target === "nationalTourney") {
		const first = nights?.[0]?.[0] ?? calendar.national[0]![0];
		return first > through ? await proDaysBefore(first) : 0;
	}

	const titleGame = nights?.at(-1)?.[1] ?? calendar.titleGame;
	return (await proDaysBefore(titleGame)) + 1;
};

/**
 * Get the number of days left in the regular season schedule.
 *
 * @memberOf core.season
 * @return {Promise} The number of days left in the schedule.
 */
const getDaysLeftSchedule = async (
	target?: number | "allStarGame" | "tradeDeadline" | CollegeDaysTarget,
) => {
	if (COLLEGE_TARGETS.has(target)) {
		return collegeDaysLeft(target as CollegeDaysTarget);
	}

	const schedule = await getSchedule();

	if (target !== undefined) {
		if (schedule[0]) {
			const today = schedule[0].day;

			let game;
			if (typeof target === "number") {
				game = schedule.find((game) => game.gid === target);
			} else if (target === "allStarGame") {
				game = schedule.find((game) =>
					isAllStarGame(game.homeTid, game.awayTid),
				);
			} else if (target === "tradeDeadline") {
				game = schedule.find((game) =>
					isTradeDeadline(game.homeTid, game.awayTid),
				);
			}

			if (game) {
				// (And the dates only college plays on before it, days of their
				// own - collegeLevel/proDays.ts.)
				return (
					game.day -
					today +
					(game.date !== undefined
						? (await collegeOnlyDates(game.date)).length
						: 0)
				);
			}
		}

		throw new Error(`getDaysLeftSchedule did not find target "${target}"`);
	}

	if (!schedule[0]) {
		return 0;
	}

	return (
		schedule.at(-1)!.day -
		schedule[0].day +
		1 +
		(await collegeOnlyDates()).length
	);
};

export default getDaysLeftSchedule;
