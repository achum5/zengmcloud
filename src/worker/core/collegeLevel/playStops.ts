import { PHASE } from "../../../common/constants.ts";
import { idb } from "../../db/index.ts";
import { g } from "../../util/index.ts";
import {
	collegeCalendar,
	confProfile,
	confTourneyDays,
	confTourneyRounds,
} from "./calendar.ts";
import { proDaysBefore } from "./proDays.ts";
import { getCollegeSeasonTournaments } from "./read.ts";
import { collegeTonightThrough } from "./season.ts";

// THE COLLEGE SIDE'S PLAY MENU STOPS, in place of the pros' trade deadline,
// All-Star break and playoffs: the pro days (the one clock both play on)
// until the conference tournaments start, until the national tournament
// starts, and through its title game. Only those still ahead.

export type CollegeStop =
	| "untilConfTourneys"
	| "untilNationalTourney"
	| "throughNationalTourney";

export const collegeStops = async (): Promise<
	Partial<Record<CollegeStop, number>>
> => {
	const phase = g.get("phase");
	if (phase !== PHASE.REGULAR_SEASON && phase !== PHASE.AFTER_TRADE_DEADLINE) {
		return {};
	}
	const through = await collegeTonightThrough();
	if (through === undefined) {
		return {};
	}
	const season = g.get("season");
	const calendar = collegeCalendar(season);
	const rows = await getCollegeSeasonTournaments(season);
	const national = rows.find((row) => row.college.kind === "ncaa");
	if (national?.college.champion !== undefined) {
		return {};
	}
	const stops: Partial<Record<CollegeStop, number>> = {};

	if (!rows.some((row) => row.college.kind === "confTourney")) {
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
		if (Number.isFinite(start) && start > through) {
			const days = await proDaysBefore(start);
			if (days > 0) {
				stops.untilConfTourneys = days;
			}
		}
	}

	const nights = national?.college.nights;
	const first = nights?.[0]?.[0] ?? calendar.national[0]![0];
	const titleGame = nights?.at(-1)?.[1] ?? calendar.titleGame;
	if (first > through) {
		const days = await proDaysBefore(first);
		if (days > 0) {
			stops.untilNationalTourney = days;
		}
	}
	stops.throughNationalTourney = (await proDaysBefore(titleGame)) + 1;
	return stops;
};
