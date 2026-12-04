import type { School } from "../../../common/collegeTypes.ts";
import { idb } from "../../db/index.ts";
import { g, helpers } from "../../util/index.ts";
import { pollScores } from "./polls.ts";

// A school's prestige moves a little each season with how its team did
// against what a program of its prestige usually does, and is pulled back
// toward the program's history, so teams rise and fall (a mid-major on a
// five-year run climbs about 10 points) while big programs stay big over a
// hundred seasons (Alex, 2026-12-04). The league's Prestige Change Rate
// scales how fast results move it.

// Of how far it beat or missed expectations, and of the gap to its history.
const RESULTS_PULL = 0.08;
const HISTORY_PULL = 0.04;

export const nextPrestige = (
	prestige: number,
	beat: number,
	history: number,
	rate = 1,
) =>
	helpers.bound(
		prestige + RESULTS_PULL * rate * beat + HISTORY_PULL * (history - prestige),
		1,
		100,
	);

// Each school's showing on the prestige scale: the nth best team this
// season showed like the nth most prestigious program in history.
export const showings = (
	scores: Map<number, number>,
	schools: Pick<School, "sid" | "prestige" | "prestigeHistory">[],
) => {
	const scale = schools
		.map((s) => s.prestigeHistory ?? s.prestige)
		.sort((a, b) => b - a);
	const ranked = schools
		.filter((s) => scores.has(s.sid))
		.sort((a, b) => scores.get(b.sid)! - scores.get(a.sid)!);
	return new Map(ranked.map((s, i) => [s.sid, scale[i]!]));
};

// How far each school's showing beat what schools of its prestige showed
// this season (a straight line through all of them). Measured against
// expectations rather than straight against prestige, since a season's
// results are noisy: the best programs usually show a bit worse than their
// prestige and the smallest a bit better, which would otherwise squeeze
// every program toward the middle.
export const beatExpectations = (
	showing: Map<number, number>,
	schools: Pick<School, "sid" | "prestige">[],
) => {
	const rows = schools
		.filter((s) => showing.has(s.sid))
		.map((s) => ({ sid: s.sid, x: s.prestige, y: showing.get(s.sid)! }));
	const n = Math.max(1, rows.length);
	const mx = rows.reduce((a, r) => a + r.x, 0) / n;
	const my = rows.reduce((a, r) => a + r.y, 0) / n;
	let sxy = 0;
	let sxx = 0;
	for (const r of rows) {
		sxy += (r.x - mx) * (r.y - my);
		sxx += (r.x - mx) ** 2;
	}
	const slope = sxx > 0 ? sxy / sxx : 0;
	return new Map(rows.map((r) => [r.sid, r.y - (my + slope * (r.x - mx))]));
};

// At the end of the college season, before players leave.
export const updatePrestige = async (season: number) => {
	const schools = await idb.cache.schools.getAll();
	const beat = beatExpectations(
		showings(await pollScores(season), schools),
		schools,
	);
	const rate = g.get("collegePrestigeRate");
	for (const s of schools) {
		const b = beat.get(s.sid);
		if (b === undefined) {
			continue;
		}
		s.prestigeHistory ??= s.prestige;
		s.prestige = nextPrestige(s.prestige, b, s.prestigeHistory, rate);
		await idb.cache.schools.put(s);
	}
};
