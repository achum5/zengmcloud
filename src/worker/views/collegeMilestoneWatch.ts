import { isSchoolTid, schoolTid, sidOfTid } from "../../common/college.ts";
import { schoolLogo } from "../../common/collegeLogo.ts";
import { decodeStatsRow } from "../../common/collegeBox.ts";
import { PLAYER } from "../../common/constants.ts";
import { range } from "../../common/utils.ts";
import { NUM_GAMES } from "../core/collegeLevel/schedule.ts";
import { getSchools, getSchoolSeasons } from "../core/collegeLevel/read.ts";
import { idb } from "../db/index.ts";
import { g } from "../util/index.ts";
import {
	add,
	CHASE_DEPTH,
	chaseRow,
	hasHistory,
	paceRowsFrom,
	ranked,
	roundRow,
	WATCH_STATS,
	zero,
	zeroSums,
	type CareerRow,
	type ChaseRow,
	type RoundRow,
	type RoundSteps,
} from "../util/milestoneWatch.ts";
import { seasonStatRows } from "./collegeStats.ts";

// MILESTONE WATCH for the college level: the pro page, fed college careers
// (college seasons only, as the college leader pages count them). Players
// still in school climbing the college all-time lists, a few games from a
// round number, or on pace for one of the best college seasons.

// A college career's round numbers: four seasons, not fifteen.
const COLLEGE_ROUND: RoundSteps = {
	pts: { step: 500, min: 1000 },
	trb: { step: 250, min: 500 },
	ast: { step: 250, min: 500 },
	stl: { step: 50, min: 100 },
	blk: { step: 50, min: 100 },
	tp: { step: 50, min: 100 },
};

// Into the season far enough for its pace to mean something, in school
// games.
const PACE_FROM = 10;

export const getCollegeMilestoneWatch = async () => {
	const season = g.get("season");

	// Still in school: his school now and his first college season.
	const inSchool = new Map<number, { sid: number; year0: number }>();
	for (const p of await idb.cache.players.indexGetAll(
		"playersByTid",
		PLAYER.COLLEGE,
	)) {
		if (p.school && !p.school.exit) {
			inSchool.set(p.pid, { sid: p.school.sid, year0: p.school.year0 });
		}
	}

	const rows = new Map<number, CareerRow>();
	let firstSeason: number | undefined;
	for (const s of range(g.get("startingSeason"), season + 1)) {
		for (const statRow of await seasonStatRows(s)) {
			if (statRow.gp <= 0) {
				continue;
			}
			firstSeason ??= s;
			const line = decodeStatsRow(statRow);
			let row = rows.get(line.pid);
			if (!row) {
				const now = inSchool.get(line.pid);
				row = {
					pid: line.pid,
					// (Filled in below, for the players shown.)
					name: "",
					tid: schoolTid(now?.sid ?? line.sid),
					active: now !== undefined,
					// Round numbers only for a career the files hold all of.
					onFile: now !== undefined && now.year0 >= (firstSeason ?? s),
					career: zero(),
					seasons: new Map(),
					reg: zeroSums(),
					po: zeroSums(),
					from: s,
					to: s,
				};
				rows.set(line.pid, row);
			}
			if (!row.active) {
				row.tid = schoolTid(line.sid);
			}
			row.to = s;
			add(row.career, line);
			let t = row.seasons.get(s);
			if (!t) {
				t = zero();
				row.seasons.set(s, t);
			}
			add(t, line);
		}
	}
	const all = [...rows.values()];
	const history = hasHistory(all, season);

	const chase = (history ? WATCH_STATS : []).map((stat) => {
		const list = ranked(all, stat);
		const out: ChaseRow[] = [];
		for (let i = 0; i < Math.min(list.length, CHASE_DEPTH); i++) {
			if (list[i]!.active) {
				out.push(chaseRow(list, i, stat));
			}
		}
		return { stat, rows: out.slice(0, 5) };
	});

	const round: RoundRow[] = [];
	for (const row of all) {
		for (const stat of WATCH_STATS) {
			const r = roundRow(row, stat, season, COLLEGE_ROUND);
			if (r) {
				round.push(r);
			}
		}
	}
	round.sort(
		(a, b) => (a.games ?? Infinity) - (b.games ?? Infinity) || b.mark - a.mark,
	);

	// The pace, while the regular season is on: each school's games played
	// (by school tid), until the postseason starts.
	let pace: ReturnType<typeof paceRowsFrom> = [];
	if (history && g.get("collegePostseason")?.season !== season) {
		const played = new Map<number, number>();
		for (const ss of await getSchoolSeasons(season)) {
			played.set(schoolTid(ss.sid), ss.gp);
		}
		pace = paceRowsFrom(all, season, played, NUM_GAMES, PACE_FROM);
	}

	const out = {
		season,
		chase,
		round: round.slice(0, 12),
		pace: pace.slice(0, 8),
		college: true,
	};

	// Names, for everyone shown.
	const shown: { pid: number; name: string }[] = [
		...out.round,
		...out.pace,
		...out.pace.map((row) => row.record),
	];
	for (const { rows } of out.chase) {
		for (const row of rows) {
			shown.push(row);
			if (row.next) {
				shown.push(row.next);
			}
			if (row.behind) {
				shown.push(row.behind);
			}
		}
	}
	const players = await idb.merged.players.getAll({
		pids: [...new Set(shown.map((row) => row.pid))],
	});
	const names = new Map(
		players.map((p) => [p.pid, `${p.firstName} ${p.lastName}`.trim()]),
	);
	for (const row of shown) {
		row.name = names.get(row.pid) ?? row.name;
	}

	// The schools shown, with their logos (the page's team tags).
	const schools = await getSchools();
	const schoolTags: Record<number, { abbrev: string; logo?: string }> = {};
	for (const row of shown) {
		const tid = (row as { tid?: number }).tid;
		if (tid !== undefined && isSchoolTid(tid)) {
			const s = schools.get(sidOfTid(tid));
			if (s) {
				schoolTags[tid] = {
					abbrev: s.abbrev,
					logo: s.imgURLSmall ?? schoolLogo(s),
				};
			}
		}
	}

	return { ...out, schoolTags };
};
