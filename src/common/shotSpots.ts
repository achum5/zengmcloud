// WHERE EVERY SHOT IS TAKEN FROM, picked when the game is simmed: the sim
// knows a shot's zone (at the rim, in the post, a mid-range jumper, a three),
// never a place on the floor, so a place in that zone is drawn for it here,
// straight after the sim, and written on its play-by-play line. It goes up
// to the league with the rest of the game, before anybody watches it - the
// 3D court plays each shot from there, and the shot chart is read off the
// lines, the same on every device, watched or not.
//
// `spot: [depth, across]` on each fgaAtRim, fgaLowPost, fgaMidRange, fgaTp
// and fgaTpFake line, in feet, a tenth at most: `depth` from the baseline
// behind the basket being attacked out toward half court, `across` from one
// sideline to the other (0 to 50). Side-neutral: on the court, for the team
// attacking the left basket (the visitors) it is x = depth, y = across; for
// the right one (home), x = 94 - depth, y = 50 - across. Putbacks, tip-ins
// and last-second heaves get none: the court places those from the rebound
// and the clock (the chart puts them where they would be - see chartShots).
//
// And what shot it is, the same way (see shotKinds.ts): `kind` on each
// fgaLowPost, fgaMidRange, fgaTp and fgaTpFake line, and on the line that says
// how one at the rim came out - or a putback, not a tip - `dunk`, whether it
// was one: the words for it and the 3D court both go by it.

import { isCollegeGid } from "./college.ts";
import { COLLEGE_MARKS, cornerLength, PRO_MARKS } from "./courtMarks.ts";
import {
	shootersOf,
	shooterSpot,
	streamOf,
	type HowMade,
	type Shooters,
} from "./shooterSpots.ts";
import { isDunk, shotKind } from "./shotKinds.ts";
import type { FrozenRatings } from "./types.ts";

export type ShotSpotPair = [depth: number, across: number];

type Zone = "atRim" | "lowPost" | "midRange" | "three";

const SPOT_ZONE: Record<string, Zone> = {
	fgaAtRim: "atRim",
	fgaLowPost: "lowPost",
	fgaMidRange: "midRange",
	fgaTp: "three",
	fgaTpFake: "three",
};
const ALL_ATTEMPTS = new Set([
	...Object.keys(SPOT_ZONE),
	"fgaPutBack",
	"fgaTipIn",
]);

// How far the rim is out from its baseline, ft (see courtSpots.ts RIM_INSET).
const RIM_DEPTH = 5.25;
const COURT_W = 94;
const COURT_H = 50;
// A three let go with this little left (s), flagged desperate, is a heave
// (see courtSpots.ts HEAVE_MAX_SECONDS).
const HEAVE_SECONDS = 1.5;

const isHeave = (e: any): boolean =>
	(e.type === "fgaTp" || e.type === "fgaTpFake") &&
	e.desperation === true &&
	typeof e.clock === "number" &&
	e.clock <= HEAVE_SECONDS;

const tenth = (v: number) => Math.round(v * 10) / 10;

// Behind the college line (see courtMarks.ts), the arc 22 ft 1.75 in and the
// corners 21 ft 7.875 in from the basket: a shade fewer of a college game's
// threes come from its shorter corners (under 10 ft up the sideline), and the
// ones round the arc from closer to the line - as spread as the pros', by
// range and by who takes them, over the first few feet of it.
const COLLEGE_CORNER_DEPTH = cornerLength(COLLEGE_MARKS, RIM_DEPTH) - 1;
const COLLEGE_CORNER_ACROSS = COURT_H / 2 - COLLEGE_MARKS.corner;
const COLLEGE_CORNER_MORE = -0.22;
const collegeOut = (past: number) =>
	1.2 + 1.8 * (1 - Math.exp(-(past - 1.2) / 1.7));

const atPlace = (r: number, round: number, side: -1 | 1): ShotSpotPair => {
	const th = (round * Math.PI) / 180;
	return [
		tenth(Math.min(44, Math.max(1.5, RIM_DEPTH + r * Math.cos(th)))),
		tenth(Math.min(47, Math.max(3, COURT_H / 2 + side * r * Math.sin(th)))),
	];
};

// A place in the zone: at the rim, a step off it on any side; further out,
// where a man like him takes it from (see shooterSpots.ts), his feet on the
// zone's side of the line - behind it for a three, inside it for a two.
const drawSpot = (
	zone: Zone,
	rng: () => number,
	college: boolean,
	pid: number,
	how: HowMade,
	shooters: Shooters,
): ShotSpotPair => {
	const rand = (lo: number, hi: number) => lo + rng() * (hi - lo);
	if (zone === "atRim") {
		return atPlace(rand(2.4, 4.6), rand(0, 60), rng() < 0.5 ? -1 : 1);
	}
	const m = college ? COLLEGE_MARKS : PRO_MARKS;
	const { corner, round, out, side } = shooterSpot(
		zone,
		pid,
		how,
		shooters,
		rng,
		college ? COLLEGE_CORNER_MORE : 0,
	);
	if (zone !== "three") {
		// (The line runs closest to the rim along the sidelines.)
		const most = Math.min(
			m.arc - 1.2,
			(m.corner - 1.2) / Math.sin((round * Math.PI) / 180),
		);
		return atPlace(Math.min(out, most), round, side);
	}
	if (corner !== undefined) {
		const across = college
			? COLLEGE_CORNER_ACROSS - rand(0.75, 1.55)
			: rand(1.6, 2.1);
		return [
			tenth(college ? Math.min(corner, COLLEGE_CORNER_DEPTH) : corner),
			tenth(side < 0 ? across : COURT_H - across),
		];
	}
	const r = m.arc + (college ? collegeOut(out) : out);
	// (Not off the floor: as far round as there is room behind the line.)
	const widest = (Math.asin(Math.min(1, 22.6 / r)) * 180) / Math.PI;
	return atPlace(r, Math.min(round, widest), side);
};

export const spotOf = (e: any): ShotSpotPair | undefined => {
	const s = e?.spot;
	return Array.isArray(s) &&
		s.length === 2 &&
		typeof s[0] === "number" &&
		typeof s[1] === "number" &&
		Number.isFinite(s[0]) &&
		Number.isFinite(s[1])
		? [s[0], s[1]]
		: undefined;
};

// Lines that are not a play's own (see the court's isLineItem).
const NOT_A_LINE = new Set(["stat", "timeouts", "init"]);
// A shot's result: the next line of play after it.
const resultAt = (list: any[], i: number): number => {
	let j = i + 1;
	while (
		j < list.length &&
		(!list[j] ||
			typeof list[j].type !== "string" ||
			NOT_A_LINE.has(list[j].type) ||
			(list[j].type === "sub" && list[j].silent))
	) {
		j += 1;
	}
	return j;
};
const isMake = (result: any): boolean =>
	typeof result?.type === "string" && /^(fg|tp)/.test(result.type);

// How long before a shot the play before it was (s), as most are where there is
// none to go by (a quarter's first).
const MOST_SINCE = 12;
const sinceLast = (list: any[], i: number): number => {
	let j = i - 1;
	while (
		j >= 0 &&
		(typeof list[j]?.clock !== "number" ||
			NOT_A_LINE.has(list[j].type) ||
			list[j].type === "sub")
	) {
		j -= 1;
	}
	const s = j < 0 ? Number.NaN : list[j].clock - list[i].clock;
	return s >= 0 ? s : MOST_SINCE;
};

// Straight after the sim: a spot on every shot that gets one, in place - by
// who takes it, given the men's ratings (as they stood at tip-off) and the
// league's three-point tendency.
export const pickShotSpots = (
	events: unknown,
	gid: number,
	{ ratings, era }: { ratings?: FrozenRatings; era?: number } = {},
): void => {
	if (!Array.isArray(events)) {
		return;
	}
	const rng = streamOf(Math.imul(gid + 1, 2654435761) ^ 0x5bd1e995);
	const kinds = streamOf(Math.imul(gid + 1, 2654435761) ^ 0x3c6ef372);
	const threes = streamOf(Math.imul(gid + 1, 2654435761) ^ 0x510e527f);
	const college = isCollegeGid(gid);
	const shooters = shootersOf(
		events.flatMap((e) =>
			SPOT_ZONE[e?.type] !== undefined && typeof e.pid === "number"
				? [e.pid]
				: [],
		),
		ratings,
		college ? 1 : era,
	);
	for (let i = 0; i < events.length; i++) {
		const e = events[i];
		if (!e || typeof e !== "object") {
			continue;
		}
		const zone = SPOT_ZONE[e.type];
		const again = e.type === "fgaPutBack" && !e.tip;
		if ((zone === undefined && !again) || isHeave(e) || spotOf(e)) {
			continue;
		}
		const result = events[resultAt(events, i)];
		const how: HowMade = !isMake(result)
			? "missed"
			: typeof result.pidAst === "number"
				? "assisted"
				: "own";
		if (zone === undefined) {
			sayDunk(result, isDunk("putBack", 0, e.pid, how, shooters, kinds));
			continue;
		}
		e.spot = drawSpot(zone, rng, college, e.pid, how, shooters);
		const x = e.spot[0] - RIM_DEPTH;
		const y = Math.abs(e.spot[1] - COURT_H / 2);
		const from = {
			out: Math.hypot(x, y),
			round: Math.min(90, (Math.atan2(y, x) * 180) / Math.PI),
			since: sinceLast(events, i),
		};
		if (zone === "atRim") {
			sayDunk(result, isDunk(zone, from.round, e.pid, how, shooters, kinds));
		} else {
			e.kind = shotKind(
				zone,
				from,
				e.pid,
				how,
				shooters,
				zone === "three" ? threes : kinds,
			);
		}
	}
};
// On the line that says how it came out, where that has words for it (not a
// whistle on it).
const sayDunk = (result: any, dunk: boolean): void => {
	if (
		typeof result?.type === "string" &&
		/^(fg|miss|blk)(AtRim|PutBack)/.test(result.type) &&
		result.dunk === undefined
	) {
		// (Goaltended, it was let go short of the rim.)
		result.dunk = dunk && result.goaltend === undefined;
	}
};

// Whether a game's lines carry them (one simmed before they were picked
// does not: its chart is the 3D court's, as it was staged).
export const hasShotSpots = (events: unknown): boolean =>
	Array.isArray(events) && events.some((e) => spotOf(e) !== undefined);

// The lines with each spot where the 3D court's director takes a shot it
// is given (`at`, on the court - see its shotAtOf; a highlight clip's are
// given the same way): the visitors' as they are, at the left basket, the
// home team's turned round to the right.
export const withShotsAt = <E>(events: E[]): E[] => {
	if (!hasShotSpots(events)) {
		return events;
	}
	return events.map((e: any) => {
		const s = spotOf(e);
		if (!s || e.at !== undefined || (e.t !== 0 && e.t !== 1)) {
			return e;
		}
		const left = e.t === 1;
		return {
			...e,
			at: {
				x: left ? s[0] : COURT_W - s[0],
				y: left ? s[1] : COURT_H - s[1],
			},
		};
	});
};

export type ChartShot = {
	// The game's lines in by the time its result is shown.
	cursor: number;
	pid: number;
	// The court's side: 0 the visitors (shooting at the left basket), 1 the
	// home team (the right) - the sim's team 0 is home.
	side: 0 | 1;
	// Feet along the floor (0-94, left baseline to right) and across it.
	x: number;
	y: number;
	made: boolean;
	three: boolean;
};

// THE SHOT CHART, off a game's lines: each shot where it was taken from, its
// result the next line. Putbacks and tip-ins at the rim, heaves out by how
// long was left, each from a stream of the shot's own - the same on every
// device. Undefined for a game without spots.
export const chartShots = (events: unknown): ChartShot[] | undefined => {
	if (!hasShotSpots(events)) {
		return undefined;
	}
	const list = events as any[];
	const out: ChartShot[] = [];
	for (let i = 0; i < list.length; i++) {
		const e = list[i];
		if (
			!e ||
			!ALL_ATTEMPTS.has(e.type) ||
			typeof e.pid !== "number" ||
			(e.t !== 0 && e.t !== 1)
		) {
			continue;
		}
		const j = resultAt(list, i);
		const result = list[j];
		if (!result) {
			continue;
		}
		const rng = streamOf(Math.imul(i + 1, 2246822519) ^ 0x27d4eb2f);
		const rand = (lo: number, hi: number) => lo + rng() * (hi - lo);
		let at = spotOf(e);
		if (!at) {
			if (isHeave(e)) {
				const room = Math.min(1, Math.max(0, e.clock / HEAVE_SECONDS));
				const spread = 9 + 5 * (1 - room);
				at = [
					rand(46 - 19 * room, 58 - 25 * room),
					COURT_H / 2 + rand(-spread, spread),
				];
			} else if (SPOT_ZONE[e.type] === undefined) {
				const r = rand(1.5, 4);
				const th = (rand(25, 155) * Math.PI) / 180;
				at = [
					Math.max(1.5, RIM_DEPTH + r * Math.sin(th)),
					COURT_H / 2 + r * Math.cos(th),
				];
			} else {
				continue;
			}
		}
		const side: 0 | 1 = e.t === 0 ? 1 : 0;
		out.push({
			cursor: j + 1,
			pid: e.pid,
			side,
			x: tenth(side === 0 ? at[0] : COURT_W - at[0]),
			y: tenth(side === 0 ? at[1] : COURT_H - at[1]),
			made: isMake(result),
			three: e.type === "fgaTp" || e.type === "fgaTpFake",
		});
	}
	return out;
};
