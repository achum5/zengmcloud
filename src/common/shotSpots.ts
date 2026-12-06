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

import { isCollegeGid } from "./college.ts";
import { COLLEGE_MARKS, cornerLength } from "./courtMarks.ts";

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

// A seeded stream, so a game's spots are the same however often they are
// drawn (mulberry32).
const streamOf = (seed: number) => {
	let a = seed >>> 0;
	return () => {
		a = (a + 0x6d2b79f5) >>> 0;
		let t = a;
		t = Math.imul(t ^ (t >>> 15), t | 1);
		t ^= t + Math.imul(t ^ (t >>> 7), t | 61);
		return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
	};
};

const tenth = (v: number) => Math.round(v * 10) / 10;

// A college game's threes, behind the college line (see courtMarks.ts): the
// arc 22 ft 1.75 in, the corners 21 ft 7.875 in from the basket - out past it
// by as much as a pro three is past the pro line, the corner ones in the
// shorter straight part along the sideline (under 10 ft from the baseline).
const COLLEGE_CORNER_DEPTH = cornerLength(COLLEGE_MARKS, RIM_DEPTH) - 1;
const COLLEGE_CORNER_ACROSS = COURT_H / 2 - COLLEGE_MARKS.corner;
const collegeThree = (rng: () => number): ShotSpotPair => {
	const rand = (lo: number, hi: number) => lo + rng() * (hi - lo);
	if (rng() < 0.22) {
		const off = rand(0.75, 1.55);
		const across = COLLEGE_CORNER_ACROSS - off;
		return [
			tenth(rand(2.5, COLLEGE_CORNER_DEPTH)),
			tenth(rng() < 0.5 ? across : COURT_H - across),
		];
	}
	const r = rand(COLLEGE_MARKS.arc + 1.2, COLLEGE_MARKS.arc + 3);
	const th = (rand(30, 150) * Math.PI) / 180;
	return [
		tenth(Math.min(44, Math.max(1.5, RIM_DEPTH + r * Math.sin(th)))),
		tenth(Math.min(47, Math.max(3, COURT_H / 2 + r * Math.cos(th)))),
	];
};

// A place in the zone, drawn as the 3D court has always drawn one (see its
// director's shotSpot): round the rim, out to the zone's distance - a three
// from the corner a little over a quarter of the time. A college game's
// threes from behind the college line.
const drawSpot = (
	zone: Zone,
	rng: () => number,
	college = false,
): ShotSpotPair => {
	const rand = (lo: number, hi: number) => lo + rng() * (hi - lo);
	if (zone === "three" && college) {
		return collegeThree(rng);
	}
	if (zone === "three" && rng() < 0.28) {
		return [
			tenth(rand(2.5, 9)),
			tenth(rng() < 0.5 ? rand(1.6, 2.1) : rand(47.9, 48.4)),
		];
	}
	const [r0, r1, th0, th1] =
		zone === "atRim"
			? [2.4, 4.6, 30, 150]
			: zone === "lowPost"
				? [4.5, 9.5, 30, 150]
				: zone === "midRange"
					? [11, 19, 20, 160]
					: [25.4, 27.2, 32, 148];
	const r = rand(r0, r1);
	const th = (rand(th0, th1) * Math.PI) / 180;
	return [
		tenth(Math.min(44, Math.max(1.5, RIM_DEPTH + r * Math.sin(th)))),
		tenth(Math.min(47, Math.max(3, COURT_H / 2 + r * Math.cos(th)))),
	];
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

// Straight after the sim: a spot on every shot that gets one, in place.
export const pickShotSpots = (events: unknown, gid: number): void => {
	if (!Array.isArray(events)) {
		return;
	}
	const rng = streamOf(Math.imul(gid + 1, 2654435761) ^ 0x5bd1e995);
	const college = isCollegeGid(gid);
	for (const e of events) {
		if (!e || typeof e !== "object") {
			continue;
		}
		const zone = SPOT_ZONE[(e as any).type];
		if (zone === undefined || isHeave(e) || spotOf(e)) {
			continue;
		}
		(e as any).spot = drawSpot(zone, rng, college);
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

// Lines that are not a play's own (see the court's isLineItem).
const NOT_A_LINE = new Set(["stat", "timeouts", "init"]);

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
			made: typeof result.type === "string" && /^(fg|tp)/.test(result.type),
			three: e.type === "fgaTp" || e.type === "fgaTpFake",
		});
	}
	return out;
};
