// HE GOES AFTER IT. A ball loose on the floor somebody else is a step nearer,
// or on its way out of bounds: a man who can't be there in time on his feet
// can, sometimes, off them - flat out along the floor, his hands reaching for
// where it will be. He is just too late: somebody has it already, or it is
// over the line.
//
// Nobody is told to dive. Where the ball goes and who comes up with it are
// the game's; who could have got there is worked out from where everybody
// was as it came loose and how they were moving, as fast as a man can turn
// and run - and who will leave his feet for it is the man he is. How he goes
// down and gets up is balance.ts's.

import {
	type Dive,
	goesOff,
	helpedUp,
	type HelpedUp,
	divesFrom,
	laysOut,
	type Lost,
	nothingElse,
	ROOM,
} from "./balance.ts";
import type { BallSeg, CourtTimeline, Track } from "./director.ts";
import { ballSpotAt, floorSpotOf } from "./evaluate.ts";
import { COURT_H, COURT_W, type Pt, type Pt3 } from "./geometry.ts";
import { bodyOf } from "./poses.ts";
import type { RatingKey } from "./ratings.ts";
import { hash01, STEP_MS } from "./stepper.ts";

type Level = (pid: number, keys: RatingKey[]) => number | undefined;

// A BALL TO GO AFTER: when it came loose, when it is somebody's or over the
// line, and whether that is where it went.
export type Loose = {
	free: number;
	gone: number;
	out: boolean;
	// Who had it last, and who comes up with it.
	by?: number;
	to?: number;
	// Out: whose ball it is now.
	team?: Track["team"];
	// Where it is all the while.
	at: (t: number) => Pt3;
};
const LOOK = 50;
const BLOWN = 700;
// Off the floor by this much it isn't one to dive for (ft).
const LOW = 2.6;
const onCourt = (p: Pt) => p.x > 0 && p.x < COURT_W && p.y > 0 && p.y < COURT_H;
const loose = (s: BallSeg) =>
	s.kind === "bounce" ||
	s.kind === "path" ||
	s.kind === "rest" ||
	(s.kind === "fly" && !("pid" in s.to));
export const looseBalls = (tl: CourtTimeline, from: number): Loose[] => {
	const { ball } = tl;
	const out: Loose[] = [];
	for (let i = 1; i < ball.length; i++) {
		const s = ball[i]!;
		if (!loose(s) || loose(ball[i - 1]!)) {
			continue;
		}
		const prev = ball[i - 1]!;
		let j = i;
		let bounced = false;
		while (ball[j] && loose(ball[j]!)) {
			bounced ||= ball[j]!.kind === "bounce";
			j += 1;
		}
		const next = ball[j];
		const free = s.t0;
		const first = i;
		i = j - 1;
		if (!bounced || free < from) {
			continue;
		}
		const by =
			prev.kind === "hold"
				? prev.pid
				: prev.kind === "fly" && "pid" in prev.from
					? prev.from.pid
					: s.kind === "fly" && "pid" in s.from
						? s.from.pid
						: undefined;
		const till = next?.t0 ?? tl.end;
		const dead = tl.fx.find(
			(f) => f.kind === "whistle" && f.t > free - 300 && f.t < till,
		);
		if (dead?.call === "out") {
			const at = goesBy(tl, first, j);
			// (Over the line about when it is blown.)
			for (
				let t = Math.max(free, dead.t - BLOWN);
				t < Math.min(till, dead.t + BLOWN);
				t += LOOK
			) {
				if (!onCourt(at(t))) {
					out.push({ free, gone: t, out: true, by, team: dead.team, at });
					break;
				}
			}
		} else if (!dead && next?.kind === "hold" && !scored(tl, free, till)) {
			const at = goesBy(tl, first, j);
			out.push({ free, gone: till, out: false, by, to: next.pid, at });
		}
	}
	return out;
};
// (Down through the net: whoever takes it out is in no hurry for it.)
const scored = (tl: CourtTimeline, t0: number, t1: number) =>
	tl.fx.some(
		(f) =>
			(f.kind === "swish" || f.kind === "dunk") && f.t > t0 - 1500 && f.t < t1,
	);
const anyBody = bodyOf();
const kept = <T>(of: (t: number) => T): ((t: number) => T) => {
	const was = new Map<number, T>();
	return (t) => {
		let v = was.get(t);
		if (v === undefined) {
			v = of(t);
			was.set(t, v);
		}
		return v;
	};
};
// (Where a loose ball goes, once it has left whoever had it: nobody has to be
// looked at again for it.)
const goesBy = (tl: CourtTimeline, i: number, j: number) => {
	const ball = tl.ball.slice(i, j);
	const s = ball[0]!;
	if (s.kind === "bounce" || s.kind === "fly") {
		const { x, y, z } = ballSpotAt(tl, s.t0 + 1, () => anyBody);
		ball[0] = { ...s, from: { x, y, z } };
	}
	const alone = { ...tl, ball };
	return kept((t) => ballSpotAt(alone, t, () => anyBody));
};

// He sees it is loose, and goes (ms, a sharp man and a slow one).
const SEES = [180, 380] as const;
// Too late for it by this much (ms): as it is picked up or goes over, or just
// after.
const LATE = { out: [-200, 360], floor: [-40, 200] } as const;
// Or he thinks somebody else has it, for so much longer, before he goes (ms).
const THINKS = [0, 400, 800, 1300, 1900, 2600];
// His hand short of it by this much, or wide of it to one side or the other
// (ft).
const MISSES = [
	[0.45, 0],
	[0.3, 0.7],
	[0.3, -0.7],
	[1.1, 0],
	[0.2, 1.3],
	[0.2, -1.3],
] as const;
// How fast he goes in, to the filmed man.
const CARRIES = [1, 0.85, 1.2, 0.7];
// He is down till this long after, at the least (ms).
const UP_LEAST = 1700;
// Not off his feet sooner than this after he goes (ms).
const RUN_LEAST = 600;
// The way he goes, from straight at it (radians).
const WAYS = [0, 0.25, -0.25, 0.5, -0.5];
// No further to it than this to start with (ft).
const FAR = 34;
// Nor one he would have been at with time to spare, on his feet: this fast to
// it, over all the time there was (ft/s).
const HURRY = 7.5;
// Back in the play this soon after he is up, or let it go (ms).
const BACK_MOST = 4500;

// WHAT IS ROUND THE FLOOR that a man sliding off it has to stay clear of:
// the people sat along it, and what holds the baskets up. (Feet over the
// line; the photographers' row past where they sit either side.)
const SEATS = 5.3;
const TABLE = 6.6;
const CAMERAS = 1.7;
const BEHIND = 6;
const PHOTO_IN = 15;
const POST = 3.4;
const POST_BACK = 1.6;
export const clearOfAll = (p: Pt): boolean => {
	if (p.y > COURT_H + SEATS || p.y < -TABLE) {
		return false;
	}
	const past = Math.max(-p.x, p.x - COURT_W);
	if (past > CAMERAS && Math.abs(p.y - COURT_H / 2) > COURT_H / 2 - PHOTO_IN) {
		return false;
	}
	return (
		past < BEHIND && !(past > POST_BACK && Math.abs(p.y - COURT_H / 2) < POST)
	);
};
// Where everybody is around one loose ball: each moment looked at once,
// however many ways to it are tried.
type Around = {
	men: (t: number) => { tr: Track; x: number; y: number }[];
};
export const aroundBall = (tl: CourtTimeline): Around => ({
	men: kept((t) =>
		[...tl.tracks.values()].flatMap((tr) => {
			const p = tr.pid < 0 ? undefined : floorSpotOf(tr, t);
			return p ? [{ tr, x: p.x, y: p.y }] : [];
		}),
	),
});

// Room to do it in: how near anybody else comes to any of him, his hands
// nearer than the rest (feet, to the middle of the other man).
const HANDS_ROOM = 0.75;
// (Nor the ball in under him, once he has missed it.)
const BALL_ROOM = 0.95;
const PAST_MS = 160;
const offLine = (p: Pt, a: Pt, b: Pt): number => {
	const dx = b.x - a.x;
	const dy = b.y - a.y;
	const u = ((p.x - a.x) * dx + (p.y - a.y) * dy) / (dx * dx + dy * dy || 1);
	const k = Math.max(0, Math.min(1, u));
	return Math.hypot(p.x - a.x - dx * k, p.y - a.y - dy * k);
};
const roomToDive = (
	tl: CourtTimeline,
	tr: Track,
	lost: Lost,
	l: Loose,
	touch: number,
	about: Around,
): boolean => {
	const lays = laysOut(tl, tr, lost);
	if (!lays.every(({ at }) => at.every(clearOfAll))) {
		return false;
	}
	for (const { t, at } of lays) {
		if (t > touch + PAST_MS && (l.out || t < l.gone)) {
			const b = l.at(t);
			if (
				b.z < LOW &&
				at.some((p, i) => i > 0 && offLine(b, at[0]!, p) < BALL_ROOM)
			) {
				return false;
			}
		}
		for (const o of about.men(t)) {
			if (
				o.tr !== tr &&
				Math.abs(o.x - at[0]!.x) < 9 &&
				at.some(
					(p, i) =>
						Math.hypot(o.x - p.x, o.y - p.y) <
						(i === 1 || i === 2 ? HANDS_ROOM : ROOM),
				)
			) {
				return false;
			}
		}
	}
	return true;
};

export type Chance = {
	tr: Track;
	loose: Loose;
	dive: Dive;
	lost: Lost;
	// How hard he had to go to be there (his latest start makes the most of
	// it), feet run.
	ran: number;
};
const nearest = (from: number, to: number, about: number): number[] => {
	const out: number[] = [];
	for (let t = from; t <= to; t += 2 * STEP_MS) {
		out.push(t);
	}
	return out.sort((a, b) => Math.abs(a - about) - Math.abs(b - about));
};
// WHO COULD HAVE GOT THERE, off his feet and no other way, and how.
export const chanceOf = (
	tl: CourtTimeline,
	tr: Track,
	l: Loose,
	level: Level,
	take: Dive["take"],
	about = aroundBall(tl),
): Chance | undefined => {
	const sharp = level(tr.pid, ["diq", "oiq"]) ?? 0.5;
	const step = (t: number) => Math.ceil(t / STEP_MS) * STEP_MS;
	const sees = step(l.free + SEES[1] + (SEES[0] - SEES[1]) * sharp);
	const left = hash01(tr.pid, Math.round(l.free)) < 0.5;
	const luck = hash01(tr.pid + 0.5, Math.round(l.free));
	const [early, late] = LATE[l.out ? "out" : "floor"];
	const near = l.at(l.gone - (l.out ? 0 : 10));
	for (const thinks of THINKS) {
		const from = sees + thinks;
		const P = from < l.gone - RUN_LEAST ? floorSpotOf(tr, from) : undefined;
		// (Everything else he is wanted for, looked at once.)
		if (
			!P ||
			Math.hypot(near.x - P.x, near.y - P.y) > FAR ||
			!nothingElse(tl, tr, from, l.gone + UP_LEAST)
		) {
			continue;
		}
		const dives = divesFrom(tl, tr, { take, from, left });
		// (As late as this for it, or else as near as can be.)
		const late0 = l.gone + early + (late - early) * luck;
		for (const touch of nearest(step(l.gone + early), l.gone + late, late0)) {
			const at = l.at(l.out ? touch : Math.min(touch, l.gone - 10));
			const far = Math.hypot(at.y - P.y, at.x - P.x);
			if (at.z > LOW || (far * 1000) / (touch - from) < HURRY) {
				continue;
			}
			const to = Math.atan2(at.y - P.y, at.x - P.x);
			for (const carry of CARRIES) {
				for (const off of WAYS) {
					const way = to + off;
					const c = Math.cos(way);
					const s = Math.sin(way);
					for (const [short, wide] of MISSES) {
						const dive: Dive = {
							take,
							from,
							touch,
							reach: {
								x: at.x - short * c - wide * s,
								y: at.y - short * s + wide * c,
							},
							way,
							carry,
							left,
						};
						let there = false;
						const lost = dives(dive, (down) => {
							there = true;
							return roomToDive(tl, tr, down, l, touch, about);
						});
						if (!there) {
							// (Nor will a foot one way or the other get him there.)
							break;
						}
						if (
							lost &&
							lost.back - lost.up < BACK_MOST &&
							lost.back < tl.end &&
							nothingElse(tl, tr, from, lost.back)
						) {
							return { tr, loose: l, dive, lost, ran: far };
						}
					}
				}
			}
		}
	}
	return undefined;
};

// WHO GOES. A man goes after so many of the balls he could: one who plays
// that way (the way he is, all his career: how hard he defends, how long he
// lasts, and himself), most of them; most men, a few.
const GOES = { out: [0.03, 0.5], floor: [0.03, 0.5] } as const;
export const hustles = (pid: number, level: Level): number => {
	const he = hash01(pid * 13 + 5, 77);
	const plays = level(pid, ["diq", "endu"]) ?? 0.5;
	return Math.max(0, Math.min(1, 0.65 * he * he + 0.5 * plays));
};

export type Hustle = Chance & { up?: HelpedUp };
export const goesAfterIt = (
	tl: CourtTimeline,
	level: Level,
	from = -Infinity,
	share = 1,
): Hustle[] => {
	const out: Hustle[] = [];
	for (const l of looseBalls(tl, from)) {
		const [least, most] = GOES[l.out ? "out" : "floor"];
		const men = [...tl.tracks.values()]
			.filter(
				(tr) =>
					tr.pid >= 0 &&
					tr.pid !== l.to &&
					(l.out ? tr.team !== l.team : tr.team !== tl.tracks.get(l.to!)?.team),
			)
			.map((tr) => ({ tr, hustle: hustles(tr.pid, level) }))
			.filter(
				({ tr, hustle }) =>
					hash01(tr.pid * 3 + 1, Math.round(l.free / 7)) <
					share * (least + (most - least) * hustle),
			)
			.sort((a, b) => b.hustle - a.hustle);
		const about = aroundBall(tl);
		for (const { tr } of men) {
			// (Off the floor, with time dead for it: over it and sat there, a
			// teammate on his way to help him up - else up himself.)
			let c: Hustle | undefined;
			if (l.out) {
				c = chanceOf(tl, tr, l, level, "over", about);
				const helps = c && helperOf(tl, c.tr, c.lost, c.dive.from);
				c = c && helps ? { ...c, lost: helps.him, up: helps } : undefined;
			}
			c ??= chanceOf(tl, tr, l, level, "dive", about);
			if (c) {
				goesOff(tr, c.dive.from, c.lost);
				if (c.up) {
					goesOff(c.up.mate, c.up.from, c.up.his);
				}
				out.push(c);
				break;
			}
		}
	}
	return out;
};
// The teammate who gets to him soonest, if one can.
export const helperOf = (
	tl: CourtTimeline,
	tr: Track,
	lost: Lost,
	from: number,
	upTo = tl.end,
): HelpedUp | undefined => {
	let best: HelpedUp | undefined;
	for (const mate of tl.tracks.values()) {
		if (mate === tr || mate.pid < 0 || mate.team !== tr.team) {
			continue;
		}
		const h = helpedUp(tl, tr, lost, mate);
		if (
			h &&
			(!best || h.his.act.t0 < best.his.act.t0) &&
			h.him.back < upTo &&
			h.his.back < upTo &&
			nothingElse(tl, tr, from, h.him.back) &&
			nothingElse(tl, mate, h.from, h.his.back)
		) {
			best = h;
		}
	}
	return best;
};
