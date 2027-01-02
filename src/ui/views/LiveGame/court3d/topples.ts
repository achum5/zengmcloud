// KNOCKED OFF HIS BALANCE. Men run into each other all night: over the top of
// a screen, chest to chest in the lane, hip to hip on the way to the rim, up
// for a ball with three others. Mostly each takes it and goes on. Asked for more
// than his feet can give back - hit as he lands, or hit hard enough stood on
// them - he puts a hand down, or goes down. In the NBA that is about 39 men a
// game, most of them with no whistle (82games.com charted every fall of the
// 2024 playoffs: half by the men with the ball going at the rim, a sixth going
// for boards, the rest round screens, cuts and loose balls).
//
// Nobody is told to fall, and it is not dice: it comes out of how the two of
// them were moving as they met, how near they came, how heavy and how strong
// each is, and whether he was in the air. Seen through once everybody is where
// he really is. He goes down only if the game has nothing for him to do till he
// is back in it. Only the picture: every result is the game's. How he goes, and
// how he gets up, is balance.ts's.
//
// (Hit as he shoots by the man who fouled him: see fouled.ts. Dunked on: see
// poster.ts. Crossed over: see beaten.ts. After a loose ball: see hustle.ts.)

import {
	ASIDE,
	type Falling,
	goesOff,
	howHeFalls,
	onHisOwn,
	roomFor,
} from "./balance.ts";
import type { CourtTimeline, Track } from "./director.ts";
import { floorSpotOf } from "./evaluate.ts";
import type { Pt } from "./geometry.ts";
import { hash01 } from "./hash01.ts";
import { weighs } from "./heavy.ts";
import { clearOfAll } from "./hustle.ts";
import type { Level } from "./poster.ts";

// Looked at this often (ms), each man's pace over this many looks before.
const LOOK = 50;
const PACE = 3;
// How near their middles come: nearer than the first, all of it goes through
// them; past the second, they never touched (feet). And coming together slower
// than this (ft/s) is leaning on each other. (In the air his arms and legs are
// out, and there is nothing under him to lean with.) Up for the same ball they shove each other out of the way of it besides, this
// hard, chest to chest (ft/s).
type Near = {
	touch: readonly [number, number];
	close: number;
	shove: number;
};
const ON_FLOOR: Near = { touch: [1.5, 2.3], close: 2.5, shove: 0 };
const IN_THE_AIR: Near = { touch: [1.5, 2.8], close: -2, shove: 5 };
// (And under the rim, one of them with his back into the other, for a board.)
const FOR_A_BOARD: Near = { touch: [1.5, 2.8], close: 0.5, shove: 5 };
const BOARDING = new Set<string>([
	"boxOut",
	"boxOutHigh",
	"boxOutWide",
	"rebound",
	"board",
	"fight",
]);
// (Faster than any two men run: one of them put somewhere else.)
const FASTEST = 40;
// How much of what they come together at goes through each, the two as heavy as
// each other.
const GIVES = 0.8;
// What he can give back (ft/s of it: a weak man, as much more a strong one,
// and as much either way by how he was stood): on his feet, or coming down.
type Hold = readonly [number, number, number];
const ON_HIS_FEET: Hold = [11, 6, 8.3];
const COMING_DOWN: Hold = [7.5, 5.1, 8.1];
// (Of that, one at full stretch for a ball, looking straight up at it, has this
// much. And gone up at the man himself, off both feet, he sees it coming.)
const STRETCHED = 0.8;
const SET = 1.6;
const AT_THE_MAN = new Set<string>([
	"contest",
	"contestTwo",
	"contestFace",
	"hack",
	"block",
	"blockTwo",
	"blockSwat",
]);
// (Leaning on another for a board, his weight is on him already: as little of
// that as this.)
const LEANING = 0.5;
// Landing, his own pace has to be stopped too, and what that takes goes up with
// the square of it: a man going flat out at the rim, not one gone straight up.
const LANDS_WITH = 0.05;
// Asked for this many times what he can: on his back, down, or a hand.
const BADLY = [
	["flat", 1.8],
	["down", 1.15],
	["hand", 1],
] as const;
// It takes him so long after they meet (ms).
const GOES_AFTER = 50;
// Room to go down in, to the middle of anybody else (feet): they step off out
// of his way (see solid.ts), but not from right where he is going to be.
const ROOM = 0.7;
// (But not out of the way of the man he went down over, till then: ms.)
const BY_MS = 900;
// One man down at a time, this near, this long (feet, ms).
const ONE_NEAR = 9;
const ONE_MS = 1500;

const len = (p: Pt) => Math.sqrt(p.x * p.x + p.y * p.y);

export type Toppled = {
	tr: Track;
	by: Track;
	at: number;
	over: number;
	air: boolean;
	toward: Pt;
};

// Whether they are still at it at `t`: not stood about for a whistle that has
// been blown, the ball put up or in again by nobody since.
const WINDS_DOWN = 1000;
const atIt = ({ ball, fx }: CourtTimeline, t: number): boolean => {
	const now = ball.findLast((s) => s.t0 <= t);
	if (!now || now.kind === "rest" || ("dead" in now && now.dead)) {
		return false;
	}
	const blown = fx.findLast((x) => x.kind === "whistle" && x.t <= t)?.t;
	return (
		blown === undefined ||
		t < blown + WINDS_DOWN ||
		ball.some(
			(s) =>
				s.kind === "fly" &&
				!s.dead &&
				"pid" in s.from &&
				s.t0 > blown &&
				s.t0 <= t,
		)
	);
};

// EVERY TIME TWO MEN COME TOGETHER, from `from` on, and what it asks of each: on
// his feet, the moment they are nearest; in the air, the hardest of it while he
// is up there, all of it still to be caught as he lands.
export const knocks = (
	tl: CourtTimeline,
	level: Level,
	from: number,
	upTo: number,
): Toppled[] => {
	const men = [...tl.tracks.values()].filter((tr) => tr.pid >= 0);
	const n = Math.max(0, Math.floor((upTo - from) / LOOK));
	const spots = men.map((tr) =>
		Array.from({ length: n }, (_, s) => floorSpotOf(tr, from + s * LOOK)),
	);
	const hefts = men.map((tr) => weighs(tl, tr.pid));
	const secs = (PACE * LOOK) / 1000;
	const apart = (i: number, j: number, s: number) => {
		const P = spots[i]![s];
		const Q = spots[j]![s];
		return P && Q ? Math.hypot(P.x - Q.x, P.y - Q.y) : Infinity;
	};
	const pace = (i: number, s: number): Pt | undefined => {
		const a = spots[i]![s - 1 - PACE];
		const b = spots[i]![s - 1];
		return a && b && { x: (b.x - a.x) / secs, y: (b.y - a.y) / secs };
	};
	// (What goes through `i`, met by `j` at look `s`: how hard, and with it the
	// way he goes.)
	const met = (i: number, j: number, s: number, near: Near) => {
		const d = apart(i, j, s);
		const P = spots[i]![s - 1];
		const Q = spots[j]![s - 1];
		const V = pace(i, s);
		const W = pace(j, s);
		if (d >= near.touch[1] || !P || !Q || !V || !W) {
			return undefined;
		}
		const r = { x: Q.x - P.x, y: Q.y - P.y };
		const far = len(r) || 1;
		const u = { x: r.x / far, y: r.y / far };
		const close = (V.x - W.x) * u.x + (V.y - W.y) * u.y;
		if (close < near.close || close > FASTEST) {
			return undefined;
		}
		const [least, most] = near.touch;
		const K =
			((Math.max(0, close) + near.shove) *
				GIVES *
				Math.min(1, (most - d) / (most - least)) *
				2 *
				hefts[j]!) /
			(hefts[i]! + hefts[j]!);
		return { K, pace: len(V), toward: { x: V.x - K * u.x, y: V.y - K * u.y } };
	};
	const holds = (tr: Track, t: number, [least, strong, more]: Hold) =>
		least +
		strong * (level(tr.pid, ["stre"]) ?? 0.45) +
		more * hash01(tr.pid * 7 + 3, Math.round(t / 11));
	const boarding = (tr: Track, t: number) =>
		tr.acts.some((a) => a.t0 <= t && a.t1 > t && BOARDING.has(a.anim));
	const out: Toppled[] = [];
	men.forEach((tr, i) => {
		// Each time he is off the floor.
		const flights = tr.acts.flatMap((a) => {
			if (!a.jump || a.rim || a.quiet || a.flash) {
				return [];
			}
			const at = (u: number) => a.t0 + u * (a.t1 - a.t0);
			const [up, down] = [at(a.jump[0]), at(a.jump[1])];
			return down > from && up < upTo
				? [
						{
							up,
							down,
							set: AT_THE_MAN.has(a.anim) ? SET : a.handTo ? STRETCHED : 1,
						},
					]
				: [];
		});
		for (const { up, down, set } of flights) {
			const first = Math.max(PACE + 1, Math.ceil((up - from) / LOOK));
			const last = Math.min(n - 1, Math.ceil((down - from) / LOOK));
			let most: Toppled | undefined;
			for (let s = first; s <= last; s++) {
				for (let j = 0; j < men.length; j++) {
					const m = j === i ? undefined : met(i, j, s, IN_THE_AIR);
					if (!m) {
						continue;
					}
					const over =
						(m.K + LANDS_WITH * m.pace * m.pace) /
						(holds(tr, up, COMING_DOWN) * set);
					if (!most || over > most.over) {
						most = {
							tr,
							by: men[j]!,
							at: down,
							over,
							air: true,
							toward: m.toward,
						};
					}
				}
			}
			if (most) {
				out.push(most);
			}
		}
		// And on his feet.
		for (let j = 0; j < men.length; j++) {
			if (j === i) {
				continue;
			}
			let was = Infinity;
			let d = apart(i, j, PACE + 1);
			for (let s = PACE + 1; s < n - 1; s++) {
				const next = apart(i, j, s + 1);
				const nearest = d <= was && next > d;
				was = d;
				d = next;
				if (!nearest || was >= FOR_A_BOARD.touch[1]) {
					continue;
				}
				const t = from + s * LOOK;
				const near =
					boarding(tr, t) || boarding(men[j]!, t) ? FOR_A_BOARD : ON_FLOOR;
				const m = flights.some(({ up, down }) => t > up && t < down)
					? undefined
					: met(i, j, s, near);
				if (m) {
					out.push({
						tr,
						by: men[j]!,
						at: t + GOES_AFTER,
						over:
							m.K /
							(holds(tr, t, ON_HIS_FEET) *
								(near === FOR_A_BOARD ? LEANING : 1)),
						air: false,
						toward: m.toward,
					});
				}
			}
		}
	});
	return out;
};

// WHO GOES DOWN for it, worst first: as badly as he has it, or less if he is
// wanted before he could be up from that and back.
export const losesBalance = (
	tl: CourtTimeline,
	level: Level,
	from = 0,
	upTo = tl.end,
): Toppled[] => {
	const went: Toppled[] = [];
	const inFast = (t: number) => tl.fast.some(([a, b]) => t > a - 300 && t < b);
	const all = knocks(tl, level, Math.max(0, from), Math.min(upTo, tl.end))
		.filter((k) => k.over >= 1 && !inFast(k.at) && atIt(tl, k.at))
		.sort((a, b) => b.over - a.over || a.at - b.at || a.tr.pid - b.tr.pid);
	goes: for (const k of all) {
		const { tr, at, over, toward, air } = k;
		const P = floorSpotOf(tr, at);
		if (
			!P ||
			// (Down already, or off his feet for it.)
			tr.acts.some((a) => a.fell && a.t0 < at + ONE_MS && a.t1 > at - 200) ||
			went.some((w) => {
				const Q = floorSpotOf(w.tr, at);
				return (
					Math.abs(w.at - at) < ONE_MS &&
					(w.tr === tr || !Q || Math.hypot(P.x - Q.x, P.y - Q.y) < ONE_NEAR)
				);
			})
		) {
			continue;
		}
		for (const [bad, least] of BADLY) {
			if (over < least) {
				continue;
			}
			for (const aside of ASIDE) {
				const how: Falling = { toward, bad, aside, air };
				const lost = howHeFalls(tl, tr, at, how);
				if (
					lost &&
					lost.back < upTo &&
					onHisOwn(tl, tr, at, lost.back) &&
					lost.way.every((q) => q.t > lost.up || clearOfAll(q)) &&
					roomFor(tl, tr, lost, k.by, at + BY_MS) >= ROOM
				) {
					goesOff(tl, tr, at, lost);
					went.push(k);
					continue goes;
				}
			}
		}
	}
	return went;
};
