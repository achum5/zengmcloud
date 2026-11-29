// REAL MOVEMENT, STAGED (see player.ts): each man on the floor played in
// captured movement along where the game has him, a part of the game at a
// time, where the game is staged (a worker of its own - see stageCourt.ts)
// - and read back on the page at any moment by time alone.

import type { CourtTimeline, StageInput } from "../director.ts";
import { courseOf, fastAtIn } from "../evaluate.ts";
import { type AnimName, type Body, bodyOf } from "../poses.ts";
import { KINDS } from "./library.ts";
import { bankFor, libraryNow, loadLibrary } from "./load.ts";
import type { Bank } from "./match.ts";
import { K, offAt, play, type Spot, STEP } from "./player.ts";
import { KEY_MS, type Moves } from "./read.ts";
import { plantsOf } from "./plant.ts";
import { stagingBeat } from "../stagingTick.ts";

// What of the bank each kind of move plays (see best): a man in a stance -
// guarding, sliding, helping - a defender's slides and stance and nothing
// else; anyone going somewhere or stood about, anybody's runs and walks.
const price = (kinds: Partial<Record<(typeof KINDS)[number], number>>) =>
	KINDS.map((k) => kinds[k] ?? Infinity);
const STANCE = price({ defend: 1 });
const MOVE = price({ move: 1 });
// (Helping, sagging off: up on his feet ready, knees bent - a slide or a
// walk where he goes somewhere - not down in a guard's stance.)
const HELP = price({ ready: 1, defend: 1.25, move: 1.5 });
// (Dribbling it: a dribbler's legs and trunk - his own hands, on the beat of
// the ball. A move with it - a crossover, a hesitation - his own pose.)
const DRIBBLE = price({ dribble: 1 });
const DRIBBLING: Partial<Record<AnimName, readonly number[]>> = {
	dribble: DRIBBLE,
	dribbleWalk: DRIBBLE,
	dribbleIdle: DRIBBLE,
	back: DRIBBLE,
	backWalk: DRIBBLE,
	walk: DRIBBLE,
	jog: DRIBBLE,
	run: DRIBBLE,
};

// The moves of his own that are only his feet taking him somewhere, or
// stood (or in a stance): played in captured movement. (Anything else - a
// shot, a pass, a screen, the ball in his hands, waiting on a pass ready to
// shoot - is his own pose.)
const PLAIN: Partial<Record<AnimName, readonly number[]>> = {
	easy: MOVE,
	run: MOVE,
	jog: MOVE,
	sprint: MOVE,
	walk: MOVE,
	drift: MOVE,
	back: MOVE,
	backWalk: MOVE,
	guard: STANCE,
	help: HELP,
	slide: STANCE,
	shuffle: STANCE,
	sideStep: STANCE,
	stanceWide: STANCE,
};
const plainOf = (a: AnimName, ball?: "dribble" | "hold") =>
	ball === undefined ? PLAIN[a] : ball === "dribble" ? DRIBBLING[a] : undefined;
// Not where the picture runs through faster than this (see pacing.ts):
// there, his own pose - all but a blur, and worked out in a fraction of
// the time.
const FAST = 1.25;
// Nor going faster than the captured men ran, played up to a third quicker
// (feet a second, over half a second - see player.ts's RATE): there, his
// own run.
const FASTEST = 20;
// Not within this many frames of what another man plays at the same time,
// nor of it the other way round.
const APART = 24;

// The moves of each man of a part of the game, from when it is his own (see
// parts.ts's ownFrom) to its end.
export const movesOf = (
	tl: CourtTimeline & { from?: number; ownFrom?: Map<number, number> },
	bank: Bank,
	// Paced whole (see pacing.ts): the ball brought up at real speed too.
	whole = false,
	body: Body = bodyOf(),
): Moves => {
	const out: Moves = new Map();
	const fast = (whole ? tl.calm : tl.fast) ?? [];
	const leg = body.thigh + body.shin;
	const ahead = 6;
	// (What each man staged so far plays, by when: each two a move and its
	// frame.)
	const played = new Map<number, number[]>();
	const slotOf = (t: number) => Math.round(t / KEY_MS);
	for (const tr of tl.tracks.values()) {
		if (tr.pid < 0) {
			continue;
		}
		stagingBeat();
		const t0 = tl.ownFrom?.get(tr.pid) ?? tl.from ?? 0;
		const t1 = tl.end;
		const n = Math.max(0, Math.floor((t1 - t0) / KEY_MS) + 1);
		if (n === 0) {
			continue;
		}
		const spots: Spot[] = [];
		let any = false;
		// (Where the picture runs through fast, only as far in as he is
		// looked ahead to from before it.)
		const N = n + ahead + 1;
		const slow = Array.from(
			{ length: N },
			(_, j) => fastAtIn(fast, t0 + j * KEY_MS) <= FAST,
		);
		let last = -Infinity;
		const want = slow.map((s, j) => {
			if (s) {
				last = j;
			}
			return j - last <= ahead + 1;
		});
		const course = courseOf(
			tl,
			tr.pid,
			t0,
			N,
			KEY_MS,
			plainOf,
			(j) => want[j]!,
		);
		// (The last of them, as at the end.)
		for (let j = 0; j < course.length; j++) {
			if (t0 + j * KEY_MS > t1) {
				course[j] = course[j - 1];
			}
		}
		const paceAt = (j: number) => {
			const a = Math.max(0, j - 2);
			const b = Math.min(course.length - 1, j + 2);
			const p = course[a];
			const q = course[b];
			return p && q && b > a
				? Math.hypot(q.x - p.x, q.y - p.y) / (((b - a) * KEY_MS) / 1000)
				: 0;
		};
		const plain = course.map((c, j) =>
			paceAt(j) <= FASTEST ? c?.plain : undefined,
		);
		for (let j = 0; j < n + ahead; j++) {
			const c = course[j];
			// (Played in it only to a key that is as well: out of it again
			// before a move of his own begins - a catch, a shot - not into
			// the start of it.)
			const p =
				plain[j] && plain[j + 1] && slow[j] && slow[j + 1]
					? plain[j]
					: undefined;
			any ||= p !== undefined && j < n;
			spots.push(
				c
					? { x: c.x, y: c.y, yaw: c.yaw, price: p }
					: {
							...(spots[j - 1] ?? { x: 0, y: 0, yaw: 0 }),
							price: undefined,
						},
			);
		}
		if (!any) {
			continue;
		}
		const keys = play(
			bank,
			leg,
			n,
			(j) => spots[Math.min(j, spots.length - 1)]!,
			(j) => {
				const l = played.get(slotOf(t0 + j * KEY_MS));
				if (!l) {
					return [];
				}
				const out: number[] = [];
				for (let x = 0; x < l.length; x += 2) {
					const c = l[x]!;
					const i = l[x + 1]!;
					// (A move and its other way round are side by side in the
					// library - see load.ts.)
					out.push(c, i - APART, i + APART, c ^ 1, i - APART, i + APART);
				}
				return out;
			},
		);
		for (let j = 0; j < n; j++) {
			const c = keys[j * K]!;
			if (c >= 0) {
				const slot = slotOf(t0 + j * KEY_MS);
				let l = played.get(slot);
				if (!l) {
					l = [];
					played.set(slot, l);
				}
				l.push(c, keys[j * K + 1]!);
			}
		}
		const near = (k: number) => {
			const j = k / STEP;
			const a = spots[Math.min(Math.floor(j), spots.length - 1)]!;
			const b = spots[Math.min(Math.floor(j) + 1, spots.length - 1)]!;
			const w = j - Math.floor(j);
			let dy = b.yaw - a.yaw;
			dy -= 2 * Math.PI * Math.round(dy / (2 * Math.PI));
			// (Where he is drawn: off his path as far as he is held off it.)
			const off = offAt(keys, j);
			return {
				x: a.x + (b.x - a.x) * w + off.x,
				y: a.y + (b.y - a.y) * w + off.y,
				yaw: a.yaw + dy * w + off.yaw,
			};
		};
		const plants = plantsOf(bank.moves, keys, body, near);
		out.set(tr.pid, [{ t0, lo: t0, hi: t1, keys, plants }]);
	}
	return out;
};

// A part of the game staged (`compile`), with its men's moves worked out
// along with it if it is asked for (see setting.ts) - once the library is in:
// fetched the first time, as the part stages. (Not to be had, the part as
// it is: today's bodies.)
export const withMovesAsked =
	<
		T extends CourtTimeline & {
			moves?: Moves;
			from?: number;
			ownFrom?: Map<number, number>;
		},
	>(
		compile: (input: StageInput) => T,
	) =>
	(input: StageInput): T | Promise<T> => {
		const coming = input.moves
			? loadLibrary().catch(() => undefined)
			: undefined;
		const tl = compile(input);
		if (!coming) {
			return tl;
		}
		const now = libraryNow();
		if (now) {
			tl.moves = movesOf(tl, bankFor(now), input.moves === "whole");
			return tl;
		}
		return coming.then((lib) => {
			if (lib) {
				tl.moves = movesOf(tl, bankFor(lib), input.moves === "whole");
			}
			return tl;
		});
	};
