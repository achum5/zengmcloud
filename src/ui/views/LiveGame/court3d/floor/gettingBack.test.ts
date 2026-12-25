import { assert, describe, test } from "vitest";
import { COURT_H, COURT_W, type Pt } from "../geometry.ts";
import { bodyOf } from "../possession/body.ts";
import { defenderOf, type Seen, threatOf } from "../possession/defense.ts";
import { STEP_S } from "../possession/movement.ts";
import {
	type Backer,
	backStep,
	helpBack,
	type Trade,
	tradeMen,
	type Trip,
} from "./gettingBack.ts";

// The five who had it at the left end, theirs now and off to the right one.
const rim = { x: COURT_W - 5.25, y: COURT_H / 2 };
const LANES = [6, 16, 25, 34, 44];

const run = (
	starts: Pt[],
	seconds: number,
	due: (i: number) => Backer["due"] = () => [],
	ballY = 25,
	// (How far up they go.)
	upTo = 75,
) => {
	const n = Math.round(seconds / STEP_S);
	// (Each of theirs up his own lane at 15 ft/s, the ball in the middle's.)
	const theirs = LANES.map((y) => ({
		at: (k: number) => ({ x: Math.min(upTo, 16 + 15 * k * STEP_S), y }),
	}));
	const trip: Trip = {
		won: 0,
		till: Infinity,
		quick: 0.5,
		rim,
		theirs,
		manAt: (pid) => theirs[pid - 11],
		later: (pid, k, n) => theirs[pid - 11]?.at(k + n),
		holder: () => 13,
		to: () => undefined,
		hands: (k) => ({ held: k * STEP_S, air: 0 }),
		ball: (k) => ({
			x: theirs[2]!.at(Math.max(0, k)).x,
			y: ballY,
		}),
	};
	const five = starts.map((p, i) => {
		const b: Backer = {
			pid: i + 1,
			me: { ...defenderOf(i + 1, undefined, bodyOf(undefined)), back: 0.5 },
			man: 11 + i,
			threat: threatOf(undefined),
			from: 0,
			due: due(i),
			how: new Map(),
		};
		return { b, o: { at: [p] as Pt[] }, p: { ...p }, v: { x: 0, y: 0 } };
	});
	let helper: number | undefined;
	for (let k = 1; k <= n; k++) {
		const help = helpBack(five, trip, k, helper);
		helper = help.helper;
		for (const m of five) {
			const mates: Seen[] = five
				.filter((o) => o !== m)
				.map((o) => ({ ...o.p, vx: o.v.x, vy: o.v.y }));
			const q = backStep(
				m.b,
				trip,
				k,
				m.p,
				m.v,
				mates,
				mates,
				help,
				five.map((o) => o.b),
			)!;
			m.p = { x: q.x, y: q.y };
			m.v = { x: q.vx, y: q.vy };
		}
		for (const m of five) {
			m.o.at.push(m.p);
		}
	}
	return five;
};
const pairsWithin = (ft: number, all: readonly Pt[]) =>
	all.flatMap((a, i) =>
		all.slice(i + 1).filter((b) => Math.hypot(a.x - b.x, a.y - b.y) < ft),
	).length;

describe("3D floor: getting back from where the play left them", () => {
	// (In a bunch at the elbow, as a scramble for a board leaves them.)
	const bunch = LANES.map((_, i) => ({ x: 14 + i * 2, y: 23 + (i % 2) * 3 }));

	test("out of a bunch they come back spread, nobody left behind", () => {
		const five = run(bunch, 3);
		const at = five.map((m) => m.p);
		assert.isAbove(pairsWithin(5, bunch), 5);
		assert.isBelow(pairsWithin(5, at), 2);
		for (const p of at) {
			assert.isAbove(p.x, 16 + 15 * 3 - 15);
			assert.isTrue(p.y > 0 && p.y < COURT_H);
		}
	});

	test("the ball at the arc they go on in with it, not pulling up at their places", () => {
		// (Theirs are 28 ft from the rim, the ball with them, at about 3 s.)
		const k = Math.round((COURT_W - 5.25 - 28 - 16) / 15 / STEP_S);
		const out = (p: Pt) => Math.hypot(p.x - rim.x, p.y - rim.y);
		const five = run(
			LANES.map((y) => ({ x: 40, y })),
			k * STEP_S + 1,
		);
		const deep = (at: number) =>
			five
				.map((m) => out(m.o.at[at]!))
				.sort((a, b) => a - b)
				.slice(0, 3)
				.reduce((a, b) => a + b, 0) / 3;
		// (Seen late, the ball and their men had them in 4.4 ft in half a second.)
		assert.isAbove(deep(k) - deep(k + 10), 6);
		assert.isBelow(deep(k + 20), 11.5);
	});

	test("into his place on one run that fades, not past it, stood and back", () => {
		// (Theirs pull up in their places round the arc, all at once, at 3 s.)
		for (const { b, o } of run(
			LANES.map((y) => ({ x: 34, y })),
			6,
			undefined,
			undefined,
			61,
		)) {
			// (Not the man on the ball: he goes as it goes.)
			if (b.man === 13) {
				continue;
			}
			const pace = o.at.slice(1).map((b, k) => {
				const a = o.at[k]!;
				return Math.hypot(b.x - a.x, b.y - a.y) / STEP_S;
			});
			const eased = pace.findIndex((v, k) => k > 2 / STEP_S && v < 3);
			assert.isAbove(eased, 0);
			assert.isBelow(Math.max(...pace.slice(eased)), 4);
			// (Nor ever back out the way he came in.)
			const end = o.at.at(-1)!;
			assert.isBelow(Math.max(...o.at.map((p) => p.x)) - end.x, 1);
		}
	});

	test("nobody jumps, or runs faster than a man can", () => {
		for (const { o } of run(bunch, 4)) {
			for (let k = 1; k < o.at.length; k++) {
				const a = o.at[k - 1]!;
				const b = o.at[k]!;
				assert.isBelow(Math.hypot(b.x - a.x, b.y - a.y) / STEP_S, 27);
			}
		}
	});

	test("run out past the baseline, he comes back in on his own legs", () => {
		const [out] = run([{ x: -6, y: 20 }, ...bunch.slice(1)], 3);
		const at = out!.o.at;
		for (let k = 1; k < at.length; k++) {
			assert.isBelow(Math.abs(at[k]!.x - at[k - 1]!.x) / STEP_S, 27);
		}
		assert.isAbove(at.at(-1)!.x, 0);
	});

	test("something of his to do on the way: he is there for it", () => {
		const at = { x: 60, y: 40 };
		const k = Math.round(4 / STEP_S);
		const five = run(bunch, 4, (i) => (i === 4 ? [{ k, at }] : []));
		const p = five[4]!.p;
		assert.isBelow(Math.hypot(p.x - at.x, p.y - at.y), 2);
	});

	test("the other way from his man, a long way off: off in time, not flying there", () => {
		const at = { x: 88, y: 6 };
		const k = Math.round(7 / STEP_S);
		const five = run(bunch, 7, (i) => (i === 0 ? [{ k, at }] : []));
		const way = five[0]!.o.at;
		assert.isBelow(Math.hypot(way.at(-1)!.x - at.x, way.at(-1)!.y - at.y), 2);
		for (let i = 1; i < way.length; i++) {
			const a = way[i - 1]!;
			const b = way[i]!;
			assert.isBelow(Math.hypot(b.x - a.x, b.y - a.y) / STEP_S, 27);
		}
	});

	test("the ball coming at the rim with nobody in its way: one of them steps up", () => {
		const D = (k: number) => ({ x: 62 + 16 * k * STEP_S, y: 25 });
		const far = { at: () => ({ x: 70, y: 5 }) };
		const trip: Trip = {
			won: 0,
			till: Infinity,
			rim,
			theirs: [{ at: D }, far],
			manAt: (pid) => (pid === 11 ? { at: D } : far),
			later: (pid, k, n) => (pid === 11 ? D(k + n) : far.at()),
			holder: () => 11,
			to: () => undefined,
			hands: () => ({ held: 1, air: 0 }),
			ball: D,
		};
		const back = (pid: number, man: number, p: Pt) => ({
			b: {
				pid,
				me: defenderOf(pid, undefined, bodyOf(undefined)),
				man,
				threat: threatOf(undefined),
				from: 0,
				due: [],
				how: new Map(),
			} satisfies Backer,
			o: { at: [p] },
		});
		// (His own man beaten, behind him; the other off a man in the corner.)
		const five = [back(1, 11, { x: 60, y: 27 }), back(2, 12, { x: 80, y: 17 })];
		assert.equal(helpBack(five, trip, 10, undefined).helper, 2);
	});

	test("whoever is there takes the man with the ball, and the man left takes his", () => {
		// (The ball up the middle, its man still behind it; the man on the wing
		// has nobody near his own.)
		const their = [
			{ x: 60, y: 25 },
			{ x: 40, y: 8 },
			{ x: 70, y: 45 },
			{ x: 72, y: 5 },
			{ x: 85, y: 20 },
		];
		const ours = [
			{ x: 42, y: 14 },
			{ x: 68, y: 24 },
			{ x: 76, y: 40 },
			{ x: 78, y: 9 },
			{ x: 87, y: 22 },
		];
		const theirs = their.map((p) => ({ at: () => p }));
		const trip: Trip = {
			won: 0,
			till: Infinity,
			rim,
			theirs,
			manAt: (pid) => theirs[pid - 11],
			later: (pid) => their[pid - 11],
			holder: () => 11,
			to: () => undefined,
			hands: () => ({ held: 1, air: 0 }),
			ball: () => their[0],
		};
		const five = ours.map((p, i) => ({
			b: {
				pid: i + 1,
				me: defenderOf(i + 1, undefined, bodyOf(undefined)),
				man: 11 + i,
				threat: threatOf(undefined),
				from: 0,
				due: [],
				how: new Map(),
			} as Backer,
			o: { at: [p] },
		}));
		let was: Trade | undefined;
		for (let k = 1; k <= 3; k++) {
			was = tradeMen(five, trip, k, was);
		}
		// (Not on a moment's look.)
		assert.deepEqual(
			five.map((m) => m.b.man),
			[11, 12, 13, 14, 15],
		);
		for (let k = 4; k <= 12; k++) {
			was = tradeMen(five, trip, k, was);
		}
		assert.deepEqual(
			five.map((m) => m.b.man),
			[12, 11, 13, 14, 15],
		);
	});
});
