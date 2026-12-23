import { assert, describe, test } from "vitest";
import {
	chairsFor,
	firstChairs,
	FROM_THE_START,
	homeChairs,
	pickChair,
} from "./benchChairs.ts";
import { compileCourt } from "./director.ts";
import { evalPlayer, shownAt } from "./evaluate.ts";
import { BENCH_SEATS, seatSpot, type Side, standSpot } from "./geometry.ts";
import { benchStates } from "./scene.ts";
import { fakeGame, stepped } from "./testGame.ts";

// WHICH CHAIR EACH MAN SITS IN (see benchChairs.ts): with a roster longer
// than the bench, the men past the end of it were all sat in its last chair,
// one inside the other.

const rosterOf = (men: number) =>
	([0, 1] as const).flatMap((team: Side) =>
		Array.from({ length: men }, (_, j) => ({ pid: team * 100 + j, team })),
	);

test("chairs enough: every man in his own, in roster order", () => {
	const roster = rosterOf(BENCH_SEATS);
	const on = new Set([0, 1, 2, 3, 4, 100, 101, 102, 103, 104]);
	const first = firstChairs(roster, (pid) => on.has(pid));
	const home = homeChairs(roster);
	for (const p of roster) {
		assert.strictEqual(first.get(p.pid), home.get(p.pid));
		assert.strictEqual(home.get(p.pid), p.pid % 100);
	}
});

test("a long roster: everybody off the floor in a chair of his own", () => {
	for (const men of [16, 17, 20]) {
		const roster = rosterOf(men);
		const on = new Set([0, 3, 6, 9, 12, 100, 101, 102, 103, 104]);
		const first = firstChairs(roster, (pid) => on.has(pid));
		for (const team of [0, 1] as const) {
			const sat = roster.filter((p) => p.team === team && !on.has(p.pid));
			const chairs = sat.map((p) => first.get(p.pid));
			for (const k of chairs) {
				assert.isDefined(k);
				assert.isBelow(k!, BENCH_SEATS);
			}
			assert.strictEqual(new Set(chairs).size, sat.length, `${men}`);
			// (Those with chairs of their own in them.)
			for (const p of sat) {
				if (p.pid % 100 < BENCH_SEATS) {
					assert.strictEqual(first.get(p.pid), p.pid % 100);
				}
			}
			// (And nobody on the floor down for a chair somebody is sat in.)
			for (const p of roster) {
				if (p.team === team && on.has(p.pid) && first.has(p.pid)) {
					assert.notInclude(chairs, first.get(p.pid));
				}
			}
		}
	}
	// (More off the floor than there are chairs: the last of them with none.)
	const roster = rosterOf(BENCH_SEATS + 7);
	const first = firstChairs(roster, (pid) => pid % 100 < 5);
	const sat = roster.filter((p) => p.team === 0 && p.pid % 100 >= 5);
	assert.strictEqual(sat.filter((p) => first.has(p.pid)).length, BENCH_SEATS);
});

test("back to the bench: his chair, his own, or the nearest empty one", () => {
	assert.strictEqual(pickChair(3, 7, new Set([7])), 3);
	assert.strictEqual(pickChair(3, 7, new Set([3])), 7);
	assert.strictEqual(pickChair(undefined, 7, new Set([7, 6])), 8);
	assert.strictEqual(pickChair(undefined, 16, new Set([14, 13])), 12);
	assert.strictEqual(
		pickChair(2, 2, new Set(Array.from({ length: BENCH_SEATS }, (_, k) => k))),
		undefined,
	);
});

// A whole game with long rosters, the men subbed in and out at random: at
// every moment nobody on a bench is in a chair somebody else is in, or
// anywhere near on top of anybody - sat, up for a play, slapping hands,
// talking, greeting a man back, round a huddle - and each man subbed out
// walks to the chair the picture sits him in.
describe("3D: a long roster on the bench", () => {
	for (const men of [8, 17, 21]) {
		test(`${men} men a team`, () => {
			const { events, players } = fakeGame(`chairs ${men}`, 70, undefined, men);
			const tl = compileCourt({ events, players, gid: 7, step: stepped });
			const roster = players.map((p) => ({ pid: p.pid, team: p.team }));
			const home = homeChairs(roster);
			// (8 a team: everybody in his own chair all game, as ever - till he
			// is off to the locker room, the game over.)
			if (men <= BENCH_SEATS) {
				for (const c of tl.chairs ?? []) {
					if (c.chair === undefined) {
						assert.isAbove(c.t, tl.beats.at(-1)!.actionStart);
						continue;
					}
					assert.strictEqual(c.t, FROM_THE_START);
					assert.strictEqual(c.chair, home.get(c.pid));
				}
			} else {
				assert.isAbove(
					(tl.chairs ?? []).filter((c) => c.t !== FROM_THE_START).length,
					0,
				);
			}
			const chairs = chairsFor(tl, roster, new Set());
			for (const sd of tl.sitDowns ?? []) {
				const k = chairs.at(sd.pid, sd.t);
				assert.isDefined(k, `${sd.pid} at ${sd.t}`);
				const at = evalPlayer(tl, sd.pid, sd.t - 1);
				// (Stood in front of it.)
				const seat = standSpot(seatSpot(sd.team, k!));
				assert.isBelow(Math.hypot(at.x - seat.x, at.y - seat.y), 0.6);
			}
			// (Every second, and closely round each man back to the bench and
			// each down at the table.)
			const times = new Set<number>();
			for (let t = 0; t < tl.end; t += 1000) {
				times.add(t);
			}
			for (const sd of tl.sitDowns ?? []) {
				for (const dt of [-1500, -500, 0, 300, 800, 1500, 2500, 4000, 6000]) {
					times.add(Math.round(sd.t + dt));
				}
			}
			for (const h of tl.huddles ?? []) {
				for (let t = h.called; t < h.t1 + 14_000; t += 200) {
					times.add(Math.round(t));
				}
			}
			for (const c of tl.checkIns ?? []) {
				for (const t of [
					c.t0,
					c.t0 + 400,
					c.kneel - 800,
					c.kneel,
					c.strip,
					c.t1,
				]) {
					times.add(Math.round(t));
				}
			}
			let closest = Infinity;
			let where = "";
			for (const t of [...times].sort((a, b) => a - b)) {
				const onFloor = new Set(
					[...tl.tracks.keys()].filter((pid) => shownAt(tl, pid, t)),
				);
				const bench = benchStates(
					{ tl, roster, now: t, moment: { t } },
					onFloor,
				).map((b) => b.st);
				// (And the men on their way to their chairs and up out of them.)
				const near = [...onFloor]
					.map((pid) => evalPlayer(tl, pid, t))
					.filter((p) => p.y < -4);
				const all = [...bench, ...near];
				// (Each chair: one man at most.)
				for (const team of [0, 1] as const) {
					const sat = roster
						.filter((p) => p.team === team && !onFloor.has(p.pid))
						.map((p) => chairs.at(p.pid, t))
						.filter((k) => k !== undefined);
					assert.strictEqual(new Set(sat).size, sat.length, `t ${t}`);
				}
				for (let a = 0; a < bench.length; a++) {
					for (let b = a + 1; b < all.length; b++) {
						const A = bench[a]!;
						const B = all[b]!;
						const d = Math.hypot(A.x - B.x, A.y - B.y);
						if (d < closest) {
							closest = d;
							where = `t ${t}: ${A.pid} ${A.anim} (${A.x.toFixed(1)}, ${A.y.toFixed(1)}), ${B.pid} ${B.anim} (${B.x.toFixed(1)}, ${B.y.toFixed(1)})`;
						}
					}
				}
			}
			// (Middle to middle: no nearer than shoulders brushed on the way by.)
			assert.isAbove(closest, 0.85, where);
		}, 600_000);
	}
});
