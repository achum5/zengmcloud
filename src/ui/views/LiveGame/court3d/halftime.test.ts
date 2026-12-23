import { assert, describe, test } from "vitest";
import { compileCourtPart, type CourtTimeline } from "./director.ts";
import {
	BENCH_Y,
	COURT_H,
	COURT_W,
	endX,
	type Side,
	switchedAt,
	withBaskets,
} from "./geometry.ts";
import { evalPlayer } from "./evaluate.ts";
import { inSecondHalf, mergeCourt, partsOf, type Staged } from "./parts.ts";
import { withSpots } from "./shotSpots.ts";
import { fakeGame, stepped } from "./testGame.ts";

// THE BASKETS SWITCHED AT HALFTIME (NBA rule 4, section I - see geometry.ts):
// the visitors at the left rim in the first half and the right one after it,
// the home team the other way round, overtime more of the second half - the
// benches where they were all game.

const ev = (type: string, period?: number) => ({
	type,
	...(period === undefined ? {} : { period }),
});

describe("3D: the baskets switched at halftime", () => {
	test("which parts are in the second half", () => {
		// Four quarters and an overtime: the third, fourth and overtime.
		const four = [
			ev("jumpBall"),
			ev("period", 2),
			ev("x"),
			ev("period", 3),
			ev("x"),
			ev("period", 4),
			ev("x"),
			ev("overtime", 5),
			ev("x"),
		];
		const starts = partsOf(four).map((p) => p.from);
		assert.deepEqual(starts, [0, 2, 4, 6, 8]);
		assert.deepEqual(
			starts.map((i) => inSecondHalf(four, i)),
			[false, false, true, true, true],
		);
		// Two halves: the second.
		const halves = [ev("jumpBall"), ev("period", 2), ev("x")];
		assert.deepEqual(
			partsOf(halves).map((p) => inSecondHalf(halves, p.from)),
			[false, true],
		);
		// One period (and its overtime): no halftime to switch at.
		const one = [ev("jumpBall"), ev("overtime", 2), ev("x")];
		assert.deepEqual(
			partsOf(one).map((p) => inSecondHalf(one, p.from)),
			[false, false],
		);
	});

	// A shot's flight and where it ends: the rim at the end the shooter's
	// team attacked.
	const shotEnds = (tl: CourtTimeline) => {
		const out: { team: Side; end: Side; t: number }[] = [];
		for (const s of tl.ball) {
			if (s.kind !== "fly" || !("pid" in s.from) || "pid" in s.to) {
				continue;
			}
			const to = s.to as { x: number; y: number; z?: number };
			// (Up at the iron - not the ball handed to the official under it.)
			if ((to.z ?? 0) < 8) {
				continue;
			}
			const end = ([0, 1] as const).find(
				(k) => Math.abs(to.x - endX(k)) < 3 && Math.abs(to.y - COURT_H / 2) < 3,
			);
			const team = tl.tracks.get(s.from.pid)?.team;
			if (end !== undefined && team !== undefined) {
				out.push({ team, end, t: s.t0 });
			}
		}
		return out;
	};

	test("staged a part at a time: each team at the other end after halftime", () => {
		// Three periods: the second and third the second half - each in
		// pieces (see parts.ts's partsOf).
		const { events, players } = fakeGame("halftime", 50);
		const input = { events, players, gid: 7, step: stepped };
		const parts = partsOf(events);
		// (The second half's first piece.)
		const half = parts.findIndex(
			(p, k) => k > 0 && inSecondHalf(events, p.from),
		);
		assert.isAbove(half, 1);
		let all: Staged | undefined;
		const staged: Staged[] = [];
		for (let k = 0; k < parts.length; k++) {
			const tl = withSpots(
				compileCourtPart(input, parts[k]!, k === parts.length - 1),
			);
			tl.staging = 1;
			staged.push(tl);
			all = all ? mergeCourt(all, tl) : tl;
		}
		// (Switched from the second half's start on, every piece of it.)
		for (let k = 0; k < parts.length; k++) {
			assert.strictEqual(
				staged[k]!.switchedFrom,
				k < half ? undefined : staged[half]!.from,
			);
		}
		assert.strictEqual(all!.switchedFrom, staged[half]!.from);

		// Every shot at the rim its team attacks: the visitors (display team
		// 0) the left in the first half, the right after it.
		const shots = shotEnds(all!);
		let first = 0;
		let second = 0;
		for (const s of shots) {
			const switched = switchedAt(all!, s.t);
			const want = switched ? (s.team === 0 ? 1 : 0) : s.team;
			assert.strictEqual(s.end, want, `shot at ${s.t} by ${s.team}`);
			if (switched) {
				second++;
			} else {
				first++;
			}
		}
		assert.isAbove(first, 10);
		assert.isAbove(second, 10);

		// And the ten men on the floor down at that end with the shot - the
		// defense back in front of the rim it guards, not at the other.
		let near = 0;
		let far = 0;
		for (const s of shots) {
			withBaskets(switchedAt(all!, s.t), () => {
				for (const tr of all!.tracks.values()) {
					const st = evalPlayer(all!, tr.pid, s.t);
					if (!st.shown || st.y < 0 || st.y > COURT_H) {
						continue;
					}
					if (Math.abs(st.x - endX(s.end)) < COURT_W / 2) {
						near++;
					} else {
						far++;
					}
				}
			});
		}
		assert.isAbove(near / (near + far), 0.9, `${near} near, ${far} far`);

		// The man with the ball turned the same way whoever asks: the page works
		// him out ahead between frames, no baskets set, and shows what it kept.
		let asked = 0;
		let round = 0;
		const alone = staged[half]!;
		const shown = structuredClone(alone);
		for (const [k, s] of alone.ball.entries()) {
			if (s.kind !== "hold") {
				continue;
			}
			const until = alone.ball[k + 1]?.t0 ?? s.t0;
			for (let t = s.t0; t < until; t += 200) {
				const ahead = evalPlayer(alone, s.pid, t).yaw;
				const then = withBaskets(switchedAt(shown, t), () =>
					evalPlayer(shown, s.pid, t),
				).yaw;
				asked++;
				round = Math.max(round, Math.abs(Math.sin((ahead - then) / 2)));
			}
		}
		assert.isAbove(asked, 100);
		assert.isBelow(round, 0.001);

		// The shot chart keeps each team at its first-half end all game.
		for (const sp of all!.spots ?? []) {
			const rim = sp.side === 0 ? endX(0) : endX(1);
			assert.isBelow(Math.abs(sp.x - rim), COURT_W / 2, `${sp.cursor}`);
		}

		// The benches where they were: a man checking in walks from his own,
		// the visitors' at the left end, the home team's at the right.
		for (const c of all!.checkIns ?? []) {
			const start = c.path[0]!;
			if (start.y < BENCH_Y + 3) {
				assert.strictEqual(
					start.x < COURT_W / 2 ? 0 : 1,
					c.team,
					`check-in at ${c.t1}`,
				);
			}
		}
	}, 60_000);
});
