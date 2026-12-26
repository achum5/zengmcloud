import { afterAll, assert, beforeAll, describe, test } from "vitest";
import {
	armsDrawn,
	bodyPoint,
	evalBall,
	evalPlayer,
	filmTold,
	poseOf,
	withBody,
} from "../evaluate.ts";
import { bodyOf, skeleton } from "../poses.ts";
import { compileStaged } from "../director.ts";
import { partsOf } from "../parts.ts";
import { fakeGame, gidOf } from "../testGame.ts";
import { type FilmChain, FILM_MS, stepsOn } from "./chain.ts";
import { allOf, choosing, FACINGS, type FilmPath, PAD } from "./choose.ts";
import { filmForTests } from "./forTests.ts";
import { FILM_HZ, FOOT_N, SAID_N } from "./library.ts";
import { filmIn, setFilm } from "./load.ts";

// MEN GOING AS REAL MEN ON FILM DID (see library.ts, choose.ts, chain.ts).

beforeAll(async () => {
	await filmForTests();
});
afterAll(() => {
	setFilm(undefined);
});

// A way over the floor, told a frame at a time (typical feet, his left the
// left): off to a run, round to his left, and up to a stop.
const wayOf = (n: number, side: 1 | -1): FilmPath => {
	const m = n + 2 * PAD;
	const none = () => new Float64Array(m);
	const p: FilmPath = {
		n,
		x: none(),
		y: none(),
		yaw: none(),
		hoopF: none(),
		hoopS: none(),
		low: none(),
		lowBy: none(),
		ball: new Uint8Array(m),
		beat: none(),
		goal: none(),
		line: none(),
		told: none().fill(1),
		lean: new Float64Array(none().length * FACINGS).fill(90),
	};
	let [x, y, yaw] = [0, 0, 0];
	for (let i = 0; i < m; i++) {
		const u = (i - PAD) / n;
		const pace = 14 * Math.max(0, Math.min(1, 6 * u, 5 * (1 - u)));
		yaw += (side * (u > 0.4 && u < 0.7 ? 1.4 : 0)) / FILM_HZ;
		x += (pace * Math.cos(yaw)) / FILM_HZ;
		y += (pace * Math.sin(yaw)) / FILM_HZ;
		p.x[i] = x;
		p.y[i] = y;
		p.yaw[i] = yaw;
	}
	return p;
};

describe("3D: men as filmed", () => {
	test("the film is all there", () => {
		const lib = filmIn()!;
		assert.isAbove(lib.n, 10_000);
		assert.strictEqual(lib.say.length, lib.n * SAID_N);
		assert.strictEqual(lib.foot.length, lib.n * 2 * FOOT_N);
		// (Each frame once in the order they are looked through.)
		assert.deepEqual(
			[...lib.order].toSorted((a, b) => a - b),
			Array.from({ length: lib.n }, (_, i) => i),
		);
		let down = 0;
		for (let i = 0; i < lib.n; i++) {
			assert.strictEqual(lib.order[lib.place[i]!], i);
			down += lib.down[i]! ? 1 : 0;
		}
		assert.isAbove(down / lib.n, 0.6);
	});

	test("a way round to the left is a way round to the right in a mirror", () => {
		const lib = filmIn()!;
		const left = allOf(choosing(lib, wayOf(120, 1)));
		const right = allOf(choosing(lib, wayOf(120, -1)));
		assert.closeTo(left.cost, right.cost, 0.02 * left.cost);
		// (And the same each time it is asked.)
		assert.deepEqual(allOf(choosing(lib, wayOf(120, 1))).at, left.at);
	});

	test("running, his feet come down in turn", () => {
		const lib = filmIn()!;
		const p = wayOf(120, 1);
		const { at } = allOf(choosing(lib, p));
		const ch: FilmChain = {
			from: 0,
			to: 119 * FILM_MS,
			t0: 0,
			n: 120,
			size: 1,
			at: [],
			film: [],
		};
		for (let i = 0; i < 120; i++) {
			if (i === 0 || at[i] !== at[i - 1]! + 1) {
				ch.at.push(i);
				ch.film.push(at[i]!);
			}
		}
		const steps = stepsOn(lib, ch, (half, him) => {
			const i = PAD + (half >> 1);
			him.x = p.x[i]!;
			him.y = -p.y[i]!;
			him.yaw = -p.yaw[i]!;
		});
		const downs = steps
			.flatMap((s, foot) => s.map((q) => ({ foot, t0: q.t0 })))
			.filter(({ t0 }) => t0 > 2000 && t0 < 6000)
			.toSorted((a, b) => a.t0 - b.t0);
		// (Some 3 to 4 of them a second.)
		assert.isAbove(downs.length / 4, 2.2);
		assert.isBelow(downs.length / 4, 5.5);
		const again = downs.filter(
			(d, i) => i > 0 && d.foot === downs[i - 1]!.foot,
		);
		assert.isAtMost(again.length, 1);
	});

	// (A game's opening part, its men by film or not.)
	const openingOf = (film?: boolean) => {
		const game = fakeGame("film", 30);
		// (Rated, as the possession sim's men are: each his own way of going.)
		const players = game.players.map((p, i) => ({
			...p,
			ratings: {
				hgt: 20 + 13 * (i % 6),
				spd: 50 + 7 * (i % 5),
				jmp: 45 + 5 * (i % 7),
				stre: 40 + 6 * (i % 6),
				diq: 45 + 8 * (i % 4),
				oiq: 45 + 6 * (i % 5),
			},
		}));
		return compileStaged({
			...game,
			players,
			gid: gidOf("film"),
			step: true,
			possession: true,
			film,
			part: partsOf(game.events)[0],
			last: false,
		});
	};
	let staged: ReturnType<typeof compileStaged> | undefined;
	const opening = () => (staged ??= openingOf(true));

	test("a game that does not go by film is the same with it there or not", async () => {
		const body = bodyOf();
		const drawn = () => {
			const tl = openingOf();
			const out: number[] = [];
			for (let t = 20_000; t < Math.min(tl.end, 60_000); t += 500) {
				for (const { pid } of tl.tracks.values()) {
					const st = evalPlayer(tl, pid, t);
					if (st.shown) {
						const sk = armsDrawn(withBody(st, body), body, poseOf(st));
						for (const l of [sk.armR, sk.armL, sk.legR, sk.legL]) {
							const { x, y, z } = bodyPoint(st, l.end);
							out.push(x, y, z);
						}
					}
				}
			}
			return out;
		};
		const there = drawn();
		setFilm(undefined);
		const none = drawn();
		await filmForTests();
		assert.isAbove(there.length, 1000);
		assert.deepEqual(there, none);
	}, 60_000);

	test("off the ball a man goes as filmed, and his foot that is down stays down", () => {
		const tl = opening();
		const body = bodyOf();
		let shown = 0;
		let filmed = 0;
		let slid = 0;
		let on = 0;
		for (const tr of tl.tracks.values()) {
			if (!tl.gaits?.has(tr.pid)) {
				continue;
			}
			let prev: { x: number; y: number; down: boolean }[] | undefined;
			for (let t = 20_000; t < Math.min(tl.end, 80_000); t += 40) {
				const st = evalPlayer(tl, tr.pid, t);
				if (!st.shown) {
					prev = undefined;
					continue;
				}
				shown++;
				const { film } = filmTold(tl, tr.pid, t);
				// (Easing into it and out of it, his feet are half his own.)
				if (!film || t < film.from + 300 || t > film.to - 300) {
					prev = undefined;
					continue;
				}
				filmed++;
				const me = withBody(st, body);
				const sk = skeleton(body, poseOf(me));
				const feet = [sk.legR, sk.legL].map((leg, i) => ({
					...bodyPoint(me, leg.tip ?? leg.end),
					down: me.feet?.[i]?.down === true,
				}));
				if (prev) {
					for (const [i, f] of feet.entries()) {
						const p = prev[i]!;
						if (f.down && p.down) {
							on++;
							slid += Math.hypot(f.x - p.x, f.y - p.y) / 0.04 > 2 ? 1 : 0;
						}
					}
				}
				prev = feet;
			}
		}
		assert.isAbove(filmed / shown, 0.4);
		assert.isAbove(on, 500);
		assert.isBelow(slid / on, 0.05);
	}, 60_000);

	test("a jump shot is let go up over his head, his arms still on their way up", () => {
		const tl = opening();
		const body = bodyOf();
		let shots = 0;
		for (const seg of tl.ball) {
			if (seg.kind !== "fly" || !("pid" in seg.from) || "pid" in seg.to) {
				continue;
			}
			const { pid } = seg.from;
			const at = (ms: number) => {
				const st = evalPlayer(tl, pid, seg.t0 + ms);
				const sk = armsDrawn(withBody(st, body), body, poseOf(st));
				const arms = [sk.armR, sk.armL].map(
					(a) => bodyPoint(st, a.end).z - bodyPoint(st, a.root).z,
				);
				return { st, up: Math.max(...arms), head: bodyPoint(st, sk.head).z };
			};
			const go = at(-5);
			if (!go.st.shown || !go.st.goes?.shot) {
				continue;
			}
			shots++;
			assert.isAbove(go.up, 1);
			assert.isAbove(go.up, at(-120).up - 0.35);
			assert.isAbove(evalBall(tl, seg.t0 - 5, () => body)!.z, go.head);
		}
		assert.isAbove(shots, 0);
	}, 60_000);
});
