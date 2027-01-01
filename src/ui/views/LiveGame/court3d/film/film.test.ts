import { afterAll, assert, beforeAll, describe, test } from "vitest";
import {
	armsDrawn,
	ballTold,
	bodyPoint,
	chainsOver,
	evalBall,
	evalPlayer,
	filmTold,
	poseOf,
	withBody,
} from "../evaluate.ts";
import { bodyOf, JUMPER, skeleton } from "../poses.ts";
import { compileStaged } from "../director.ts";
import { partsOf } from "../parts.ts";
import { startsOf } from "../starts.ts";
import { withStarts } from "../startsKept.ts";
import { fakeGame, gidOf } from "../testGame.ts";
import { type FilmChain, FILM_MS, stepsOn, turnedAt } from "./chain.ts";
import { chosen, PAD } from "./choose.ts";
import { filmForTests, wayOf } from "./forTests.ts";
import {
	BEATS,
	FOOT_N,
	FREE_FROM,
	FREE_PER,
	isFree,
	SAID_N,
} from "./library.ts";
import { filmIn, setFilm } from "./load.ts";

// MEN GOING AS REAL MEN ON FILM DID (see library.ts, choose.ts, chain.ts).

beforeAll(async () => {
	await filmForTests();
});
afterAll(() => {
	setFilm(undefined);
});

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
		const left = chosen(lib, wayOf(120, 1));
		const right = chosen(lib, wayOf(120, -1));
		assert.closeTo(left.cost, right.cost, 0.02 * left.cost);
		// (And the same each time it is asked.)
		assert.deepEqual(chosen(lib, wayOf(120, 1)).at, left.at);
	});

	test("running, his feet come down in turn", () => {
		const lib = filmIn()!;
		let steps = 0;
		let again = 0;
		// (A few ways he could go, and not one: which film one is given, and so
		// whether a step in it goes wrong, is luck.)
		for (const n of [120, 150, 200, 240]) {
			const p = wayOf(n, 1);
			const { at, film } = chosen(lib, p);
			const ch: FilmChain = {
				from: 0,
				to: (n - 1) * FILM_MS,
				t0: 0,
				n,
				size: 1,
				at,
				film,
			};
			const till = ch.to - 2000;
			const downs = stepsOn(lib, ch, (half, him) => {
				const i = PAD + (half >> 1);
				him.x = p.x[i]!;
				him.y = -p.y[i]!;
				him.yaw = -p.yaw[i]!;
			})
				.flatMap((s, foot) => s.map((q) => ({ foot, t0: q.t0 })))
				.filter(({ t0 }) => t0 > 2000 && t0 < till)
				.toSorted((a, b) => a.t0 - b.t0);
			// (Some 3 to 4 of them a second.)
			const a = downs.length / ((till - 2000) / 1000);
			assert.isAbove(a, 2.2);
			assert.isBelow(a, 5.5);
			steps += downs.length;
			again += downs.filter(
				(d, i) => i > 0 && d.foot === downs[i - 1]!.foot,
			).length;
		}
		assert.isBelow(again / steps, 0.12);
	});

	// (A game's opening part, its men by film or not.)
	const openingOf = (film?: boolean, seed = "film") => {
		const game = fakeGame(seed, 30);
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
			gid: gidOf(seed),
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

	test("his film and his steps as kept with the game are as worked out here", () => {
		const tl = opening();
		const body = bodyOf();
		const kept = structuredClone(tl);
		kept.keptSteps = undefined;
		withStarts(kept, structuredClone(startsOf(tl)));
		assert.isDefined(kept.keptSteps);
		const at = (of: typeof tl, pid: number, t: number) => {
			const st = withBody(evalPlayer(of, pid, t), body);
			const sk = armsDrawn(st, body, poseOf(st));
			return [sk.pelvis, sk.legR.end, sk.legL.end, sk.armR.end].map((p) =>
				bodyPoint(st, p),
			);
		};
		let n = 0;
		for (const { pid } of tl.tracks.values()) {
			for (let t = 20_000; t < Math.min(tl.end, 60_000); t += 400) {
				if (!evalPlayer(tl, pid, t).shown || !filmTold(tl, pid, t).film) {
					continue;
				}
				n++;
				const b = at(tl, pid, t);
				for (const [i, a] of at(kept, pid, t).entries()) {
					const off = Math.hypot(a.x - b[i]!.x, a.y - b[i]!.y, a.z - b[i]!.z);
					assert.isBelow(off, 0.05, `${pid} at ${t}: ${i}`);
				}
			}
		}
		assert.isAbove(n, 200);
	}, 60_000);

	// (The page locked up at the seams: the two parts' frames hardly ever fall
	// together, and the way he turned past the last of them was no number.)
	test("his film goes on from one part of a game into the next, whatever is between their frames", () => {
		const chain = (t0: number, n: number, turn: number): FilmChain => ({
			from: t0,
			to: t0 + (n - 1) * FILM_MS,
			t0,
			n,
			size: 1,
			at: [0],
			film: [0],
			turn: new Int16Array(n).fill(turn),
		});
		const a = chain(1000, 40, 100);
		for (const off of [0, 0.02, 0.4, 0.5, 0.97]) {
			const b = chain(1000 + (30 + off) * FILM_MS, 50, 300);
			const at = b.t0 + 2 * FILM_MS;
			const [both, ...rest] = chainsOver([a], [b], at);
			assert.strictEqual(rest.length, 0);
			assert.isTrue(Number.isInteger(both!.n));
			for (let t = a.from; t <= b.to + 200; t += 7) {
				assert.isTrue(Number.isFinite(turnedAt(both!, t)), `${off} ${t}`);
			}
			assert.closeTo(turnedAt(both!, b.to), turnedAt(b, b.to), 1e-3);
		}
	});

	test("his steps still on their way from the builder, everybody is shown all the same", () => {
		const tl = structuredClone(opening());
		tl.keptSteps = [];
		let n = 0;
		for (const { pid } of tl.tracks.values()) {
			for (let t = 20_000; t < Math.min(tl.end, 40_000); t += 500) {
				n += evalPlayer(tl, pid, t).shown ? 1 : 0;
				assert.isUndefined(filmTold(tl, pid, t).film);
			}
		}
		assert.isAbove(n, 200);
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

	test("a free throw is one man's on film, his the same every time: his feet on the floor, his arm up after it", () => {
		const tl = openingOf(true, "film8");
		const body = bodyOf();
		const by = new Map<number, number>();
		let shots = 0;
		for (const tr of tl.tracks.values()) {
			for (const act of tr.acts) {
				if (act.anim !== "setShot") {
					continue;
				}
				const go = act.t0 + JUMPER.release * (act.t1 - act.t0);
				const { hand, beat } = ballTold(tl, tr.pid, go);
				assert.isTrue(isFree(hand));
				assert.closeTo(beat * BEATS * FREE_PER, FREE_FROM, 0.01);
				const { film } = filmTold(tl, tr.pid, go);
				const lib = filmIn()!;
				const at = (t: number) => {
					const i = film!.at.findLastIndex((a) => a <= t);
					const j = film!.film[i]! + Math.round((t - film!.at[i]!) / FILM_MS);
					return j % lib.n;
				};
				const his = lib.end[at(go)]!;
				assert.isTrue(isFree(lib.down[at(go)]! >> 4));
				assert.strictEqual(lib.end[at(go + 500)], his);
				assert.strictEqual(by.get(tr.pid) ?? his, his);
				by.set(tr.pid, his);
				shots++;
				for (const ms of [-10, 250, 500]) {
					const st = withBody(evalPlayer(tl, tr.pid, go + ms), body);
					const sk = armsDrawn(st, body, poseOf(st));
					const top = Math.max(
						...[sk.armR, sk.armL].map((a) => bodyPoint(st, a.end).z),
					);
					assert.isAbove(top, bodyPoint(st, sk.head).z, `${ms}`);
					assert.isBelow(st.z, 0.1);
				}
			}
		}
		assert.isAbove(shots, 1);
	}, 60_000);
});
