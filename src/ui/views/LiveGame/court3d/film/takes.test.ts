import { afterAll, assert, beforeAll, describe, test } from "vitest";
import { compileStaged } from "../director.ts";
import { evalPlayer, filmTold, floorSpotOf } from "../evaluate.ts";
import { partsOf } from "../parts.ts";
import { fakeGame, gidOf } from "../testGame.ts";
import { FILM_MS } from "./chain.ts";
import { filmForTests } from "./forTests.ts";
import { filmIn, setFilm } from "./load.ts";
import { type OnTake, takeAt, takeFrame, touchesOf } from "./takes.ts";

// A SHOT TAKEN AS ONE REAL MAN TOOK ONE, ALL OF IT (see takes.ts).

beforeAll(async () => {
	await filmForTests();
});
afterAll(() => {
	setFilm(undefined);
});

describe("3D: whole shots off film", () => {
	const SEED = "whole";
	const stagedOf = (film: boolean) => {
		const game = fakeGame(SEED, 60);
		// (Rated, as the possession sim's men are: each his own way of going, and
		// so by film.)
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
		return partsOf(game.events)
			.slice(0, 2)
			.map((part) =>
				compileStaged({
					...game,
					players,
					gid: gidOf(SEED),
					step: true,
					possession: true,
					film: film || undefined,
					part,
					last: false,
				}),
			);
	};
	let staged: ReturnType<typeof stagedOf> | undefined;
	const filmed = () => (staged ??= stagedOf(true));
	const each = () =>
		filmed().flatMap((tl) =>
			[...tl.tracks.values()].flatMap((tr) =>
				(tr.takes ?? []).map((T) => ({
					tl,
					tr,
					T,
					K: filmIn()!.head.takes![T.k]!,
				})),
			),
		);

	test("the library has them, each whole", () => {
		const lib = filmIn()!;
		const { takes } = lib.head;
		assert.isAbove(takes!.length, 30);
		for (const K of takes!) {
			const n = K.b - K.a + 1;
			assert.strictEqual(K.x.length, n);
			assert.strictEqual(K.y.length, n);
			assert.strictEqual(K.yaw.length, n);
			assert.isBelow(K.b, lib.n);
			// (In his hands, off his feet, out of his hand, down again.)
			assert.isAbove(K.off, K.has ?? K.a);
			assert.isAbove(K.go, K.off);
			assert.isAbove(K.land, K.go);
			// (All of it off where he lets it go.)
			const g = Math.round(K.go) - K.a;
			assert.isBelow(Math.hypot(K.x[g]!, K.y[g]!), 0.4);
			for (const [at] of K.floor) {
				assert.isAbove(at, K.has ?? K.a - 1);
				assert.isBelow(at, K.off);
			}
			// (Of one stretch: nobody else's film in it.)
			assert.isAtLeast(lib.end[K.a]!, K.b);
		}
	});

	test("most catches into a jump shot are one real man's, and none with film off", () => {
		const touches = filmed().reduce((n, tl) => n + touchesOf(tl).length, 0);
		assert.isAbove(touches, 4);
		assert.isAbove(each().length / touches, 0.5);
		for (const tl of stagedOf(false)) {
			for (const tr of tl.tracks.values()) {
				assert.isUndefined(tr.takes);
			}
		}
	}, 60_000);

	test("he is that one man from the run into it till after, where he was", () => {
		const at: OnTake = { x: 0, y: 0, yaw: 0 };
		for (const { tl, tr, T, K } of each()) {
			const ch = filmTold(tl, tr.pid, T.go).film!;
			let film: number | undefined;
			for (let t = T.t0 + 2 * FILM_MS; t < T.t1 - 2 * FILM_MS; t += FILM_MS) {
				// (The film he is on.)
				let s = 0;
				while (s + 1 < ch.at.length && ch.at[s + 1]! <= t) {
					s++;
				}
				const j = ch.film[s]! + (t - ch.at[s]!) / FILM_MS;
				const n = filmIn()!.n;
				assert.strictEqual(j >= n, T.left === true);
				assert.isBelow(Math.abs((j % n) - takeFrame(T, K, t)), 2.5);
				assert.isBelow(Math.abs(j - (film ?? j - 1) - 1), 1e-6);
				film = j;
				// (His way, and how he faces.)
				takeAt(T, K, t, at);
				const him = evalPlayer(tl, tr.pid, t);
				assert.isBelow(Math.hypot(him.x - at.x, him.y - at.y), 1);
				assert.isBelow(1 - Math.cos(him.yaw - at.yaw), 0.05);
			}
		}
	});

	test("he has the ball when it gets to him, and lets it go when the game has it go", () => {
		const off = stagedOf(false);
		for (const { tl, tr, T, K } of each()) {
			const go = tl.ball.findIndex((s) => s.t0 === T.go);
			const shot = tl.ball[go]!;
			assert.strictEqual(shot.kind, "fly");
			const held = tl.ball[go - 1]!;
			assert.isTrue(held.kind === "hold" && held.pid === tr.pid);
			// (On the floor as often as it was on his.)
			const has = tl.ball.findIndex((s) => s.t0 === T.has);
			if (K.has !== undefined) {
				const came = tl.ball[has - 1]!;
				assert.isTrue(came.kind === "fly" && came.t1 === T.has);
				const downs = tl.ball
					.slice(has, go)
					.filter((s) => s.kind === "hold" && s.style === "dribble").length;
				assert.strictEqual(downs, K.floor.length);
			}
			// (From the very spot, at the very moment.)
			const was = off.find((q) => (q.from ?? 0) <= T.go && q.end > T.go)!;
			const a = floorSpotOf(was.tracks.get(tr.pid)!, T.go)!;
			const b = floorSpotOf(tr, T.go)!;
			assert.isBelow(Math.hypot(a.x - b.x, a.y - b.y), 1);
		}
	}, 60_000);

	test("nobody is thrown about making room for him", () => {
		for (const { tl, T } of each()) {
			for (const tr of tl.tracks.values()) {
				if (tr.pid < 0) {
					continue;
				}
				let was: { x: number; y: number } | undefined;
				for (let t = T.t0 - 2400; t < T.t1 + 2400; t += 50) {
					const p = floorSpotOf(tr, t);
					if (p && was) {
						// (Nobody runs over 30 feet a second.)
						assert.isBelow(Math.hypot(p.x - was.x, p.y - was.y), 1.5);
					}
					was = p && { x: p.x, y: p.y };
				}
			}
		}
	});
});
