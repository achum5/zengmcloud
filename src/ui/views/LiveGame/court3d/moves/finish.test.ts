import { afterAll, beforeAll, describe, expect, test } from "vitest";
import {
	bodyPoint,
	evalBall,
	evalPlayer,
	holdOf,
	poseOf,
	withBody,
} from "../evaluate.ts";
import {
	ANIMS,
	bodyOf,
	dunkKeysOf,
	keyedSmooth,
	LAYUPS,
	type Pose,
	skeleton,
} from "../poses.ts";
import { compile } from "../testGame.ts";
import type { CourtTimeline } from "../director.ts";
import {
	dunkFor,
	filmTurnAt,
	finishesNow,
	finishFor,
	keysOver,
	MADE,
	madeFor,
	poseAt,
	setFinishes,
	turnedAt,
	unpackFinishes,
	type Flat,
	type Struck,
} from "./finish.ts";
import { FIT } from "./fit.ts";
import { FIT_OFF, finishOf } from "./finishBake.ts";
import { unpack } from "./library.ts";

// The filmed finishes the game is served (public/img/moves/finishes.bin).
const importNode = (name: string) => import(/* @vite-ignore */ name);
const bytesOf = async (path: string): Promise<Uint8Array> => {
	const fs = await importNode("node:fs");
	const zlib = await importNode("node:zlib");
	return new Uint8Array(zlib.gunzipSync(fs.readFileSync(path)));
};

const body = bodyOf();
// The ball as it is drawn (see ballInHands.test.ts).
const drawn = (tl: CourtTimeline, t: number) => {
	const b = evalBall(tl, t, () => body);
	if (b.holder === undefined) {
		return b;
	}
	const st = withBody(evalPlayer(tl, b.holder, t), body);
	return st.holding ? bodyPoint(st, holdOf(st, body, poseOf(st)).ball) : b;
};

const SPAN = {
	off: 0.24,
	release: 0.6,
	land: 0.93,
	ms: 1009,
	up: 363,
	down: 333,
};

describe("finishes at the rim from film", () => {
	beforeAll(async () => {
		setFinishes(unpackFinishes(await bytesOf("public/img/moves/finishes.bin")));
	});
	afterAll(() => setFinishes([]));

	// Worked out ahead from the filmed men kept beside it (tools/
	// court3d-finishes/film.bin): still so for the game's man as he is now.
	// Fails when his bones, or how he is fitted, have changed: work them out
	// again (finishes.tool.test.ts).
	test("still as the filmed men have it", { timeout: 60_000 }, async () => {
		const film = unpack(
			(await bytesOf("tools/court3d-finishes/film.bin")).buffer as ArrayBuffer,
		);
		// (Those fitted whole are kept as they are: tools/court3d-finishes.)
		const now = finishesNow().filter((f) => !f.whole);
		expect(now.map((f) => f.name)).toEqual(film.map((m) => m.name));
		expect(now.length).toBeGreaterThan(0);
		for (const k of [0, now.length - 1]) {
			const { fit, fin } = finishOf(film[k]!);
			expect(fit).toBeLessThan(FIT_OFF);
			fin.at.forEach((_, i) => {
				const a = poseAt(fin, i);
				const b = poseAt(now[k]!, i);
				for (const f of FIT) {
					expect(Math.abs(a[f] - b[f])).toBeLessThan(1);
				}
			});
		}
	});

	// Not all alike: finishes of the same man, the same way in, go up off
	// more than a few of the filmed ones - and one of his is the same every
	// time it is drawn.
	test("a different one from one time to the next", () => {
		const span = SPAN;
		const seen = new Set<string>();
		for (let d = 0.01; d < 1; d += 0.02) {
			const a = finishFor("layup", span, 12, d);
			expect(a).toBeDefined();
			expect(a).toEqual(finishFor("layup", span, 12, d));
			seen.add(a!.turn.map(([, x]) => x.toFixed(3)).join());
		}
		expect(seen.size).toBeGreaterThan(5);
	});

	// A floater or a hook is one of the real men's who shot one, and who went up for
	// it off the same feet: both of them, or the one.
	test("a floater, a hook: off the feet he goes up off", () => {
		const all = finishesNow();
		const span = { ...SPAN, up: 180, down: 280 };
		try {
			for (const [anim, sort] of [
				["floater", "float"],
				["hook", "hook"],
			] as const) {
				for (const two of [true, false]) {
					const pick = (d: number) =>
						finishFor(
							anim,
							span,
							two ? 3 : 7,
							d,
							undefined,
							undefined,
							undefined,
							two,
						);
					const seen = new Set<string>();
					for (let d = 0.02; d < 1; d += 0.05) {
						seen.add(
							pick(d)!
								.turn.map(([, x]) => x.toFixed(3))
								.join(),
						);
					}
					expect(seen.size).toBeGreaterThan(1);
					setFinishes(
						all.filter((f) => f.sort !== sort || (f.feet === "two") !== two),
					);
					expect(pick(0.5)).toBeUndefined();
					setFinishes(all);
				}
			}
		} finally {
			setFinishes(all);
		}
	});

	// A floater or a hook, there being no film of one: a body made for him out
	// of two filmed men's, a new one each time, the arm he shoots with the
	// shot's own as it goes - and down again after it, not held up there.
	test("one made for a shot there is no film of", () => {
		for (const anim of MADE.keys()) {
			const move = ANIMS[anim];
			const own = move.kind === "act" ? move.keys : [];
			const atRelease = keyedSmooth(own, SPAN.release);
			const seen = new Set<string>();
			let dropped = 0;
			let n = 0;
			for (let d = 0.01; d < 1; d += 0.02) {
				const film = madeFor(anim, SPAN, 12, 0.4, d)!;
				expect(film).toEqual(madeFor(anim, SPAN, 12, 0.4, d));
				seen.add(film.turn.map(([, x]) => x.toFixed(3)).join());
				expect(film.keys[0]![0]).toBe(0);
				expect(film.keys.at(-1)![0]).toBe(1);
				const q = film.keys.find(([u]) => Math.abs(u - SPAN.release) < 1e-9)!;
				expect(q[1].shN).toBeCloseTo(atRelease.shN, 0);
				expect(q[1].elN).toBeCloseTo(atRelease.elN, 0);
				const handAt = (u: number) =>
					skeleton(body, keyedSmooth(film.keys, u)).armR.end.u;
				dropped += handAt(SPAN.land) < handAt(SPAN.release) - 1 ? 1 : 0;
				n += 1;
			}
			expect(seen.size).toBeGreaterThan(40);
			expect(dropped / n).toBeGreaterThan(0.8);
		}
	});

	// Dunks: every kind the game throws down (off one foot or both, one hand or
	// both on it, hung on or not) made out of filmed ones - no two men's alike,
	// nor two of one man's, and his own two nearer one another than another
	// man's is.
	test("a dunk of his own, out of real ones", () => {
		const bones = (q: Pose) => {
			const { chest, legR, legL, armR, armL } = skeleton(body, q);
			return [
				chest,
				...[legR, legL, armR, armL].flatMap((l) => [l.mid, l.end]),
			];
		};
		const off = (a: Pose, b: Pose) => {
			const y = bones(b);
			const each = bones(a).map((p, i) =>
				Math.hypot(p.f - y[i]!.f, p.s - y[i]!.s, p.u - y[i]!.u),
			);
			return each.reduce((s, d) => s + d, 0) / each.length;
		};
		let his = 0;
		let others = 0;
		for (const anim of ["dunk", "dunk1"] as const) {
			for (const one of [true, false]) {
				for (const hung of [true, false]) {
					const span = { ...SPAN, ...(hung ? { free: 0.72 } : {}) };
					const own = dunkKeysOf(anim, one, hung);
					const made = (who: number, draw: number) =>
						dunkFor(anim, span, 12, who, draw, own)!;
					const men = [0.05, 0.2, 0.35, 0.5, 0.65, 0.8, 0.95].map((who) =>
						[0.1, 0.4, 0.7].map((draw) => made(who, draw)),
					);
					expect(made(0.2, 0.4)).toEqual(men[1]![1]);
					const at = (k: number, d: number) =>
						keyedSmooth(men[k]![d]!.keys, 0.45);
					for (let k = 0; k < men.length; k++) {
						const next = (k + 3) % men.length;
						his += off(at(k, 0), at(k, 1)) + off(at(k, 1), at(k, 2));
						others += off(at(k, 0), at(next, 1)) + off(at(k, 1), at(next, 2));
						for (const film of men[k]!) {
							expect(film.keys[0]![0]).toBe(0);
							expect(film.keys.at(-1)![0]).toBe(1);
							// (His hand up at the rim, as far off it as he can be moved.)
							const { f, s, u } = film.over!;
							expect(Math.hypot(f, s)).toBeLessThan(3.5);
							expect(Math.abs(u)).toBeLessThan(2);
						}
					}
				}
			}
		}
		const n = 2 * 2 * 2 * 7 * 2;
		expect(his / n).toBeGreaterThan(0.1);
		expect(others / n).toBeGreaterThan(0.4);
		expect(others).toBeGreaterThan(his * 1.2);
	});

	// Laid over an act: the whole of it, start to end, turned from the way
	// he went in to it and back round to square by the time he is down.
	test("laid over the act, square at either end", () => {
		const span = SPAN;
		for (const fin of finishesNow()) {
			const film = keysOver(fin, span);
			expect(film.keys[0]![0]).toBe(0);
			expect(film.keys.at(-1)![0]).toBe(1);
			for (let k = 1; k < film.keys.length; k++) {
				expect(film.keys[k]![0]).toBeGreaterThan(film.keys[k - 1]![0]);
			}
			expect(filmTurnAt(film, 0)).toBe(0);
			// (A whole one a little way round yet, and that let go of as he goes
			// on out of it: see Film round.)
			const round = fin.whole ? 0.75 : 0;
			expect(Math.abs(filmTurnAt(film, span.land))).toBeLessThan(0.15 + round);
			expect(filmTurnAt(film, 1)).toBe(film.round ?? 0);
			expect(Math.abs(film.round ?? 0)).toBeLessThanOrEqual(round);
			expect(film.tail !== undefined).toBe(fin.whole === true);
			// (And turned as he lets it go as far as the filmed man was.)
			const k = fin.at.findIndex((i) => i >= fin.marks.release);
			expect(
				Math.abs(filmTurnAt(film, span.release) - turnedAt(fin, k)),
			).toBeLessThan(0.1);
		}
	});

	// A dunk he hangs on the rim: the filmed man's hands come off it just as
	// his do - the film's time on the rim stretched or squeezed to the act's
	// - and he is off the floor, throws it down and lands as the act has it.
	test("a dunk laid over the act, hung on the rim as long as it is", () => {
		const span = {
			off: 0.16,
			release: 0.445,
			free: 0.62,
			land: 0.85,
			ms: 1750,
			up: 499,
			down: 709,
		};
		const dunks = finishesNow().filter(
			(f) => f.kind === "dunk" && f.marks.free !== undefined,
		);
		expect(dunks.length).toBeGreaterThan(0);
		for (const fin of dunks) {
			const film = keysOver(fin, span);
			const { marks } = fin;
			for (const [mark, u] of [
				["off", span.off],
				["release", span.release],
				["free", span.free],
				["land", span.land],
			] as const) {
				// (The pose fitted nearest that moment of the film, where it is
				// laid: no further off than its frames are from one another.)
				let k = 0;
				for (let j = 1; j < fin.at.length; j++) {
					if (
						Math.abs(fin.at[j]! - marks[mark]!) <
						Math.abs(fin.at[k]! - marks[mark]!)
					) {
						k = j;
					}
				}
				const p = poseAt(fin, k);
				const laid = film.keys.find(([, q]) => FIT.every((f) => q[f] === p[f]));
				expect(laid).toBeDefined();
				const gap = Math.abs(fin.at[k]! - marks[mark]!) + 2;
				const near =
					mark === "off"
						? (gap * span.off) / Math.max(1, marks.off!)
						: (gap * (span.land - span.off)) /
							Math.max(1, marks.land! - marks.off!);
				expect(Math.abs(laid![0] - u)).toBeLessThan(near + 0.02);
			}
		}
	});

	// His spine over his hips, the way he went in to it: every filmed man his
	// own way - and all of them together as the act's own keys have it, not
	// back from the rim (Alex 12-11: "every player leans back every layup").
	test("leans his own way, not everybody back", () => {
		const span = SPAN;
		const spine = (
			keys: Parameters<typeof keyedSmooth>[0],
			u: number,
			a: number,
		) => {
			const k = skeleton(body, keyedSmooth(keys, u));
			const f = k.chest.f - k.pelvis.f;
			const s = k.chest.s - k.pelvis.s;
			return (
				(Math.atan2(f * Math.cos(a) + s * Math.sin(a), k.chest.u - k.pelvis.u) *
					180) /
				Math.PI
			);
		};
		const own = ANIMS.layup;
		if (own.kind !== "act") {
			throw new Error("a layup is an act");
		}
		const whole = finishesNow().filter((f) => f.whole && f.kind !== "dunk");
		expect(whole.length).toBeGreaterThan(5);
		const laidIn = (f: (typeof whole)[number]) =>
			!f.hit && f.sort !== "float" && f.sort !== "hook";
		for (let u = span.off; u <= span.land; u += 0.05) {
			let sum = 0;
			for (const fin of whole) {
				const film = keysOver(fin, span);
				const mine = spine(film.keys, u, filmTurnAt(film, u));
				// (The rare ones are the wildest of the league's, and a man hit is sent
				// back: further over. And a floater, a hook goes up over a man he leans
				// away from.)
				expect(mine).toBeGreaterThan(
					fin.rare === undefined && laidIn(fin) ? -20 : -30,
				);
				sum += laidIn(fin) ? mine : 0;
			}
			const n = whole.filter(laidIn).length;
			expect(Math.abs(sum / n - spine(own.keys, u, 0))).toBeLessThan(6);
		}
	});

	// Hit as he goes up he is a man who was hit, and the same way; nobody near him,
	// never.
	test("through contact, as men who were hit the same way", () => {
		const met = finishesNow().filter((f) => f.hit);
		expect(met.length).toBeGreaterThan(8);
		for (const fin of met) {
			expect(fin.whole).toBe(true);
			expect(Math.hypot(...fin.hit!.way)).toBeCloseTo(1, 1);
		}
		const struck = (hit?: Struck) => {
			let n = 0;
			for (let k = 0; k < 40; k++) {
				const film = finishFor(
					"layup",
					SPAN,
					12,
					(k + 0.5) / 40,
					undefined,
					hit,
				);
				expect(film).toBeDefined();
				n += film!.struck ? 1 : 0;
			}
			return n;
		};
		expect(struck()).toBe(0);
		for (const way of [
			[-1, 0],
			[-0.3, -0.9],
			[-0.2, 1],
		] as const) {
			expect(struck({ ms: 0, way })).toBe(40);
		}
		// (None who had it out the other side from where this one has the rim.)
		const draws = (rim: Flat) =>
			new Set(
				Array.from({ length: 40 }, (_, k) =>
					JSON.stringify(
						finishFor(
							"layup",
							SPAN,
							12,
							(k + 0.5) / 40,
							undefined,
							{ ms: 0, way: [-1, 0] },
							rim,
						)!.keys[3],
					),
				),
			);
		const right = draws([1, -4]);
		const ahead = draws([5, 1]);
		expect([...right].some((q) => !ahead.has(q))).toBe(true);
		// (Not till the ball has gone: what that does to him comes after.)
		expect(struck({ ms: SPAN.up + 200, way: [-1, 0] })).toBe(0);
	});

	// In a game: finishes that go the way a filmed one does play it (a scoop
	// or a clutch layup too, where one goes its way), those none does their
	// own keys; and through each filmed one the ball as drawn never jumps.
	test("played in a game, the ball in his hand", { timeout: 120_000 }, () => {
		const { tl } = compile("film", 90);
		const film = new Map<string, number>();
		let worst = 0;
		for (const tr of tl.tracks.values()) {
			for (const a of tr.acts) {
				const finish = (LAYUPS.has(a.anim) && a.jump) || (a.rim && a.zKeys);
				if (!finish || a.quiet || a.flash) {
					continue;
				}
				const mid = evalPlayer(tl, tr.pid, a.t0 + (a.t1 - a.t0) * 0.45);
				if (!mid.keys) {
					continue;
				}
				const kind = a.rim ? "a dunk" : mid.anim;
				film.set(kind, (film.get(kind) ?? 0) + 1);
				let was = drawn(tl, a.t0);
				for (let t = a.t0 + 16; t <= a.t1; t += 16) {
					const now = drawn(tl, t);
					worst = Math.max(
						worst,
						Math.hypot(now.x - was.x, now.y - was.y, now.z - was.z),
					);
					was = now;
				}
			}
		}
		expect(film.get("layup") ?? 0).toBeGreaterThan(0);
		expect(film.get("a dunk") ?? 0).toBeGreaterThan(0);
		expect(worst).toBeLessThan(1);
	});
});
