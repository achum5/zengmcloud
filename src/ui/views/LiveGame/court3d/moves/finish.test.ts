import { afterAll, beforeAll, describe, expect, test } from "vitest";
import {
	bodyPoint,
	evalBall,
	evalPlayer,
	holdOf,
	poseOf,
	withBody,
} from "../evaluate.ts";
import { ANIMS, bodyOf, keyedSmooth, LAYUPS, skeleton } from "../poses.ts";
import { compile } from "../testGame.ts";
import type { CourtTimeline } from "../director.ts";
import { type Move, unpack } from "./library.ts";
import {
	filmTurnAt,
	finishesNow,
	finishFor,
	keysOver,
	setFinishes,
} from "./finish.ts";

// The filmed finishes the game is served (public/img/moves/finishes.bin).
const importNode = (name: string) => import(/* @vite-ignore */ name);
let served: Move[] = [];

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

describe("finishes at the rim from film", () => {
	beforeAll(async () => {
		const fs = await importNode("node:fs");
		const zlib = await importNode("node:zlib");
		const buf: Uint8Array = zlib.gunzipSync(
			fs.readFileSync("public/img/moves/finishes.bin"),
		);
		served = unpack(
			buf.buffer.slice(
				buf.byteOffset,
				buf.byteOffset + buf.byteLength,
			) as ArrayBuffer,
		);
		setFinishes(served);
	});
	afterAll(() => setFinishes(undefined));

	// Packed only if the game can follow it closely: each one in the file
	// is one it plays.
	test("every one served is played", () => {
		expect(finishesNow().length).toBe(served.length);
		expect(finishesNow().length).toBeGreaterThan(0);
	});

	// Laid over an act: the whole of it, start to end, turned from the way
	// he went in to it and back round to square by the time he is down.
	test("laid over the act, square at either end", () => {
		const span = { off: 0.24, release: 0.6, land: 0.93, ms: 1009 };
		for (const fin of finishesNow()) {
			const film = keysOver(fin, span);
			expect(film.keys[0]![0]).toBe(0);
			expect(film.keys.at(-1)![0]).toBe(1);
			for (let k = 1; k < film.keys.length; k++) {
				expect(film.keys[k]![0]).toBeGreaterThan(film.keys[k - 1]![0]);
			}
			expect(filmTurnAt(film, 0)).toBe(0);
			expect(Math.abs(filmTurnAt(film, span.land))).toBeLessThan(0.15);
			expect(filmTurnAt(film, (span.land + 1) / 2)).toBe(0);
			// (And turned in the air, as the filmed men are - those whose
			// shots' cameras could be followed round: see finishes.tool.test.)
			if (fin.turn.every((a) => Math.abs(a) < 1e-3)) {
				continue;
			}
			const most = Math.max(
				...[0.3, 0.4, 0.5, 0.6, 0.7].map((u) => Math.abs(filmTurnAt(film, u))),
			);
			expect(most).toBeGreaterThan(0.2);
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
		};
		const dunks = finishesNow().filter((f) => f.dunk);
		expect(dunks.length).toBeGreaterThan(0);
		for (const fin of dunks) {
			const film = keysOver(fin, span);
			const marks = fin.move.marks!;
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
				const laid = film.keys.find(([, q]) => q === fin.poses[k]);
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

	// He leans over his hips as the act's own keys have him, not as far back
	// as the filmed man's lean had him (turned in the air, a lean to his side
	// is a lean back from the rim - Alex 12-11: "every player leans back every
	// layup"): his spine, the way he went in to it, within a few degrees of
	// the act's own all the way up and down.
	test("leans as the act's own keys do", () => {
		const span = { off: 0.24, release: 0.6, land: 0.93, ms: 1009 };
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
		for (const anim of ["layup", "powerLayup", "fingerRoll"] as const) {
			const own = ANIMS[anim];
			const film = finishFor(anim, span, 10, 0.5);
			if (own.kind !== "act" || !film) {
				continue;
			}
			for (let u = span.off; u <= span.land; u += 0.05) {
				const mine = spine(film.keys, u, filmTurnAt(film, u));
				expect(Math.abs(mine - spine(own.keys, u, 0))).toBeLessThan(5);
			}
		}
	});

	// In a game: finishes that go the way a filmed one does play it, those
	// none does (a scoop, a clutch layup's ball down low and back up) their
	// own keys; and through each filmed one the ball as drawn never jumps.
	test("played in a game, the ball in his hand", { timeout: 120_000 }, () => {
		const { tl } = compile("film", 90);
		const film = new Map<string, number>();
		const own = new Map<string, number>();
		let worst = 0;
		for (const tr of tl.tracks.values()) {
			for (const a of tr.acts) {
				const finish = (LAYUPS.has(a.anim) && a.jump) || (a.rim && a.zKeys);
				if (!finish || a.quiet || a.flash) {
					continue;
				}
				const mid = evalPlayer(tl, tr.pid, a.t0 + (a.t1 - a.t0) * 0.45);
				const tally = mid.keys ? film : own;
				const kind = a.rim ? "a dunk" : mid.anim;
				tally.set(kind, (tally.get(kind) ?? 0) + 1);
				if (!mid.keys) {
					continue;
				}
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
		expect(film.has("scoop") || film.has("layupClutch")).toBe(false);
		expect(worst).toBeLessThan(1);
	});
});
