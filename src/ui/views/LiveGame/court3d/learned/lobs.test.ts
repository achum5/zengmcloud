// Alley-oops (see lobs.ts): the engine's last pass to a man going up for a
// dunk, thrown as a lob as often as NBA ones are. Each is up over the
// passer's head, in the air as long as an NBA lob that long, and meets him
// up in his jump; and no other pass is caught up there.
import { afterAll, beforeAll, expect, test, vi } from "vitest";
import { compileCourt } from "../director.ts";
import { evalBall, floorSpotOf } from "../evaluate.ts";
import { shotWindows } from "../floor/inGame.ts";
import { bodyOf, holdBall, LAYUPS, poseAt, skeleton } from "../poses.ts";
import { withShotsAt } from "../../../../../common/shotSpots.ts";
import { simRealGame } from "../../../../../worker/core/GameSim.basketball/realGameForTests.ts";
import { setNets } from "./load.ts";
import {
	LOB_CHANCE_MS,
	LOB_HELD,
	laidGo,
	laidOff,
	LOB_PACE_MS,
	lobAir,
	lobCatchOf,
	lobDraw,
	lobOdds,
} from "./lobs.ts";
import { parseNets } from "./nets.ts";

// (The plays the engine's floor took up, from when to the shot of each: the
// rest are as the director stages them, and no lob is drawn there.)
const onFloor = vi.hoisted(() => [] as [number, number][]);
vi.mock(import("../floor/inGame.ts"), async (importOriginal) => {
	const real = await importOriginal();
	return {
		...real,
		withFloor: (...args: Parameters<typeof real.withFloor>) => {
			const out = real.withFloor(...args);
			onFloor.push(...out.played);
			return out;
		},
	};
});

const importNode = (name: string) => import(/* @vite-ignore */ name);
beforeAll(async () => {
	const fs = await importNode("node:fs");
	const buf: Uint8Array = fs.readFileSync("public/img/possessions/engine.bin");
	setNets(
		parseNets(
			buf.buffer.slice(
				buf.byteOffset,
				buf.byteOffset + buf.byteLength,
			) as ArrayBuffer,
		),
	);
});
afterAll(() => {
	setNets(undefined);
});

// NBA, 81 SportVU games, 2015-16 (see lobs.ts): a man dunking off a pass, by
// where he is and the passer is from the rim (ft) and his pace (ft/s) as a
// lob to him would go up.
test("a lob as often as the NBA's from there", () => {
	// Close in on the run, the passer in the lane or up top: about half.
	expect(lobOdds(9, 14, 16)).toBeGreaterThan(0.45);
	expect(lobOdds(9, 14, 16)).toBeLessThan(0.65);
	expect(lobOdds(12, 22, 16)).toBeGreaterThan(0.35);
	// Stood there for it: seldom.
	expect(lobOdds(4, 14, 3)).toBeLessThan(0.2);
	// The passer right beside the rim, or most of the floor away: seldom.
	expect(lobOdds(9, 3, 12)).toBeLessThan(0.2);
	expect(lobOdds(20, 45, 18)).toBeLessThan(0.05);
	// Still far out from it as it would go up: hardly ever.
	expect(lobOdds(30, 25, 20)).toBeLessThan(0.15);
});

// NBA, 40 alley-oops laid in, in the tracking: caught 10.0 ft up, gone again
// 0.2 s on from as high; 0.75 a game.
test("one laid in: as often as the NBA's, and never brought down", () => {
	let n = 0;
	const N = 20_000;
	for (let i = 0; i < N; i++) {
		const up = laidOff(i % 97, i % 89, 1000 + i * 137, 1000 + i * 137);
		if (up) {
			n += 1;
			const go = 1000 + i * 137;
			const off = up.t0 + up.jump[0] * (up.t1 - up.t0);
			const top = (off + up.t0 + up.jump[1] * (up.t1 - up.t0)) / 2;
			// Off the floor well before it comes, let go about the top.
			expect(up.lobbed - off).toBeGreaterThan(150);
			expect(Math.abs(go - top)).toBeLessThan(120);
		}
	}
	expect(n / N).toBeGreaterThan(0.05);
	expect(n / N).toBeLessThan(0.07);
	// Let go where the shot's own way to the rim comes by up there.
	const rim = { t: 1210, z: 10.2, vz: 4.4 };
	const go = laidGo(1000, rim);
	expect(go).toBeGreaterThan(1050);
	expect(go).toBeLessThanOrEqual(1160);
	expect(laidGo(1000, undefined)).toBe(1000);
	// Both hands on it as it comes, his right alone as it goes - up all the
	// while.
	const b = bodyOf();
	for (const anim of ["lobLayup", "lobLayupTwo"] as const) {
		const held = (u: number) => holdBall(b, poseAt(anim, u), anim);
		const near = (u: number, arm: "armR" | "armL") => {
			const { sk, ball } = held(u);
			const { end } = sk[arm];
			return Math.hypot(end.f - ball.f, end.s - ball.s, end.u - ball.u);
		};
		for (const u of [0.42, 0.46, 0.5]) {
			expect(near(u, "armR")).toBeLessThan(0.75);
			expect(near(u, "armL")).toBeLessThan(0.75);
		}
		expect(near(0.65, "armR")).toBeLessThan(0.75);
		expect(near(0.65, "armL")).toBeGreaterThan(1);
		const at = held(0.42).ball.u;
		for (let u = 0.42; u <= 0.65; u += 0.01) {
			expect(held(u).ball.u).toBeGreaterThan(at - 0.1);
		}
		expect(at).toBeGreaterThan(skeleton(b, poseAt(anim, 0.42)).chest.u + 1.5);
	}
});

test("alley-oops: lobs caught up in the jump, at NBA odds (Alex 2026-12-06)", async () => {
	const body = bodyOf();
	const GAMES = [11, 66];
	let lobs = 0;
	let laid = 0;
	// The dunks off a late pass each a chance for one, and how many of them
	// NBA passers would have lobbed.
	let chances = 0;
	let due = 0;
	const bad: string[] = [];
	for (const seed of GAMES) {
		const real = await simRealGame(seed);
		const events = withShotsAt(real.events);
		onFloor.length = 0;
		const tl = compileCourt({
			events,
			players: real.players,
			gid: seed,
			step: true,
			possession: true,
			learned: true,
		});
		// (Blocked or fouled as it goes up: never a lob, see floor/inGame.ts -
		// however short the trip, as the learned engine plays them.)
		const stopped = shotWindows(tl, events, 24_000, true, 1000).filter(
			(w) => w.cut,
		);
		const { ball } = tl;
		for (let i = 1; i < ball.length; i++) {
			// (A dunk let go of, not swatted.)
			const shot = ball[i]!;
			if (shot.kind !== "fly" || !("pid" in shot.from) || "pid" in shot.to) {
				continue;
			}
			const { pid } = shot.from;
			const to = tl.tracks.get(pid);
			const R = shot.t0;
			const act = to?.acts.find(
				(a) =>
					(a.zKeys || LAYUPS.has(a.anim)) && a.t0 < R && a.t1 > R && !a.quiet,
			);
			// (A layup off one: caught up there, laid in from up there.)
			if (to && act?.lobbed !== undefined) {
				laid += 1;
				const at = `game ${seed} ${(R / 1000).toFixed(1)} s, laid in`;
				const had = act.lobbed;
				const pass = ball.find(
					(s) => s.kind === "fly" && Math.abs(s.t1 - had) < 1,
				);
				const by =
					pass?.kind === "fly" && "pid" in pass.from
						? tl.tracks.get(pass.from.pid)
						: undefined;
				const thrown = by?.acts.some(
					(a) =>
						a.t0 < pass!.t0 && a.t1 > pass!.t0 && a.anim === "passOverhead",
				);
				let low = Infinity;
				for (let t = had; t < R; t += 20) {
					low = Math.min(low, evalBall(tl, t, () => body).z);
				}
				const off = evalBall(tl, R - 1, () => body).z;
				if (
					!thrown ||
					R - had < 95 ||
					R - had > 325 ||
					low < 8.4 ||
					off < 9.5
				) {
					bad.push(
						`${at}: ${thrown ? "a lob" : "no lob"}, held ${Math.round(R - had)} ms, ${low.toFixed(1)} ft up at the lowest, ${off.toFixed(1)} as he lets it go`,
					);
				}
			}
			const up = act?.zKeys && lobCatchOf(act);
			if (!to || !act || up === undefined) {
				continue;
			}
			// (Not a dribble since the pass - off the floor, maybe.)
			let j = i - 1;
			while (j > 0) {
				const s = ball[j]!;
				if (s.kind !== "hold" || s.pid !== pid || s.style !== "hold") {
					break;
				}
				j--;
			}
			const pass = ball[j]!;
			if (pass.kind !== "fly" || !("pid" in pass.to) || pass.to.pid !== pid) {
				continue;
			}
			const leg = "pid" in pass.from ? j : j - 1;
			const first = ball[leg];
			if (first?.kind !== "fly" || !("pid" in first.from)) {
				continue;
			}
			const by = first.from.pid;
			const from = tl.tracks.get(by);
			if (!from || from.team !== to.team || by === pid) {
				continue;
			}
			const at = `game ${seed} ${(pass.t1 / 1000).toFixed(1)} s`;
			const lob = pass.t1 > act.t0 + (up - act.t0) * 0.75;
			if (lob) {
				lobs += 1;
				// (Or up in the air himself on his drive, as flair.ts has it.)
				const thrown = from.acts.find(
					(a) =>
						a.t0 < pass.t0 &&
						a.t1 > pass.t0 &&
						(a.anim === "passOverhead" || a.anim === "passDump"),
				);
				const air = pass.t1 - pass.t0;
				const z = evalBall(tl, pass.t1 - 1, () => body).z;
				// (The least of the jumps for one has it 9.43 ft up.
				// The director's own alley-oop, on a trip the engine's floor could not
				// take up, hangs a touch longer and is caught a touch lower.)
				const its = onFloor.some(([, b]) => Math.abs(b - R) < 1);
				if (
					!thrown ||
					air < 450 ||
					air > (its ? 1000 : 1100) ||
					z < (its ? 9.4 : 9)
				) {
					bad.push(
						`${at}: ${thrown ? "overhead" : "not overhead"}, ${air.toFixed(0)} ms up, caught ${z.toFixed(1)} ft up`,
					);
				}
			}
			if (R - pass.t1 > LOB_CHANCE_MS) {
				continue;
			}
			// When a lob to him would go up, and from where.
			const rim = { x: floorSpotOf(to, R)!.x < 47 ? 5.25 : 88.75, y: 25 };
			const spot = (tr: typeof to, t: number) => floorSpotOf(tr, t)!;
			const S = spot(to, up);
			let T0 = first.t0;
			for (let k = 0; k < 2; k++) {
				const P = spot(from, T0);
				T0 = up - lobAir(Math.hypot(S.x - P.x, S.y - P.y));
			}
			let h = leg;
			while (h > 0) {
				const s = ball[h - 1]!;
				if (s.kind !== "hold" || s.pid !== by) {
					break;
				}
				h--;
			}
			if (T0 - ball[h]!.t0 < LOB_HELD) {
				continue;
			}
			const P = spot(from, T0);
			const S0 = spot(to, T0);
			const S1 = spot(to, T0 - LOB_PACE_MS);
			const odds = lobOdds(
				Math.hypot(S0.x - rim.x, S0.y - rim.y),
				Math.hypot(P.x - rim.x, P.y - rim.y),
				(Math.hypot(S0.x - S1.x, S0.y - S1.y) * 1000) / LOB_PACE_MS,
			);
			chances += 1;
			due += odds;
			// Drawn, it is thrown. (Not where it is too near to call off the
			// floor's tenths, or the engine has the passer moving off with
			// nothing but his two steps to go - in his hands there, whatever
			// dribble noCarry.ts gave him after.)
			const draw = lobDraw(pid, by, R);
			const G = spot(from, first.t0);
			// (Nor where the engine's floor has not taken the play up: on the
			// break, not all ten of them up the floor with it.)
			const its = onFloor.some(([a, b]) => a < T0 && Math.abs(b - R) < 1);
			if (
				!lob &&
				its &&
				!stopped.some((w) => Math.abs(w.release - R) < 1) &&
				draw < odds - 0.03 &&
				Math.hypot(P.x - G.x, P.y - G.y) <= 4
			) {
				bad.push(
					`${at}: no lob, ${odds.toFixed(2)} the odds, ${draw.toFixed(2)} drawn`,
				);
			}
		}
	}
	console.log(
		`dunks off a late pass: ${chances} in ${GAMES.length} games, ${due.toFixed(1)} of them due a lob, ${lobs} thrown - and ${laid} laid in`,
	);
	expect(bad).toEqual([]);
	// As many due as in the NBA, 1.5 a game (81 games) - counted by the odds
	// of every chance, not by how the few draws of two games fell: 2.4 a game
	// over 7 of ours (2.0 of them thrown), one game to the next 0.8 either way
	// and these two the most.
	expect(chances).toBeGreaterThanOrEqual(3 * GAMES.length);
	expect(due / GAMES.length).toBeGreaterThan(0.7);
	expect(due / GAMES.length).toBeLessThan(3.6);
	expect(lobs).toBeLessThanOrEqual(12);
	expect(laid).toBeLessThanOrEqual(6);
}, 900_000);
