// Alley-oops (see lobs.ts): the engine's last pass to a man going up for a
// dunk, thrown as a lob as often as NBA ones are. Each is up over the
// passer's head, in the air as long as an NBA lob that long, and meets him
// up in his jump; and no other pass is caught up there.
import { afterAll, beforeAll, expect, test } from "vitest";
import { compileCourt } from "../director.ts";
import { evalBall, floorSpotOf } from "../evaluate.ts";
import { bodyOf } from "../poses.ts";
import { withShotsAt } from "../../../../../common/shotSpots.ts";
import { simRealGame } from "../../../../../worker/core/GameSim.basketball/realGameForTests.ts";
import { setNets } from "./load.ts";
import {
	LOB_CHANCE_MS,
	LOB_HELD,
	LOB_PACE_MS,
	lobAir,
	lobCatchOf,
	lobDraw,
	lobOdds,
} from "./lobs.ts";
import { parseNets } from "./nets.ts";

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

test("alley-oops: lobs caught up in the jump, at NBA odds (Alex 2026-12-06)", async () => {
	const body = bodyOf();
	const GAMES = [11, 66];
	let lobs = 0;
	// The dunks off a late pass each a chance for one, and how many of them
	// NBA passers would have lobbed.
	let chances = 0;
	let due = 0;
	const bad: string[] = [];
	for (const seed of GAMES) {
		const real = await simRealGame(seed);
		const events = withShotsAt(real.events);
		const tl = compileCourt({
			events,
			players: real.players,
			gid: seed,
			step: true,
			possession: true,
			learned: true,
		});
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
			const act = to?.acts.find((a) => a.zKeys && a.t0 < R && a.t1 > R);
			const up = act && lobCatchOf(act);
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
				const thrown = from.acts.find(
					(a) => a.t0 < pass.t0 && a.t1 > pass.t0 && a.anim === "passOverhead",
				);
				const air = pass.t1 - pass.t0;
				const z = evalBall(tl, pass.t1 - 1, () => body).z;
				if (!thrown || air < 450 || air > 1000 || z < 9.5) {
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
			// nothing but his two steps to go.)
			const draw = lobDraw(pid, by, R);
			const held = !ball
				.slice(h, leg)
				.some((s) => s.kind === "hold" && s.style !== "hold");
			const G = spot(from, first.t0);
			if (
				!lob &&
				draw < odds - 0.03 &&
				!(held && Math.hypot(P.x - G.x, P.y - G.y) > 4)
			) {
				bad.push(
					`${at}: no lob, ${odds.toFixed(2)} the odds, ${draw.toFixed(2)} drawn`,
				);
			}
		}
	}
	console.log(
		`dunks off a late pass: ${chances} in ${GAMES.length} games, ${due.toFixed(1)} of them due a lob, ${lobs} thrown`,
	);
	expect(bad).toEqual([]);
	// As many due as in the NBA, 1.5 a game (81 games) - counted by the odds
	// of every chance, not by how the few draws of two games fell: 1.8 a game
	// over 16 of ours, one game to the next 0.9 either way.
	expect(chances).toBeGreaterThanOrEqual(3 * GAMES.length);
	expect(due / GAMES.length).toBeGreaterThan(0.7);
	expect(due / GAMES.length).toBeLessThan(3.2);
	expect(lobs).toBeLessThanOrEqual(12);
}, 900_000);
