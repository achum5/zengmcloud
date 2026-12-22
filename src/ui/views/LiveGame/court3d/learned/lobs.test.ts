// Alley-oops in the half court (see lobs.ts): the engine's last pass to a
// man going up at the rim, thrown as a lob as often as NBA ones are. Each
// is up over the passer's head, in the air as long as an NBA lob that long,
// and meets him up in his jump; and no other pass is caught up there.
import { afterAll, beforeAll, expect, test } from "vitest";
import { compileCourt } from "../director.ts";
import { evalBall } from "../evaluate.ts";
import { bodyOf } from "../poses.ts";
import { withShotsAt } from "../../../../../common/shotSpots.ts";
import { simRealGame } from "../../../../../worker/core/GameSim.basketball/realGameForTests.ts";
import { setNets } from "./load.ts";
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

test("alley-oops: lobs from the half court, caught up in the jump (Alex 2026-12-06)", async () => {
	const body = bodyOf();
	let lobs = 0;
	const bad: string[] = [];
	for (const seed of [11, 33, 55, 66]) {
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
		for (const s of tl.ball) {
			if (s.kind !== "fly" || !("pid" in s.from) || !("pid" in s.to)) {
				continue;
			}
			const from = tl.tracks.get(s.from.pid);
			const to = tl.tracks.get(s.to.pid);
			if (!from || !to || from.team !== to.team) {
				continue;
			}
			// (Caught in his finish at the rim, off the floor by then.)
			const fin = to.acts.find(
				(a) =>
					a.t0 < s.t1 &&
					a.t1 > s.t1 &&
					(a.zKeys !== undefined || a.jump !== undefined) &&
					/dunk|tomahawk|windmill|layup|fingerroll|scoop/i.test(a.anim),
			);
			if (!fin) {
				continue;
			}
			let off = fin.jump ? fin.t0 + fin.jump[0] * (fin.t1 - fin.t0) : undefined;
			if (fin.zKeys) {
				let f0 = 0;
				for (const [f, z] of fin.zKeys) {
					if (z > 0) {
						break;
					}
					f0 = f;
				}
				off = fin.t0 + f0 * (fin.t1 - fin.t0);
			}
			if (off === undefined || s.t1 <= off + 50) {
				continue;
			}
			lobs += 1;
			const at = `game ${seed} ${(s.t1 / 1000).toFixed(1)} s`;
			const thrown = from.acts.find(
				(a) => a.t0 < s.t0 && a.t1 > s.t0 && a.anim === "passOverhead",
			);
			const air = s.t1 - s.t0;
			const z = evalBall(tl, s.t1 - 1, () => body).z;
			if (!thrown || air < 450 || air > 1000 || z < 9.5) {
				bad.push(
					`${at}: ${thrown ? "overhead" : "not overhead"}, ${air.toFixed(0)} ms up, caught ${z.toFixed(1)} ft up`,
				);
			}
		}
	}
	console.log(`alley-oops: ${lobs} in 4 games (NBA 2.7 a game)`);
	expect(bad).toEqual([]);
	expect(lobs).toBeGreaterThanOrEqual(2);
	expect(lobs).toBeLessThanOrEqual(24);
}, 900_000);
