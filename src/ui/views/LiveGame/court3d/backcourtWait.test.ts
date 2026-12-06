import { assert, describe, test } from "vitest";
import { buildClocks, gameClockAt } from "./clock.ts";
import { floorSpotOf } from "./evaluate.ts";
import { COURT_H, COURT_W } from "./geometry.ts";
import { compileCourt } from "./director.ts";
import { withShotsAt } from "../../../../common/shotSpots.ts";
import { simRealGame } from "../../../../worker/core/GameSim.basketball/realGameForTests.ts";

// The man with the ball back in his own backcourt, the clock running, stood
// (slower than this, feet a second) this long (ms) at the most. NBA, 21
// SportVU games: 3 s or more 0.05 times a game, 2 s or more 0.64.
const STILL = 3;
const LONGEST = 3000;

describe("3D director", () => {
	test("nobody stands holding the ball in the backcourt, the clock running, waiting out a break (Alex 2026-12-06)", async () => {
		const long: string[] = [];
		let trips = 0;
		for (const seed of [11, 22]) {
			const real = await simRealGame(seed);
			const events = withShotsAt(real.events);
			const tl = compileCourt({
				events,
				players: real.players,
				gid: seed,
				step: true,
			});
			const clocks = buildClocks(tl, events);
			// (The end each team's shots go to, by when: where its shooters
			// let them go.)
			const shots: { t: number; team: number; x: number }[] = [];
			for (const b of tl.beats) {
				const pid = (events[b.i] as { pid?: unknown } | undefined)?.pid;
				const tr = typeof pid === "number" ? tl.tracks.get(pid) : undefined;
				const p = tr ? floorSpotOf(tr, b.actionStart) : undefined;
				if (b.type.startsWith("fga") && tr && p) {
					shots.push({ t: b.actionStart, team: tr.team, x: p.x });
				}
			}
			const rimOf = (team: number, t: number) => {
				const s = shots.find((x) => x.team === team && x.t >= t);
				return s === undefined ? undefined : s.x < COURT_W / 2 ? 0 : COURT_W;
			};
			for (let k = 0; k < tl.ball.length; k++) {
				const s = tl.ball[k]!;
				if (s.kind !== "hold" || (k > 0 && tl.ball[k - 1]!.kind === "hold")) {
					continue;
				}
				// (His whole time with it.)
				let j = k;
				while (
					j + 1 < tl.ball.length &&
					tl.ball[j + 1]!.kind === "hold" &&
					(tl.ball[j + 1] as { pid: number }).pid === s.pid
				) {
					j++;
				}
				const t1 = tl.ball[j + 1]?.t0 ?? tl.end;
				const tr = tl.tracks.get(s.pid);
				if (!tr || s.pid < 0) {
					continue;
				}
				const end = rimOf(tr.team, s.t0);
				if (end === undefined) {
					continue;
				}
				trips += 1;
				let from: number | undefined;
				for (let t = s.t0; t + 100 <= t1; t += 100) {
					const p = floorSpotOf(tr, t);
					const q = floorSpotOf(tr, t + 100);
					const c0 = gameClockAt(clocks, t);
					const c1 = gameClockAt(clocks, t + 100);
					const still =
						!!p &&
						!!q &&
						p.x > 0 &&
						p.x < COURT_W &&
						p.y > 0 &&
						p.y < COURT_H &&
						Math.abs(p.x - end) > COURT_W / 2 &&
						Math.hypot(q.x - p.x, q.y - p.y) * 10 < STILL &&
						c0 !== undefined &&
						c1 !== undefined &&
						c1 < c0;
					if (still) {
						from ??= t;
						if (t + 100 - from > LONGEST) {
							long.push(
								`${seed}: ${s.pid} from ${Math.round(from)} ms at ${Math.round(p.x)},${Math.round(p.y)}`,
							);
							break;
						}
					} else {
						from = undefined;
					}
				}
			}
		}
		assert.isAbove(trips, 100);
		assert.deepEqual(long, []);
	}, 600_000);
});
