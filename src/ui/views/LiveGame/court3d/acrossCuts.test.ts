import { assert, beforeAll, describe, test } from "vitest";
import { clipLines, cutReel, isMade } from "../../../../common/recapReel.ts";
import { withShotsAt } from "../../../../common/shotSpots.ts";
import { compileStaged, type CourtTimeline } from "./director.ts";
import { armsDrawn, bodyPoint, poseOf, shownAt, whereIs } from "./evaluate.ts";
import { withEndsAt } from "./geometry.ts";
import { setNets } from "./learned/load.ts";
import { parseNets } from "./learned/nets.ts";
import { bodyOf, MESH_BUILD } from "./poses.ts";
import { momentAt } from "./scene.ts";
import { withSpots } from "./shotSpots.ts";
import { fakeGame, gidOf } from "./testGame.ts";
import { PUT_MS } from "./withinShot.ts";

// (Quicker than anybody runs, ft/s.)
const NOBODY = 32;
// (From his hips down to the lower of his feet, stood or on the run, feet -
// legs out flat behind him are a lot less.)
const LEGS = 1.7;
const DOWN = /fall|floor|sit|dive|flop|getup|sprawl|offfeet|pickup/i;

const importNode = (name: string) => import(/* @vite-ignore */ name);
beforeAll(async () => {
	const { readFileSync } = await importNode("node:fs");
	const b: Uint8Array = readFileSync("public/img/possessions/engine.bin");
	setNets(
		parseNets(
			b.buffer.slice(b.byteOffset, b.byteOffset + b.byteLength) as ArrayBuffer,
		),
	);
});

// A few baskets of a game, one clip after another.
const seed = "a";
const reelOf = (learned: boolean) => {
	const { events, players } = fakeGame(seed, 120);
	const lines = withShotsAt(events);
	const keep = new Set<number>();
	const made: number[] = [];
	for (const [i, e] of lines.entries()) {
		if (["period", "overtime", "gameOver"].includes(e.type)) {
			keep.add(i);
		} else if (isMade(e.type)) {
			made.push(i);
		}
	}
	for (let k = 3; k < made.length; k += 6) {
		for (const i of clipLines(lines, made[k]!)) {
			keep.add(i);
		}
	}
	const tl = withSpots(
		compileStaged({
			events: cutReel(lines, keep).events,
			players,
			gid: gidOf(seed),
			step: true,
			possession: true,
			floor: false,
			learned,
		}),
	);
	return { tl, players };
};

describe("each clip begins where it begins", () => {
	for (const learned of [false, true]) {
		describe(learned ? "learned" : "stepped", () => {
			let tl: CourtTimeline;
			let players: ReturnType<typeof reelOf>["players"];
			beforeAll(() => {
				({ tl, players } = reelOf(learned));
			}, 120_000);

			test("nobody runs from where the last one left him", () => {
				assert.isAbove(tl.clips!.length, 5);
				for (const c of tl.clips!) {
					for (const { pid } of players) {
						for (let t = c + PUT_MS; t < c + 1500; t += 20) {
							if (!shownAt(tl, pid, t) || !shownAt(tl, pid, t + 20)) {
								continue;
							}
							const a = whereIs(tl, pid, t);
							const b = whereIs(tl, pid, t + 20);
							assert.isBelow(
								Math.hypot(b.x - a.x, b.y - a.y) / 0.02,
								NOBODY,
								`${pid}, ${Math.round(t - c)} ms into the clip at ${Math.round(c)}`,
							);
						}
						// (Nor is he on one run on both sides of the cut.)
						assert.isFalse(
							shownAt(tl, pid, c + PUT_MS) &&
								tl.tracks
									.get(pid)
									?.moves.some(
										(m) =>
											m.t1 - m.t0 > PUT_MS + 0.01 &&
											m.t0 < c - 1 &&
											m.t1 > c + PUT_MS + 1,
									),
						);
					}
				}
			});

			test("his feet under him from its first moment", () => {
				const bodies = new Map(
					players.map((p) => [
						p.pid,
						bodyOf(tl.gaits?.get(p.pid)?.inches ?? 79, 215, MESH_BUILD),
					]),
				);
				const five = players.map((p) => ({ pid: p.pid }));
				for (const c of tl.clips!) {
					for (const dt of [PUT_MS, 60, 140, 260]) {
						withEndsAt(tl, c + dt, () => {
							const { players: men } = momentAt(
								tl,
								c + dt,
								five,
								(pid) => bodies.get(pid)!,
								undefined,
								dt === PUT_MS,
							);
							for (const st of men) {
								const body = bodies.get(st.pid);
								if (!body || !st.shown || DOWN.test(st.anim)) {
									continue;
								}
								const at = armsDrawn(st, body, poseOf(st));
								const [hips, r, l] = [at.pelvis, at.legR.end, at.legL.end].map(
									(p) => bodyPoint(st, p).z,
								) as [number, number, number];
								assert.isAbove(
									hips - Math.min(r, l),
									LEGS,
									`${st.pid} (${st.anim}), ${dt} ms into the clip at ${Math.round(c)}`,
								);
							}
						});
					}
				}
			});

			test("what each man does, in the order he does it", () => {
				for (const [pid, { acts }] of tl.tracks) {
					for (let i = 1; i < acts.length; i++) {
						assert.isAtLeast(acts[i]!.t0, acts[i - 1]!.t0, `${pid}`);
					}
				}
			});
		});
	}
});
