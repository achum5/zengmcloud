import { assert, describe, test } from "vitest";
import { boardBall, BOARD_JUMP_MS, BOARD_UP_MS } from "./board.ts";
import { compileCourt } from "./director.ts";
import {
	ACROSS_MOST,
	fightOver,
	type Hand,
	LEG_LEAST,
	looseTo,
	TAP,
} from "./fight.ts";
import { fakeGame, gidOf } from "./testGame.ts";

const GRAVITY = 32.2;

describe("3D game: misses fought for", () => {
	test("about as many as NBA ones, off as many different hands, for as long", () => {
		const n = 20_000;
		const who: Record<Hand, number[]> = { self: [], mate: [], other: [] };
		for (let k = 0; k < n; k++) {
			const f = fightOver(k % 97, 10_000 + k * 137);
			if (f) {
				who[f.whose].push(f.lasts);
			}
		}
		const all = Object.values(who).flat();
		assert.closeTo(all.length / n, 0.23, 0.02);
		assert.closeTo(who.self.length / all.length, 0.25, 0.03);
		assert.closeTo(who.other.length / all.length, 0.35, 0.03);
		all.sort((a, b) => a - b);
		// (NBA: 0.2/0.3/0.5/0.9/1.3, the 10th to the 90th of a hundred.)
		assert.closeTo(all[Math.floor(all.length * 0.1)]!, 0.25, 0.08);
		assert.closeTo(all[Math.floor(all.length * 0.5)]!, 0.5, 0.08);
		assert.closeTo(all[Math.floor(all.length * 0.9)]!, 1.25, 0.15);
	});

	test("off a hand, it goes as a tapped ball does: under gravity, no faster than a hand knocks one, to where he can be", () => {
		const at = { x: 80, y: 27, z: 8.6 };
		let seen = 0;
		for (let s = LEG_LEAST; s <= 1.5; s += 0.05) {
			for (const P of [
				{ x: 78, y: 28 },
				{ x: 74, y: 22 },
				{ x: 66, y: 30 },
			]) {
				const to = looseTo(at, s, P, TAP);
				if (!to) {
					continue;
				}
				seen += 1;
				// (There in time, at a man's pace.)
				assert.isAtMost(
					Math.hypot(to.spot.x - P.x, to.spot.y - P.y) / s,
					6.5 + 1e-6,
				);
				const over = to.hop ? to.hop.s : s;
				const end = to.hop ? to.hop.F : to.C;
				assert.isAtMost(
					Math.hypot(end.x - at.x, end.y - at.y) / over,
					ACROSS_MOST + 1e-6,
				);
				const vz = (end.z - at.z) / over + (GRAVITY * over) / 2;
				assert.isTrue(vz >= -9 - 1e-6 && vz <= 13 + 1e-6, `${vz}`);
			}
		}
		assert.isAtLeast(seen, 40);
	});

	test("the man the game gives the rebound to has it off the last of the hands on it", () => {
		const seed = "fight";
		const { events, players } = fakeGame(seed, 150);
		const tl = compileCourt({ events, players, gid: gidOf(seed) });
		let fought = 0;
		let boards = 0;
		tl.ball.forEach((s, i) => {
			const shot = tl.ball[i - 1];
			if (s.kind !== "path" || shot?.kind !== "fly" || !("pid" in shot.from)) {
				return;
			}
			const team = tl.tracks.get(shot.from.pid)!.team;
			const b = boardBall(tl.ball, team, shot.t0, shot.from.pid);
			if (!b) {
				return;
			}
			boards += 1;
			if (b.fought === undefined) {
				return;
			}
			fought += 1;
			// (Somebody up with a hand at it as it is knocked loose.)
			const t = b.top - b.fought;
			assert.isTrue(
				[...tl.tracks.values()].some((tr) =>
					tr.acts.some(
						(a) =>
							(a.anim === "rebound" || a.anim === "board") &&
							Math.abs(a.t0 + BOARD_UP_MS - t) < BOARD_JUMP_MS / 4,
					),
				),
				`nobody up for it at ${Math.round(t)}`,
			);
		});
		assert.isAtLeast(boards, 15);
		assert.isAtLeast(fought, 2);
		assert.isAtMost(fought, boards * 0.4);
	}, 120_000);
});
