import { assert, describe, test } from "vitest";
import { type Acting, makeActors } from "./acting.ts";
import type { PlayerState } from "./evaluate.ts";
import type { AnimName } from "./poses.ts";

const man = (
	pid: number,
	x: number,
	y: number,
	yaw: number,
	anim: AnimName = "easy",
	more: Partial<PlayerState> = {},
): PlayerState =>
	({
		pid,
		team: 0,
		shown: true,
		x,
		y,
		z: 0,
		yaw,
		anim,
		phase: 0.5,
		moving: false,
		...more,
	}) as PlayerState;
const DEG = 180 / Math.PI;
// Every frame of so long (ms), a thirtieth of a second each.
const play = (
	of: (t: number) => PlayerState[],
	ms: number,
	each: (all: (PlayerState & { act?: Acting })[], t: number) => void,
) => {
	const actors = makeActors();
	for (let t = 0; t < ms; t += 1000 / 30) {
		each(actors.act(t, of(t)), t);
	}
};
// How far off his eyes' way to a point is (degrees).
const off = (st: PlayerState, x: number, y: number) => {
	const on = st.act!.on;
	const a = Math.atan2(on.y - st.y, on.x - st.x);
	const b = Math.atan2(y - st.y, x - st.x);
	return Math.abs(Math.atan2(Math.sin(a - b), Math.cos(a - b))) * DEG;
};

describe("people in a scene with each other", () => {
	test("one of them talking: most of the time the rest have their eyes on him", () => {
		let on = 0;
		let n = 0;
		play(
			() => [
				man(1, 0, 0, 0, "talk"),
				man(2, 8, -4, Math.PI),
				man(3, 9, 0, Math.PI),
				man(4, 8, 4, Math.PI),
			],
			60_000,
			(all) => {
				for (const st of all.slice(1)) {
					n++;
					on += off(st, 0, 0) < 4 ? 1 : 0;
				}
			},
		);
		assert.isAbove(on / n, 0.45);
		assert.isBelow(on / n, 0.95);
	});

	test("two of them talking to each other: one at a time, both of them some of it", () => {
		const said = [0, 0];
		play(
			() => [man(1, 0, 0, 0, "talk"), man(2, 5, 0, Math.PI, "talk")],
			60_000,
			(all) => {
				const v = all.map((st) => st.act!.voice);
				assert.isTrue(v[0] === 0 || v[1] === 0);
				said[0]! += v[0]! > 0 ? 1 : 0;
				said[1]! += v[1]! > 0 ? 1 : 0;
			},
		);
		assert.isAbove(Math.min(...said) / (said[0]! + said[1]!), 0.15);
	});

	test("his head goes round as a man's does, never in a jump - as he stops what he was at, too", () => {
		let last: number[] | undefined;
		play(
			(t) => [
				man(1, 0, 0, 0, t % 9000 < 5000 ? "talk" : "shakeOut"),
				man(2, 0, 4, 0, t % 7000 < 4000 ? "sitTalk" : "planePhone"),
				man(3, 6, 2, Math.PI, t % 11000 < 6000 ? "hips" : "kneelShoot"),
			],
			60_000,
			(all) => {
				const look = all.map((st) => st.look ?? 0);
				last?.forEach((a, i) => {
					// (Degrees a second.)
					assert.isBelow(Math.abs(look[i]! - a) * 30, 420);
				});
				last = look;
				assert.isBelow(Math.max(...look.map(Math.abs)), 75);
			},
		);
	});

	test("something in his hands held up for a picture: his shoulders stay where they are", () => {
		play(
			() => [
				man(1, 0, 0, 0, "holdJersey"),
				man(2, 0, 3, 0, "talk"),
				man(3, 0, -3, 0, "holdJersey", { look: 50 }),
			],
			30_000,
			(all) => {
				assert.isBelow(Math.abs(all[0]!.look ?? 0), 35);
				assert.isBelow(all[2]!.look!, 51);
			},
		);
	});

	test("asleep: his eyes shut, his head where it is", () => {
		play(
			() => [man(1, 0, 0, 0, "planeSleep"), man(2, 3, 1, Math.PI, "talk")],
			10_000,
			(all) => {
				assert.strictEqual(all[0]!.act!.lid, 1);
				assert.isBelow(Math.abs(all[0]!.look ?? 0), 1);
			},
		);
	});

	test("at work on the ball: as he was", () => {
		const st = man(1, 0, 0, 0, "dribbleIdle", { look: 12 });
		const [one] = makeActors().act(0, [st, man(2, 3, 0, Math.PI, "talk")]);
		assert.strictEqual(one, st);
	});
});
