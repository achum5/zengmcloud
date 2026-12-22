import { assert, describe, test } from "vitest";
import { type Acting, easedAt, makeActors } from "./acting.ts";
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
	const on = st.act!.on!;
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

	test("talking to a room: his eyes round those in it, the one who asked him most of all", () => {
		const crowd = [-8, -4, 0, 4, 8].map((y) => ({ x: 14, y, z: 5 }));
		const actors = makeActors();
		const seen = crowd.map(() => 0);
		let beside = 0;
		let n = 0;
		for (let t = 0; t < 90_000; t += 1000 / 30) {
			const [st] = actors.act(
				t,
				[man(1, 0, 0, 0, "sitMicTalk"), man(2, 0, 3.1, 0, "sitMicListen")],
				undefined,
				true,
				undefined,
				{ crowd, asks: () => 3 },
			) as [PlayerState & { act?: Acting }];
			n++;
			const at = crowd.findIndex((p) => off(st, p.x, p.y) < 3);
			if (at >= 0) {
				seen[at]!++;
			} else if (off(st, 0, 3.1) < 4) {
				beside++;
			}
		}
		assert.isAbove(seen.reduce((a, b) => a + b, 0) / n, 0.55);
		assert.isBelow(beside / n, 0.25);
		assert.strictEqual(seen.indexOf(Math.max(...seen)), 3);
		assert.isAbove(seen.filter((k) => k > 0).length, 2);
	});

	test("stood for a picture: into the lens, all of them", () => {
		const lens = { x: 12, y: 4, z: 5.5 };
		const actors = makeActors();
		let on = 0;
		let n = 0;
		for (let t = 0; t < 12_000; t += 1000 / 30) {
			const all = actors.act(
				t,
				[man(1, 0, 0, 0, "holdJersey"), man(2, 0, 2.3, 0, "photoFolded")],
				undefined,
				true,
				undefined,
				{ lens: () => lens },
			) as (PlayerState & { act?: Acting })[];
			for (const st of all) {
				n++;
				on += off(st, lens.x, lens.y) < 4 ? 1 : 0;
			}
		}
		assert.isAbove(on / n, 0.8);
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

describe("a timeout's huddle", () => {
	// (The coach knelt with his board, five sat round him, two stood behind.)
	const huddle = () => [
		man(-1, 0, 0, 0, "coachBoard"),
		man(1, 4, -5, 2.3, "benchLean"),
		man(2, 5, -2, 2.8, "benchKnees"),
		man(3, 5.4, 0.4, Math.PI, "benchChin"),
		man(4, 5, 3, -2.7, "benchLean"),
		man(5, 4, 6, -2.2, "benchFold"),
		man(6, 8, 2, Math.PI, "hips"),
		man(7, 8, -2, Math.PI, "easy"),
	];

	test("the coach draws on his board and looks up from it to tell them, some of each", () => {
		let drew = 0;
		let told = 0;
		let n = 0;
		let talked = 0;
		play(huddle, 40_000, (all) => {
			const coach = all[0]!;
			n++;
			assert.include(["coachBoard", "coachTell"], coach.anim);
			drew += coach.anim === "coachBoard" ? 1 : 0;
			told += coach.anim === "coachTell" ? 1 : 0;
			talked += coach.act!.voice > 0 ? 1 : 0;
		});
		assert.isAbove(drew / n, 0.2);
		assert.isAbove(told / n, 0.2);
		assert.isAbove(talked / n, 0.5);
	});

	test("the men round him have their eyes on him or his board most of the time, and not all on the same thing at once", () => {
		let on = 0;
		let n = 0;
		let apart = 0;
		let frames = 0;
		play(huddle, 40_000, (all) => {
			const at = all.slice(1).map((st) => off(st, 0, 0) < 18);
			on += at.filter(Boolean).length;
			n += at.length;
			frames++;
			apart += at.every(Boolean) ? 0 : 1;
		});
		assert.isAbove(on / n, 0.5);
		assert.isAbove(apart / frames, 0.2);
	});

	test("back at play: each head round to where it is staged with no jump, and nobody in it any more", () => {
		const actors = makeActors();
		const ms = 1000 / 30;
		let last: number[] | undefined;
		let done = -1;
		for (let t = 0; t < 12_000; t += ms) {
			const all = huddle();
			const now = actors.act(t, all, undefined, t < 8000);
			const look = now.map((st) => st.look ?? 0);
			last?.forEach((a, i) => {
				assert.isBelow(Math.abs(look[i]! - a) * 30, 420);
			});
			last = look;
			if (t > 8000 && done < 0 && !actors.any()) {
				done = t;
				// (As they came.)
				assert.deepEqual(actors.act(t + ms, all, undefined, false), all);
			}
		}
		assert.isAbove(done, 0);
		assert.isBelow(done, 10_000);
	});

	test("on from the whistle till they are up out of it", () => {
		const tl = {
			beats: [],
			huddles: [{ team: 0, called: 1000, t0: 5000, t1: 12_000 }],
		} as unknown as Parameters<typeof easedAt>[0];
		assert.isFalse(easedAt(tl, 900));
		assert.isTrue(easedAt(tl, 2000));
		assert.isTrue(easedAt(tl, 11_000));
		assert.isFalse(easedAt(tl, 11_900));
	});
});
