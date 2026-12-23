import { assert, describe, test } from "vitest";
import { CROWD_BLOCKS, CROWD_LAG_N } from "./crowdLag.ts";
import {
	BODIES,
	COLORS,
	doingFor,
	FRAMES,
	HEADS,
	nextPose,
	peopleDo,
	type Person,
	whoOf,
} from "./courtsidePeople.ts";

const pose = (name: (typeof FRAMES)[number]) => FRAMES.indexOf(name);
const seeded = (n: number) => {
	let x = n;
	return () => {
		x = (x * 16807) % 2147483647;
		return x / 2147483647;
	};
};
const someone = (r: () => number, more = {}) =>
	whoOf(
		{
			female: false,
			skin: "#d9a77f",
			outfit: "shirt",
			color: "#1d428a",
			team: ["#1d428a", "#ffc72c"],
			hair: "#1f1712",
			shoes: "#ececec",
			...more,
		},
		r,
	);
const crowd = (up: number, arms: number, hands = 0) => {
	const lag = new Float32Array(CROWD_BLOCKS * CROWD_LAG_N * 4);
	for (let i = 0; i < lag.length; i += 4) {
		lag.set([up, arms, hands, 0], i);
	}
	return lag;
};
const seats = (n: number): Person[] => {
	const r = seeded(7);
	return Array.from({ length: n }, (_, i) => ({
		at: { x: i * 2, y: -8, z: 0 },
		face: { x: 0, y: 1 },
		who: someone(r, { phone: i % 6 === 0, towel: i % 9 === 0 }),
		cell: i,
		home: i % 10 !== 0,
		rise: i / n,
	}));
};

describe("the people courtside", () => {
	test("dressed as they are known: a woman a woman, a jersey its team's, numbers the right way round", () => {
		const r = seeded(3);
		for (let i = 0; i < 300; i++) {
			const female = r() < 0.5;
			const outfit = (
				["suit", "sweater", "jacket", "shirt", "jersey", "polo"] as const
			)[i % 6]!;
			const headset = r() < 0.1;
			const w = someone(r, { female, outfit, headset, cap: r() < 0.2 });
			const body = BODIES[w.body]!;
			const head = HEADS[w.head]!;
			assert.isOk(body);
			assert.isOk(head);
			assert.strictEqual(body.endsWith("W"), female);
			if (headset) {
				assert.strictEqual(head, "headset");
			} else {
				assert.strictEqual(
					HEADS.indexOf(head) >= 9 && head !== "beanie",
					female,
				);
			}
			if (outfit === "jersey") {
				assert.include(body, "jersey");
				assert.isFalse(w.mirror);
				assert.strictEqual(w.colors.top, "#1d428a");
				assert.strictEqual(w.colors.top2, "#ffc72c");
			}
			for (const c of COLORS) {
				assert.match(w.colors[c], /^#[\da-f]{6}$/i);
			}
		}
	});

	test("from any pose to any other there is a way, never his arms through him", () => {
		for (const [a, from] of FRAMES.entries()) {
			for (const [b, to] of FRAMES.entries()) {
				if (to.startsWith("rise")) {
					continue;
				}
				let at = a;
				let hops = 0;
				while (at !== b) {
					const next = nextPose(at, b);
					// (Up or down only by way of half up.)
					const was = FRAMES[at]!;
					const is = FRAMES[next]!;
					if (was.startsWith("sat") !== is.startsWith("sat")) {
						assert.isTrue(was === "rise1" || is === "rise1", `${was} ${is}`);
					}
					at = next;
					hops += 1;
					assert.isAtMost(hops, 8, `${from} to ${to}`);
				}
			}
		}
	});

	test("up when the building is, the first of them first, and sat again after; nobody jumps", () => {
		const people = seats(120);
		const d = doingFor(people);
		const quiet = crowd(0, 0);
		const loud = crowd(1, 1);
		const count = (yes: (i: number) => boolean) =>
			people.filter((_, i) => yes(i)).length;
		const stood = (i: number) => d.from[i]! >= pose("up");
		let now = 1000;
		const last = people.map(() => [0, 0, 0] as [number, number, number]);
		const run = (ms: number, lag: Float32Array, hands: [boolean, boolean]) => {
			for (const end = now + ms; now < end; now += 16) {
				peopleDo(people, d, now, lag, hands, { x: 40, y: 20, z: 6 });
				people.forEach((_, i) => {
					const part = d.part[i]!;
					assert.isAtLeast(part, -0.05);
					assert.isAtMost(part, 1.05);
					const [f, t, p] = last[i]!;
					if (f === d.from[i] && t === d.to[i]) {
						assert.isBelow(Math.abs(p - part), 0.35);
					} else if (f !== t) {
						// (On from where he had got to: one end of it.)
						assert.isTrue(p > 0.75 || p < 0.25, `${f} ${t} ${p}`);
						assert.strictEqual(d.from[i], p > 0.5 ? t : f);
					}
					last[i] = [d.from[i]!, d.to[i]!, part];
				});
			}
		};
		run(4000, quiet, [false, false]);
		assert.strictEqual(count(stood), 0);
		run(2500, loud, [false, false]);
		const up = count(stood);
		assert.isAbove(up, 85);
		assert.isBelow(up, 120);
		assert.isTrue(stood(1));
		assert.isFalse(stood(119));
		run(4000, quiet, [false, true]);
		assert.strictEqual(count(stood), 0);
		// The home side's fans giving a hand, not the visitors'.
		const clap = (i: number) => d.from[i] === pose("satClap");
		assert.isAbove(count(clap), 70);
		assert.strictEqual(
			count((i) => clap(i) && !people[i]!.home),
			0,
		);
	});

	test("a jump of the clock: there at once, whatever he was doing", () => {
		const people = seats(20);
		const d = doingFor(people);
		peopleDo(people, d, 0, crowd(1, 1), [false, false], undefined);
		assert.isAbove(d.from[2]!, pose("up"));
		peopleDo(people, d, 90_000, crowd(0, 0), [false, false], undefined);
		people.forEach((_, i) => {
			assert.strictEqual(d.from[i], d.to[i]);
			assert.isBelow(d.from[i]!, pose("rise1"));
		});
	});

	test("only those in sight worked out; one back in it is there at once", () => {
		const people = seats(20);
		const d = doingFor(people);
		const none: [boolean, boolean] = [false, false];
		peopleDo(people, d, 0, crowd(0, 0), none, undefined);
		// (All but the third of them, the crowd up.)
		const seen = people.map((_, i) => i).filter((i) => i !== 2);
		for (let now = 16; now < 4000; now += 16) {
			peopleDo(people, d, now, crowd(1, 1), none, undefined, seen.length, seen);
		}
		assert.isAtLeast(d.from[1]!, pose("up"));
		assert.isBelow(d.from[2]!, pose("rise1"));
		peopleDo(people, d, 4000, crowd(1, 1), none, undefined);
		assert.isAtLeast(d.from[2]!, pose("up"));
	});

	test("a player sliding in among them: at his feet, up out of the way; near him, looking at him", () => {
		const people = seats(40).map((p, i) => ({
			...p,
			at: { x: i < 20 ? 47 : 57, y: -8, z: 0 },
		}));
		const d = doingFor(people);
		const at47 = { x: 47, y: -3 };
		const down = { at: at47, head: at47 };
		const far = { x: 5, y: 20, z: 5 };
		for (let now = 0; now < 1500; now += 16) {
			peopleDo(
				people,
				d,
				now,
				crowd(0, 0),
				[false, false],
				far,
				people.length,
				undefined,
				down,
			);
		}
		people.forEach((_, i) => {
			if (i < 20) {
				assert.isAtLeast(d.from[i]!, pose("rise1"));
			} else {
				assert.isBelow(d.from[i]!, pose("rise1"));
			}
		});
		// (Most of them at him, not at the ball far off that way: some have a
		// look at each other.)
		const at = people.slice(0, 20).filter((_, i) => Math.abs(d.turn[i]!) < 0.1);
		assert.isAbove(at.length, 10);
	});

	test("one in among them: those beside him give way, hands out to him; then a hand for him, and sat back up", () => {
		const people = seats(9);
		const d = doingFor(people);
		const him = { at: { x: 5, y: -7.3 }, head: { x: 5, y: -8 } };
		const go = (from: number, to: number, down?: typeof him) => {
			for (let now = from; now < to; now += 16) {
				peopleDo(
					people,
					d,
					now,
					crowd(0, 0),
					[false, false],
					undefined,
					people.length,
					undefined,
					down,
				);
			}
		};
		go(0, 1200, him);
		// (2 and 3 are either side of him.)
		assert.isAbove(Math.abs(d.bentL[2]!), 0.2);
		assert.isAbove(Math.abs(d.bentL[3]!), 0.2);
		assert.isBelow(d.bentL[2]! * d.bentL[3]!, 0);
		assert.strictEqual(d.to[2]!, pose("satClapOut"));
		assert.strictEqual(d.bentL[7]!, 0);
		go(1200, 3000);
		assert.notStrictEqual(d.to[2]!, pose("satClapOut"));
		go(3000, 8000);
		for (let i = 0; i < people.length; i++) {
			assert.strictEqual(d.bentL[i]!, 0);
			assert.strictEqual(d.bentA[i]!, 0);
		}
	});

	test("he looks at the ball, as far as his neck goes", () => {
		const people = seats(40).map((p) => ({ ...p, at: { x: 47, y: -8, z: 0 } }));
		const d = doingFor(people);
		for (let now = 0; now < 1500; now += 16) {
			// (Facing the floor, y up: his left is where x is more.)
			peopleDo(people, d, now, crowd(0, 0), [false, false], {
				x: 60,
				y: 5,
				z: 5,
			});
		}
		const left = people.filter((_, i) => d.turn[i]! > 0.5).length;
		assert.isAbove(left, 25);
		people.forEach((_, i) => assert.isAtMost(Math.abs(d.turn[i]!), 1.06));
	});
});
