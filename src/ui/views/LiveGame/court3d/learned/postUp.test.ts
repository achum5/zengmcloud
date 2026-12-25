// A post-up is a play all ten know of (postUp.ts): thrown to him down there in
// time to work, and the floor cleared for him.
import { beforeAll, expect, test } from "vitest";
import {
	type LearnedResult,
	type LearnedStart,
	playLearned,
} from "./engine.ts";
import fx from "./engine.fixture.json" with { type: "json" };
import { type Nets, parseNets } from "./nets.ts";
import {
	postCatch,
	postDone,
	postHelp,
	postHold,
	postOdds,
	postsOn,
	postWay,
} from "./postUp.ts";
import type { RatingKey } from "../ratings.ts";

const importNode = (name: string) => import(/* @vite-ignore */ name);
let N: Nets;
beforeAll(async () => {
	const fs = await importNode("node:fs");
	const buf: Uint8Array = fs.readFileSync("public/img/possessions/engine.bin");
	N = parseNets(
		buf.buffer.slice(
			buf.byteOffset,
			buf.byteOffset + buf.byteLength,
		) as ArrayBuffer,
	);
});

const RIM = [5.25, 25] as const;
const evenly = () => {
	let k = 0;
	return { next: () => (((k += 0.6180339887) % 1) + 1) % 1 };
};

test("big men who play inside post up, on smaller men most; nobody off a floater, from deep, or with no time", () => {
	const level =
		(who: Record<number, number>) => (pid: number, _: RatingKey[]) =>
			who[pid];
	const big = postsOn(level({ 1: 0.8, 2: 0.6 }), 1, 2);
	const guard = postsOn(level({ 1: 0.15, 2: 0.2 }), 1, 2);
	expect(big).toBeGreaterThan(guard + 0.5);
	expect(postsOn(level({ 1: 0.8, 2: 0.2 }), 1, 2)).toBeGreaterThan(big);
	expect(postOdds("post", "hook", 8, 12, big)).toBeGreaterThan(0.8);
	expect(postOdds("post", "hook", 8, 12, 0.5)).toBeGreaterThan(
		postOdds("post", "layup", 8, 12, 0.5),
	);
	expect(postOdds("post", "floater", 8, 12, big)).toBe(0);
	expect(postOdds("mid", "shoot", 18, 12, big)).toBe(0);
	expect(postOdds("post", "hook", 8, 4, big)).toBe(0);
	expect(postOdds("post", "hook", 8, 12, guard)).toBeLessThan(0.05);
});

test("he is thrown it out by the block, as long before his shot as there is time for", () => {
	const rng = evenly();
	for (let k = 0; k < 400; k++) {
		const [x, y] = postCatch(rng, 1);
		const r = Math.hypot(x, y);
		expect(r).toBeGreaterThan(5);
		expect(r).toBeLessThan(18);
		const held = postHold(rng, 4)!;
		expect(held).toBeGreaterThan(1.1);
		expect(held).toBeLessThanOrEqual(4.001);
	}
	expect(postHold(rng, 1.3)).toBeUndefined();
	// (Farther from his shot the longer he has it.)
	expect(postWay(12, 5, 0)).toBeGreaterThan(postWay(12, 2, 0));
	// Thrown it where he can back his man in from, not under where he shoots.
	expect(postWay(3, 3, 0)).toBe(postWay(3, 3, -3));
	expect(postWay(3, 3, 0)).toBeGreaterThan(postWay(3, 3, 3));
	// (Set on him first, and his last move the quickest.)
	expect(postDone(0)).toBe(0);
	expect(postDone(1)).toBe(1);
	expect(postDone(0.5)).toBeLessThan(0.4);
	// (Help nearer the farther in he is.)
	expect(postHelp(0.3, 5)).toBeLessThan(postHelp(0.3, 12));
});

test("played as one, his mates leave him his side of the floor", () => {
	const cases = (
		fx as unknown as { start: LearnedStart; result: LearnedResult }[]
	).filter(
		({ start: { holder }, result: r }) =>
			holder !== r.shooter && (r.go ?? r.t) >= 7,
	);
	let posts = 0;
	const near = [0, 0];
	const looks = [0, 0];
	for (const c of cases) {
		for (let seed = 1; seed <= 12; seed++) {
			for (const post of [false, true]) {
				const g = playLearned(
					N,
					c.start,
					{
						...c.result,
						ast: -1,
						made: false,
						kind: "post",
						// (Out to the left of the rim.)
						spot: [RIM[0] + 4, RIM[1] + 6],
						...(post ? { post: true as const } : {}),
					},
					seed * 97,
				);
				const last = g.frames.length - 1;
				const s = c.result.shooter;
				if (g.endHolder !== s || g.post !== post) {
					continue;
				}
				posts += post ? 1 : 0;
				let a = last;
				while (a > 0 && g.frames[a - 1]!.holder === s) {
					a--;
				}
				if (post) {
					expect(last - a).toBeGreaterThanOrEqual(12);
				}
				for (let f = a + 5; f <= last; f += 2) {
					const { xy } = g.frames[f]!;
					looks[+post]!++;
					near[+post]! += c.start.men.some(
						(m, j) =>
							m.off &&
							j !== s &&
							Math.hypot(
								xy[2 * j]! - xy[2 * s]!,
								xy[2 * j + 1]! - xy[2 * s + 1]!,
							) < 10,
					)
						? 1
						: 0;
				}
			}
		}
	}
	expect(posts).toBeGreaterThan(cases.length);
	// (NBA 9 in 100; these starts 30 and more before they were one.)
	expect(near[1]! / looks[1]!).toBeLessThan(0.2);
	expect(near[1]! / looks[1]!).toBeLessThan((0.75 * near[0]!) / looks[0]!);
}, 120_000);
