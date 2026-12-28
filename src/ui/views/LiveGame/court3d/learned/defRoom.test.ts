// Two defenders keep apart as NBA men do (defRoom.ts).
import { beforeAll, expect, test } from "vitest";
import { DEF_ROOM } from "./defRoom.ts";
import {
	type LearnedResult,
	type LearnedStart,
	playLearned,
} from "./engine.ts";
import fx from "./engine.fixture.json" with { type: "json" };
import { type Nets, parseNets } from "./nets.ts";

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

const cases = fx as unknown as {
	start: LearnedStart;
	result: LearnedResult;
}[];

test("out to 8 ft, the nearer the less likely", () => {
	expect((DEF_ROOM.length - 1) * N.settings.pairRoom!.step).toBe(8);
	expect(DEF_ROOM.at(-1)).toBe(0);
	for (let k = 1; k < DEF_ROOM.length; k++) {
		expect(DEF_ROOM[k]!).toBeGreaterThanOrEqual(DEF_ROOM[k - 1]!);
	}
});

// (48 seeds: by 12 or 24 the share is .56 to .71 of the first fit's from one lot
// to the next, the same engine; .60 over 100.)
test("fewer of them on one spot than with the first fit", () => {
	const near = (n: Nets) => {
		let close = 0;
		let all = 0;
		for (const [c, { start, result }] of cases.entries()) {
			for (let seed = 1; seed <= 48; seed++) {
				const { frames } = playLearned(n, start, result, c * 100 + seed);
				const d = start.men.flatMap((m, i) => (m.off ? [] : [i]));
				// (From 0.6 s on: they start where they start.)
				for (const { xy } of frames.slice(6)) {
					for (const i of d) {
						for (const j of d) {
							if (i < j) {
								all++;
								close +=
									Math.hypot(
										xy[2 * i]! - xy[2 * j]!,
										xy[2 * i + 1]! - xy[2 * j + 1]!,
									) < 3.5
										? 1
										: 0;
							}
						}
					}
				}
			}
		}
		return close / all;
	};
	// (By the moves alone: where each goes by his own next step - helpStep.ts,
	// guardStep.ts - those know of each other, and this has little left to do.)
	const moves = { ...N, settings: { ...N.settings, guardW: 0, helpStepW: 0 } };
	const first = {
		...moves,
		settings: { ...moves.settings, defRoom: N.settings.pairRoom!.dd },
	};
	expect(near(moves)).toBeLessThan(0.7 * near(first));
	// (And with those no more of them than NBA men: 12 in 1,000 - defRoom.ts.
	// 9.5 over these 48.)
	expect(near(N)).toBeLessThan(0.012);
}, 360_000);
