import { assert, describe, test } from "vitest";
import {
	previewOf,
	type PreviewGame,
	type PreviewSide,
} from "./gamePreviews.ts";
import { newVoice, third } from "./previewVoice.ts";

const man = (pid: number, name: string, tid: number) => ({
	pid,
	name,
	tid,
	pts: 21,
	reb: 5,
	ast: 4,
});
const spurs: PreviewSide = {
	tid: 1,
	name: "Spurs",
	region: "San Antonio",
	won: 30,
	lost: 20,
	man: man(7, "Ty Barnes", 1),
};
const knicks: PreviewSide = {
	tid: 2,
	name: "Knicks",
	region: "New York",
	won: 25,
	lost: 25,
	man: man(8, "Cole Webb", 2),
};
const game = (gid: number, extra: Partial<PreviewGame> = {}): PreviewGame => ({
	gid,
	home: knicks,
	away: spurs,
	...extra,
});
const all = (write: (gid: number) => string) =>
	Array.from({ length: 60 }, (_, gid) => write(gid));

describe("worker/util/previewVoice", () => {
	test("a verb of one and of many", () => {
		assert.deepStrictEqual(
			["win", "go", "try", "have", "are", "play"].map(third),
			["wins", "goes", "tries", "has", "is", "plays"],
		);
	});

	test("verbs go with the name used, and only one team can be they", () => {
		const told = all((gid) =>
			newVoice(game(gid)).write(
				"{t} {t:have} won five straight. {t} {t:get} {o} next. {t} {t:are} rested.",
				{ side: spurs },
			),
		);
		for (const s of told) {
			assert.notMatch(
				s,
				/San Antonio (have|get|are)|Spurs (has|gets|is)|[Tt]hey (has|gets|is)|[{}]/,
			);
			// (Right after both are named, "they" could be either.)
			assert.notMatch(s, /next\. They/);
		}
		assert.isTrue(told.some((s) => s.includes("San Antonio")));
		assert.isTrue(told.some((s) => /They get|they get/.test(s)));
	});

	test("the team's own name where a city can't stand", () => {
		for (const s of all((gid) =>
			newVoice(game(gid)).write("{t!} {t:are} the champions.", { side: spurs }),
		)) {
			assert.strictEqual(s, "The Spurs are the champions.");
		}
	});

	test("a man in full once, then by his surname", () => {
		for (const s of all((gid) =>
			newVoice(game(gid)).write("{m} had 40. {o} {o:draw} {m} next.", {
				side: spurs,
				man: spurs.man,
			}),
		)) {
			assert.match(s, /^Ty Barnes had 40\. .* Barnes next\.$/);
			assert.notMatch(s, /Ty Barnes next/);
		}
	});

	test("a preview is whole sentences about this game, and fits its card", () => {
		for (const gid of Array.from({ length: 60 }, (_, i) => i)) {
			const { text } = previewOf(
				game(gid, {
					home: { ...knicks, streak: { won: false, count: 6 } },
					away: { ...spurs, streak: { won: true, count: 5 } },
					last: { home: 98, away: 110 },
				}),
			);
			assert.match(text, /^[A-Z].*\.$/);
			assert.notMatch(text, /[{}]|undefined|NaN| {2}|\.\./);
			assert.isAtMost(text.length, 260);
		}
	});
});
