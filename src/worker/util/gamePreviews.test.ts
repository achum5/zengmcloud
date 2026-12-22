import { assert, describe, test } from "vitest";
import {
	previewOf,
	previewsOf,
	type PreviewGame,
	type PreviewSide,
} from "./gamePreviews.ts";

const side = (
	tid: number,
	name: string,
	extra: Partial<PreviewSide> = {},
): PreviewSide => ({
	tid,
	name,
	won: 10,
	lost: 10,
	conf: tid % 2 === 0 ? "Eastern Conference" : "Western Conference",
	rank: 8,
	gb: 6,
	man: { pid: tid, name: `First Last${tid}`, tid, pts: 18, reb: 5, ast: 4 },
	...extra,
});

const game = (
	home: PreviewSide,
	away: PreviewSide,
	extra: Partial<PreviewGame> = {},
): PreviewGame => ({ gid: home.tid * 100 + away.tid, home, away, ...extra });

describe("a game to come's headline", () => {
	test("its most telling fact, about its own team's man", () => {
		const streak = previewOf(
			game(
				side(0, "Crabs"),
				side(1, "Snipers", { streak: { won: true, count: 7 } }),
			),
		);
		assert.strictEqual(
			streak.headline,
			"Snipers go for eighth straight win at Crabs",
		);
		assert.strictEqual(streak.man?.tid, 1);

		const skid = previewOf(
			game(
				side(0, "Muscle", { streak: { won: false, count: 5 } }),
				side(1, "Turtles"),
			),
		);
		assert.strictEqual(
			skid.headline,
			"Muscle try to end 5-game skid against Turtles",
		);
	});

	test("first place, only when tonight can change it", () => {
		const at = (gb: number) =>
			previewOf(
				game(
					side(0, "Rivers", { rank: 1, gb: 0 }),
					side(2, "Bankers", { rank: 2, gb }),
				),
			).headline;
		assert.strictEqual(at(1), "Bankers at Rivers with first place at stake");
		assert.strictEqual(at(3), "Bankers visit Rivers");
	});

	test("the season's first games: no records or averages made much of", () => {
		assert.strictEqual(
			previewOf(
				game(
					side(0, "Rivers", { won: 1, lost: 0, rank: 1, gb: 0 }),
					side(2, "Bankers", { won: 1, lost: 0, rank: 2, gb: 0 }),
				),
			).headline,
			"Bankers visit Rivers",
		);
	});

	test("a loss to make up for, by today's sides", () => {
		assert.strictEqual(
			previewOf(
				game(side(0, "Rivers"), side(1, "Bankers"), {
					last: { home: 98, away: 110 },
				}),
			).headline,
			"Rivers get another shot at Bankers after 110-98 loss",
		);
	});

	test("the playoffs: the series going in, and nothing else", () => {
		const at = (home: number, away: number, extra = {}) =>
			previewOf(
				game(
					side(0, "Crabs", { series: home, streak: { won: true, count: 9 } }),
					side(1, "Snipers", { series: away }),
					{ toWin: 4, ...extra },
				),
			).headline;
		assert.strictEqual(at(0, 0), "Snipers and Crabs open their series");
		assert.strictEqual(at(1, 1), "Snipers, Crabs tied 1-1 going into Game 3");
		assert.strictEqual(at(2, 1), "Snipers try to cut into Crabs' 2-1 lead");
		assert.strictEqual(at(1, 3), "Snipers can finish off Crabs in Game 5");
		assert.strictEqual(at(3, 3), "Snipers at Crabs in a deciding Game 7");
		assert.strictEqual(
			at(3, 1, { finals: true }),
			"Crabs one win from the title, up 3-1 on Snipers",
		);
		assert.strictEqual(
			at(0, 0, { toWin: 1 }),
			"Snipers at Crabs, winner moves on",
		);
	});

	test("schools by rank", () => {
		assert.strictEqual(
			previewOf(
				game(side(0, "Duke", { poll: 5 }), side(1, "Kansas", { poll: 12 }), {
					college: true,
				}),
			).headline,
			"No. 12 Kansas at No. 5 Duke",
		);
		// A ranked school's rout is less of a game than a close one.
		const weight = (poll: number, spread: number) =>
			previewOf(
				game(side(0, "Duke", { poll }), side(1, "Elon"), {
					college: true,
					spread,
				}),
			).weight;
		assert.isAbove(weight(8, 3), weight(2, 28));
		assert.isAbove(weight(2, 28), weight(20, -28));
	});
});

test("the night's previews: the user's own game first, then the biggest", () => {
	const night = [
		game(side(0, "A"), side(1, "B")),
		game(side(2, "C"), side(3, "D"), { own: true }),
		game(side(4, "E", { streak: { won: true, count: 10 } }), side(5, "F")),
	];
	assert.deepEqual(
		previewsOf(night, 2).map((p) => p.gid),
		[203, 405],
	);
	// Out hurt, or no averages yet: no man of his team's.
	const noMan = previewOf(
		game(side(0, "A", { man: undefined }), side(1, "B", { man: undefined })),
	);
	assert.isUndefined(noMan.man);
});
