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
	// (Which way a storyline is put goes by the game's id: any of them.)
	const saysOneOf = (p: { headline: string }, ways: string[]) =>
		assert.include(ways, p.headline);

	test("its most telling fact, about its own team's man", () => {
		const streak = previewOf(
			game(
				side(0, "Crabs"),
				side(1, "Snipers", { streak: { won: true, count: 7 } }),
			),
		);
		assert.match(streak.headline, /Snipers/);
		assert.match(streak.headline, /eighth straight|seven|at 7/);
		assert.strictEqual(streak.man?.tid, 1);
		assert.strictEqual(streak.other?.tid, 0);

		const skid = previewOf(
			game(
				side(0, "Muscle", { streak: { won: false, count: 5 } }),
				side(1, "Turtles"),
			),
		);
		assert.match(skid.headline, /Muscle/);
		assert.match(skid.headline, /5-game skid|five/);
	});

	test("first place, only when tonight can change it", () => {
		const at = (gb: number) =>
			previewOf(
				game(
					side(0, "Rivers", { rank: 1, gb: 0 }),
					side(2, "Bankers", { rank: 2, gb }),
				),
			);
		assert.match(at(1).headline, /first|Top spot/);
		assert.notMatch(at(3).headline, /first|Top spot/);
		// Half a game back, a win takes it; a whole one, a win only draws level.
		assert.notMatch(at(1).headline, /take over/);
		assert.notMatch(at(0.5).headline, /catch/);
	});

	test("a standings race is one conference's, never two", () => {
		// (Told in any of its ways, headline or under it.)
		const told = (awayTid: number) =>
			Array.from({ length: 12 }, (_, gid) =>
				previewOf(
					game(
						side(0, "Rivers", { rank: 2, gb: 1, won: 30, lost: 15 }),
						side(awayTid, "Bankers", { rank: 3, gb: 2, won: 29, lost: 16 }),
						{ gid },
					),
				),
			)
				.flatMap((p) => [p.headline, p.text])
				.join("\n");
		assert.match(told(2), /in the East/);
		assert.notMatch(told(3), /in the (East|West)|apart|jockey/);
	});

	test("the season's first games: no records or averages made much of", () => {
		const p = previewOf(
			game(
				side(0, "Rivers", { won: 1, lost: 0, rank: 1, gb: 0 }),
				side(2, "Bankers", { won: 1, lost: 0, rank: 2, gb: 0 }),
			),
		);
		saysOneOf(p, ["Bankers visit Rivers", "Rivers host Bankers"]);
		assert.isTrue(p.plain);
	});

	test("a loss to make up for, by today's sides", () => {
		const p = previewOf(
			game(side(0, "Rivers", { lost: 14 }), side(1, "Bankers"), {
				last: { home: 98, away: 110 },
			}),
		);
		assert.match(p.headline, /^Rivers .*Bankers$/);
		assert.match(p.text, /Bankers.*110-98/);
	});

	test("the playoffs: the series going in, first and always", () => {
		const at = (home: number, away: number, extra = {}) =>
			previewOf(
				game(
					side(0, "Crabs", { series: home, streak: { won: true, count: 9 } }),
					side(1, "Snipers", { series: away }),
					{ toWin: 4, ...extra },
				),
			).headline;
		assert.match(at(0, 0), /open their series|Game 1/);
		assert.match(at(1, 1), /tied 1-1|Control of the series/);
		assert.match(at(2, 1), /2-1 lead|3-1|pull even/);
		assert.match(at(1, 3), /Game 5|elimination|season alive/);
		assert.match(at(3, 3), /Game 7|one game left/);
		assert.match(at(3, 1, { finals: true }), /title|win it all/);
		assert.strictEqual(
			at(0, 0, { toWin: 1 }),
			"Snipers at Crabs, winner moves on",
		);
		assert.match(
			at(0, 0, { toWin: 1, playIn: { kind: "last" } }),
			/last playoff spot|One spot left/,
		);
	});

	test("schools: one of each, by rank", () => {
		const ranked = previewOf(
			game(side(0, "Duke", { poll: 5 }), side(1, "Kansas", { poll: 12 }), {
				college: true,
			}),
		);
		assert.match(ranked.headline, /No\. 12 Kansas/);
		assert.match(ranked.headline, /No\. 5 Duke/);
		assert.match(
			previewOf(
				game(
					side(0, "Duke", { streak: { won: false, count: 8 } }),
					side(1, "Elon"),
					{ college: true },
				),
			).headline,
			/Duke (?:tries|looks|needs)/,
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

	test("a night ahead: nothing that turns on the games before it", () => {
		const p = previewOf(
			game(
				side(0, "Crabs", { rank: 1, gb: 0 }),
				side(2, "Snipers", {
					rank: 2,
					gb: 1,
					streak: { won: true, count: 9 },
				}),
				{ ahead: true },
			),
		);
		assert.isTrue(p.plain);
	});
});

describe("a college tournament's game", () => {
	const told = (tourney: PreviewGame["tourney"], gid: number) =>
		previewOf(
			game(
				side(0, "Duke", { poll: 2, seed: 1, conf: undefined }),
				side(1, "Vermont", { seed: 16, conf: undefined }),
				{ gid, college: true, neutral: true, tourney },
			),
		);
	const gids = Array.from({ length: 30 }, (_, i) => i);

	test("a night ahead, its two teams known: the same stakes", () => {
		for (const gid of gids) {
			for (const [kind, name, left] of [
				["ncaa", "NCAA Tournament", 0],
				["ncaa", "NCAA Tournament", 2],
				["confTourney", "Big Ten Tournament", 0],
				["confTourney", "Big Ten Tournament", 2],
			] as const) {
				const p = previewOf(
					game(
						side(0, "Duke", { seed: 1, conf: undefined, man: undefined }),
						side(1, "Vermont", { seed: 2, conf: undefined, man: undefined }),
						{
							gid,
							college: true,
							neutral: true,
							ahead: true,
							tourney: {
								kind,
								name,
								round: left === 0 ? "Championship" : "Quarterfinals",
								left,
								...(left === 0 ? {} : { next: "Semifinals" }),
							},
						},
					),
				);
				assert.isNotEmpty(p.headline);
				assert.isNotEmpty(p.text);
				assert.notMatch(p.text, /tonight|plenty of season/);
			}
		}
	});

	test("the national one: win or go home, by seed", () => {
		for (const gid of gids) {
			const { headline, text } = told(
				{
					kind: "ncaa",
					name: "NCAA Tournament",
					region: "East",
					round: "First Round",
					left: 5,
					next: "Second Round",
				},
				gid,
			);
			assert.match(headline, /No\. 1 Duke/);
			assert.match(headline, /No\. 16 Vermont/);
			assert.match(text, /second round|season|bracket/);
			assert.notMatch(text, /[{}]|undefined|visit| at home/);
		}
	});

	test("the title game says so, and an early event isn't the end", () => {
		for (const gid of gids) {
			assert.match(
				told(
					{
						kind: "ncaa",
						name: "NCAA Tournament",
						round: "National Championship",
						left: 0,
					},
					gid,
				).headline,
				/national title/,
			);
			assert.notMatch(
				told(
					{
						kind: "event",
						name: "Maui Invitational",
						round: "Semifinals",
						left: 1,
						next: "Championship",
					},
					gid,
				).text,
				/season is over|last game/,
			);
		}
	});
});

test("a man's own stories: his old club, a milestone, a hot hand", () => {
	const star = {
		pid: 9,
		name: "Ty Barnes",
		tid: 1,
		pts: 26,
		reb: 6,
		ast: 6,
	};
	const told = (extra: object) =>
		previewOf(
			game(
				side(0, "Crabs"),
				side(1, "Snipers", { man: star, men: [{ ...star, ...extra }] }),
			),
		);
	const back = told({ former: { via: "trade" } });
	assert.match(back.headline, /Barnes/);
	assert.match(back.headline, /former team|old teammates|since trade/);
	assert.strictEqual(back.man?.pid, 9);
	const mark = told({ mark: { stat: "pts", at: 20000, need: 14 } });
	assert.match(mark.headline, /Barnes.*20,000/);
	assert.match(told({ thirties: 5 }).headline, /Barnes/);
});

test("a night doesn't tell the same story every game", () => {
	const night = Array.from({ length: 6 }, (_, i) =>
		game(
			side(2 * i, `Home${i}`, { won: 11, lost: 11 }),
			side(2 * i + 1, `Away${i}`, {
				won: 12,
				lost: 9,
				onRoad: { won: 7, lost: 1 },
			}),
			{ last: { home: 98, away: 110 + i } },
		),
	);
	const shapes = previewsOf(night, 6).map((p) =>
		p.headline.replaceAll(/\d+/g, ""),
	);
	assert.isAtLeast(new Set(shapes).size, 4);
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

test("what follows bears on the headline, and turns once at most", () => {
	const star = { pid: 9, name: "Ty Barnes", tid: 0, pts: 21, reb: 5, ast: 4 };
	for (let gid = 0; gid < 40; gid++) {
		const told = (extra: Partial<PreviewSide>) =>
			previewOf(
				game(
					side(0, "Crabs", {
						man: star,
						men: [{ ...star, mark: { stat: "pts", at: 8000, need: 9 } }],
						...extra,
					}),
					side(1, "Snipers", {
						won: 41,
						lost: 18,
						streak: { won: true, count: 5 },
						since: { opp: "Hornets", days: 12, date: "2027-02-06" },
					}),
					{ gid },
				),
			);
		// A man's milestone says nothing of whether the streak ends.
		const streak = told({ won: 34, lost: 26 });
		assert.match(streak.headline, /Snipers/);
		assert.notMatch(streak.text, /8,000|career/);
		// How good the other side is at home does.
		const { text } = told({
			won: 38,
			lost: 21,
			atHome: { won: 26, lost: 3 },
			last10: { won: 9, lost: 1 },
		});
		assert.match(text, /But .*(?:26-3|38-21|nine)/);
		assert.strictEqual(text.match(/\b(?:But|It helps that)\b/g)!.length, 1);
	}
});

test("a last game against each other is told once", () => {
	const prev = (pts: number, oppPts: number, opp: string) => ({
		prev: { pts, oppPts, opp, days: 2, date: "2027-01-18" },
	});
	for (let gid = 0; gid < 40; gid++) {
		const { text } = previewOf(
			game(
				side(0, "Crabs", prev(97, 89, "Snipers")),
				side(1, "Snipers", prev(89, 97, "Crabs")),
				{ gid, last: { home: 97, away: 89 } },
			),
		);
		assert.isAtMost(text.match(/97-89/g)?.length ?? 0, 1, text);
	}
});
