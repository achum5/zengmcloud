import { assert, describe, test } from "vitest";
import type { FinishEvent, GameFlow } from "../../common/gameFlow.ts";
import {
	beginRecapBatch,
	endRecapBatch,
	getAutoDayRecap,
	getAutoRecap,
	spareDoubleLabels,
	spareForThe,
} from "./getAutoRecap.ts";
import {
	aFigure,
	aNum,
	aOrdinal,
	fixArticles,
	injuryPhrase,
	ordinal,
	pickByDay,
} from "./recapText.ts";
import type {
	RecapGame,
	RecapPlayer,
	RecapTeam,
} from "./getDayGamesForRecap.ts";
import { verifyRecap } from "./recapAccuracy.ts";

// THE GAMES A LEAGUE THROWS THAT A CORPUS RARELY DOES. Each one is built by
// hand, run through the engine, read back by the accuracy reader, and
// checked for the tells of a builder that did not expect it: "undefined",
// "NaN", a doubled space or full stop, a score claimed twice, a clock in a
// game that had none.

const player = (
	name: string,
	pid: number,
	p: Partial<RecapPlayer> = {},
): RecapPlayer => ({
	name,
	pid,
	min: 30,
	pts: 10,
	reb: 4,
	ast: 2,
	stl: 0,
	blk: 0,
	tov: 1,
	fg: 4,
	fga: 9,
	tp: 0,
	tpa: 2,
	ft: 2,
	fta: 2,
	pf: 2,
	...p,
});

// Seven men whose points sum to `pts`, the top line given.
const squad = (
	base: Partial<RecapTeam> & { tid: number; name: string },
	top: Partial<RecapPlayer> & { name: string; pid: number },
	pts: number,
): RecapTeam => {
	const star = player(top.name, top.pid, top);
	const rest = pts - star.pts;
	const shares = [0.24, 0.2, 0.17, 0.15, 0.13, 0.11];
	const others = shares.map((sh, i) =>
		player(`${base.name} Man${i + 2}`, base.tid * 100 + i + 2, {
			pts: Math.round(rest * sh),
			fg: Math.round((rest * sh) / 2.3),
			fga: Math.round((rest * sh) / 1.05),
		}),
	);
	const sum = others.reduce((a, p) => a + p.pts, 0);
	others[0]!.pts += rest - sum;
	return {
		region: "",
		abbrev: base.name.slice(0, 3).toUpperCase(),
		players: [star, ...others],
		pts,
		ptsQtrs: [
			Math.round(pts * 0.26),
			Math.round(pts * 0.24),
			Math.round(pts * 0.25),
			pts -
				Math.round(pts * 0.26) -
				Math.round(pts * 0.24) -
				Math.round(pts * 0.25),
		],
		...base,
	};
};

const game = (
	teams: [RecapTeam, RecapTeam],
	over: Partial<RecapGame> = {},
): RecapGame => ({
	gid: 77,
	day: 12,
	overtimes: 0,
	winnerTid: teams[0].pts >= teams[1].pts ? teams[0].tid : teams[1].tid,
	playoffs: false,
	clutchPlays: [],
	teams,
	...over,
});

const ev = (
	side: 0 | 1,
	pid: number,
	pts: number,
	kind: FinishEvent["kind"],
	period: number,
	clock: number,
	score: [number, number],
): FinishEvent => ({ side, pid, pts, kind, period, clock, score });

// The tells of a builder that met a game it did not expect.
const clean = (recap: string) => {
	assert.notMatch(recap, /undefined|NaN|Infinity|null/, recap);
	assert.notMatch(recap, / {2}|\.\.|\s,|\ba a\b|\ban an\b/, recap);
	assert.notMatch(recap, /\b0 points\b/, recap);
	assert.notMatch(recap, /'s's|s's\b/, recap);
};

describe("edge cases", () => {
	test("a double-overtime game", () => {
		const home = squad(
			{ tid: 1, name: "Hawks", ptsQtrs: [26, 24, 25, 25, 10, 12] },
			{ name: "Ace Hawk", pid: 11, pts: 34, reb: 8, fg: 13, fga: 24 },
			122,
		);
		const away = squad(
			{ tid: 2, name: "Bulls", ptsQtrs: [24, 26, 25, 25, 10, 8] },
			{ name: "Bo Bull", pid: 21, pts: 31, reb: 6, fg: 12, fga: 22 },
			118,
		);
		const flow: GameFlow = {
			leadChanges: 14,
			ties: 12,
			maxLead: [8, 7],
			lastLead: {
				side: 0,
				pid: 11,
				period: 6,
				clock: 41,
				pts: [120, 118],
				by: 2,
			},
			lastTie: { period: 6, clock: 70, pts: 118 },
			late: [
				{ clock: 300, pts: [92, 94] },
				{ clock: 120, pts: [98, 98] },
			],
			finish: [
				ev(0, 11, 2, "rim", 4, 30, [100, 98]),
				ev(1, 21, 2, "mid", 4, 2.1, [100, 100]),
				ev(0, 12, 3, "tp", 5, 200, [103, 100]),
				ev(1, 22, 3, "tp", 5, 100, [103, 103]),
				ev(0, 11, 2, "mid", 5, 40, [105, 103]),
				ev(1, 21, 2, "rim", 5, 3, [110, 110]),
				ev(1, 21, 2, "rim", 6, 200, [110, 112]),
				ev(0, 11, 3, "tp", 6, 120, [113, 112]),
				ev(1, 22, 3, "tp", 6, 90, [118, 118]),
				ev(0, 11, 2, "mid", 6, 41, [120, 118]),
				ev(0, 12, 2, "ft", 6, 5, [122, 118]),
			],
		};
		const g = game([home, away], {
			overtimes: 2,
			flow,
			clutchPlays: [
				'<a href="#">Bo Bull</a> made a basket with 2.1 seconds remaining to force overtime.',
				'<a href="#">Bo Bull</a> made a basket with 3.0 seconds remaining to force a second overtime.',
			],
		});
		const recap = getAutoRecap(g);
		clean(recap);
		assert.match(
			recap,
			/2OT|double overtime|2 extra periods|two extra periods/,
		);
		assert.match(
			recap,
			/Ace Hawk(?:'s jumper| answered with a jumper) .*41 seconds/,
		);
		assert.deepEqual(verifyRecap(recap, g), []);
	});

	test("an Elam ending has no clock, and the recap never invents one", () => {
		const home = squad(
			{ tid: 1, name: "Hawks", ptsQtrs: [26, 24, 25, 30] },
			{ name: "Ace Hawk", pid: 11, pts: 28 },
			105,
		);
		const away = squad(
			{ tid: 2, name: "Bulls", ptsQtrs: [24, 26, 25, 26] },
			{ name: "Bo Bull", pid: 21, pts: 25 },
			101,
		);
		const flow: GameFlow = {
			leadChanges: 9,
			ties: 6,
			maxLead: [7, 5],
			lastLead: {
				side: 0,
				pid: 11,
				period: 4,
				clock: Infinity,
				pts: [102, 101],
				by: 2,
			},
			lastTie: { period: 4, clock: Infinity, pts: 99 },
		};
		const recap = getAutoRecap(game([home, away], { flow }));
		clean(recap);
		assert.notMatch(recap, /seconds|:\d\d (?:left|to go|to play)|two minutes/);
		assert.deepEqual(verifyRecap(recap, game([home, away], { flow })), []);
	});

	test("a two-period game still has a halftime, a three-period one does not", () => {
		const two = game([
			squad(
				{ tid: 1, name: "Hawks", ptsQtrs: [50, 52] },
				{ name: "Ace Hawk", pid: 11, pts: 24 },
				102,
			),
			squad(
				{ tid: 2, name: "Bulls", ptsQtrs: [48, 47] },
				{ name: "Bo Bull", pid: 21, pts: 22 },
				95,
			),
		]);
		const recap2 = getAutoRecap(two);
		clean(recap2);
		assert.match(recap2, /50-48/);
		assert.deepEqual(verifyRecap(recap2, two), []);
		const three = game([
			squad(
				{ tid: 1, name: "Hawks", ptsQtrs: [34, 33, 35] },
				{ name: "Ace Hawk", pid: 11, pts: 24 },
				102,
			),
			squad(
				{ tid: 2, name: "Bulls", ptsQtrs: [30, 32, 33] },
				{ name: "Bo Bull", pid: 21, pts: 22 },
				95,
			),
		]);
		const recap3 = getAutoRecap(three);
		clean(recap3);
		assert.notMatch(recap3, /halftime|at the break|at the half/);
		assert.deepEqual(verifyRecap(recap3, three), []);
	});

	test("no quarters, no flow, no records: the first game a league ever stored", () => {
		const home = squad(
			{ tid: 1, name: "Hawks", ptsQtrs: undefined },
			{ name: "Ace Hawk", pid: 11, pts: 24 },
			102,
		);
		const away = squad(
			{ tid: 2, name: "Bulls", ptsQtrs: undefined },
			{ name: "Bo Bull", pid: 21, pts: 22 },
			95,
		);
		const g = game([home, away]);
		const recap = getAutoRecap(g);
		clean(recap);
		assert.notMatch(recap, /\(\d+-\d+\)|halftime|quarter/);
		assert.match(recap, /Hawks .*Bulls|Bulls .*Hawks/);
		assert.deepEqual(verifyRecap(recap, g), []);
	});

	test("the desk rejects any claim about the calendar", () => {
		const home = squad(
			{ tid: 1, name: "Hawks" },
			{ name: "Ace Hawk", pid: 11, pts: 24 },
			102,
		);
		const away = squad(
			{ tid: 2, name: "Bulls" },
			{ name: "Bo Bull", pid: 21, pts: 22 },
			95,
		);
		const g = game([home, away]);
		for (const sentence of [
			"The Hawks host the Heat tomorrow.",
			"The Bulls were on the second night of a back-to-back.",
			"The Hawks had come in off four days' rest.",
			"The Bulls get the Nets in three days.",
		]) {
			const kinds = verifyRecap(
				`**x**\n\nThe Hawks beat the Bulls 102-95. ${sentence}`,
				g,
			).map((v) => v.kind);
			assert.include(kinds, "calendar", sentence);
		}
		// Seasons are not days: a title repeat is still a back-to-back.
		assert.notInclude(
			verifyRecap(
				"**x**\n\nThe Hawks beat the Bulls 102-95. They won back-to-back championships once.",
				g,
			).map((v) => v.kind),
			"calendar",
		);
	});

	test("a 52-point night on the losing side is the story", () => {
		const home = squad(
			{ tid: 1, name: "Hawks" },
			{ name: "Ace Hawk", pid: 11, pts: 24, fg: 9, fga: 18 },
			110,
		);
		const away = squad(
			{ tid: 2, name: "Bulls" },
			{
				name: "Bo Bull",
				pid: 21,
				pts: 52,
				reb: 9,
				fg: 19,
				fga: 33,
				tp: 6,
				tpa: 12,
			},
			104,
		);
		const g = game([home, away]);
		const recap = getAutoRecap(g);
		clean(recap);
		assert.match(
			recap,
			/despite .*52|52 .*not enough|Bo Bull poured in 52|52 points from Bo Bull|Bull scores 52/,
		);
		assert.deepEqual(verifyRecap(recap, g), []);
	});

	test("a mononym and an all-free-throw scorer", () => {
		const home = squad(
			{ tid: 1, name: "Hawks" },
			{
				name: "Nene",
				pid: 11,
				pts: 16,
				fg: 0,
				fga: 0,
				ft: 16,
				fta: 18,
				reb: 11,
			},
			98,
		);
		const away = squad(
			{ tid: 2, name: "Bulls" },
			{ name: "Bo Bull", pid: 21, pts: 22 },
			90,
		);
		const g = game([home, away]);
		const recap = getAutoRecap(g);
		clean(recap);
		assert.notMatch(recap, /0-of-0|Nene's's/);
		assert.deepEqual(verifyRecap(recap, g), []);
	});

	test("two men at 16 apiece: the lede shares it, the body does not introduce the second twice", () => {
		const home = squad(
			{ tid: 1, name: "Kings" },
			{ name: "Ace King", pid: 11, pts: 16, reb: 5, ast: 3 },
			100,
		);
		home.players[1] = player("Bo King", 12, {
			pts: 16,
			reb: 4,
			ast: 4,
			fg: 6,
			fga: 12,
		});
		home.players[2]!.pts = 14;
		const total = home.players.reduce((a, p) => a + p.pts, 0);
		home.players[6]!.pts += 100 - total;
		const away = squad(
			{ tid: 2, name: "Bulls" },
			{ name: "Cy Bull", pid: 21, pts: 20 },
			90,
		);
		const g = game([home, away]);
		let shared = 0;
		for (let gid = 1; gid <= 8; gid++) {
			const recap = getAutoRecap({ ...g, gid });
			clean(recap);
			if (/16 points apiece/.test(recap)) {
				shared += 1;
				const body = recap.split("\n\n").slice(1).join(" ");
				assert.strictEqual((body.match(/Bo King/g) ?? []).length, 1, recap);
			}
			assert.deepEqual(verifyRecap(recap, { ...g, gid }), []);
		}
		assert.ok(shared >= 4, `${shared}`);
	});

	test("seven in double figures behind a quiet leader is a team night, said once", () => {
		const home = squad(
			{ tid: 1, name: "Pacers" },
			{ name: "Ace Pacer", pid: 11, pts: 14, reb: 12, fg: 5, fga: 16 },
			108,
		);
		for (const [i, pts] of [16, 15, 14, 13, 12, 11].entries()) {
			home.players[i + 1]!.pts = pts;
		}
		home.players[6]!.pts =
			108 - home.players.slice(0, 6).reduce((a, p) => a + p.pts, 0);
		const away = squad(
			{ tid: 2, name: "Bulls" },
			{ name: "Cy Bull", pid: 21, pts: 22 },
			93,
		);
		const g = game([home, away]);
		const recap = getAutoRecap(g);
		clean(recap);
		assert.match(recap, /double figures/);
		assert.strictEqual((recap.match(/double figures/g) ?? []).length, 1, recap);
		assert.deepEqual(verifyRecap(recap, g), []);
	});

	test("a tie is a tie, a shootout is a shootout", () => {
		const home = squad(
			{ tid: 1, name: "Hawks" },
			{ name: "Ace Hawk", pid: 11, pts: 24 },
			100,
		);
		const away = squad(
			{ tid: 2, name: "Bulls" },
			{ name: "Bo Bull", pid: 21, pts: 22 },
			100,
		);
		const tie = game([home, away], { overtimes: 1, winnerTid: 1 });
		const recap = getAutoRecap(tie);
		clean(recap);
		assert.match(recap, /tie/);
		assert.notMatch(recap, /beat|topped|held off|edged/);
		assert.strictEqual((recap.match(/100-100/g) ?? []).length, 1, recap);
		assert.deepEqual(verifyRecap(recap, tie), []);

		const so = game([home, away], {
			overtimes: 1,
			winnerTid: 2,
			shootout: { won: 3, lost: 2 },
		});
		const soRecap = getAutoRecap(so);
		clean(soRecap);
		assert.match(soRecap, /shootout/);
		assert.match(soRecap, /Bulls beat the Hawks|the Bulls took the shootout/);
		assert.deepEqual(verifyRecap(soRecap, so), []);

		// And the wrap tells it plainly.
		const wrap = getAutoDayRecap({
			season: 2025,
			day: 12,
			playoffs: false,
			games: [tie, { ...so, gid: 78 }],
		});
		clean(wrap);
		assert.match(wrap, /tied 100-100|100-100 tie/);
		assert.match(wrap, /shootout/);
	});

	// "Walker Ellis walks off the Pacers 108-106" of a free throw with 12.1
	// seconds left, and the Pacers still to shoot.
	test("a day wrap walks off only on the game's last shot", () => {
		const slate = (day: number, play: string) => {
			const home = squad(
				{ tid: 1, name: "Hawks" },
				{ name: "Ace Hawk", pid: 11, pts: 29, fg: 11, fga: 21 },
				101,
			);
			const away = squad(
				{ tid: 2, name: "Bulls" },
				{ name: "Bo Bull", pid: 21, pts: 24, fg: 9, fga: 20 },
				100,
			);
			const other = [
				squad({ tid: 3, name: "Kings" }, { name: "Cy King", pid: 31 }, 112),
				squad({ tid: 4, name: "Suns" }, { name: "Di Sun", pid: 41 }, 96),
			] as [RecapTeam, RecapTeam];
			return getAutoDayRecap({
				season: 2025,
				day,
				playoffs: false,
				games: [
					game([home, away], {
						day,
						clutchPlays: [`<a href="#">Ace Hawk</a> made a ${play}.`],
					}),
					game(other, { gid: 78, day }),
				],
			});
		};
		let walked = 0;
		for (let day = 1; day <= 40; day++) {
			const early = slate(
				day,
				"game-winning free throw with 12.1 seconds remaining",
			);
			clean(early);
			// A free throw with 12.1 seconds left was not the game's last shot.
			assert.notMatch(early, /walks off|at buzzer|buzzer-beat/, early);
			if (
				/at buzzer|buzzer-beat/.test(
					slate(day, "game-winning three-pointer at the buzzer").split(
						"\n",
					)[0]!,
				)
			) {
				walked += 1;
			}
		}
		assert.isAbove(walked, 0);
	});

	// "It took an extra period, but the Suns pulled away... The Suns won the
	// second half 51-49, and it went to overtime. Regulation settled
	// nothing, and it took an extra period." Overtime, three times over.
	test("overtime is said once, and the second half ends on the score", () => {
		let told = 0;
		for (let gid = 1; gid <= 20; gid++) {
			const home = squad(
				{ tid: 1, name: "Hawks", ptsQtrs: [22, 24, 28, 26, 12] },
				{ name: "Ace Hawk", pid: 11, pts: 30, fg: 12, fga: 22 },
				112,
			);
			const away = squad(
				{ tid: 2, name: "Bulls", ptsQtrs: [28, 26, 24, 22, 10] },
				{ name: "Bo Bull", pid: 21, pts: 28, fg: 11, fga: 20 },
				110,
			);
			const g = game([home, away], { gid, overtimes: 1, winnerTid: 1 });
			const recap = getAutoRecap(g);
			clean(recap);
			const body = recap.split("\n\n").slice(1).join(" ");
			assert.isAtMost(
				(body.match(/overtime|extra period|Regulation settled/g) ?? []).length,
				2,
				recap,
			);
			if (/regulation ended tied at 100\b/.test(body)) {
				told += 1;
			}
			assert.deepEqual(verifyRecap(recap, g), []);
		}
		assert.isAbove(told, 0);
	});

	test("a game-winner in overtime after a tying shot in regulation", () => {
		const home = squad(
			{ tid: 1, name: "Hawks", ptsQtrs: [26, 24, 25, 25, 12] },
			{ name: "Ace Hawk", pid: 11, pts: 30, fg: 12, fga: 22 },
			112,
		);
		const away = squad(
			{ tid: 2, name: "Bulls", ptsQtrs: [24, 26, 25, 25, 10] },
			{ name: "Bo Bull", pid: 21, pts: 28, fg: 11, fga: 20 },
			110,
		);
		const flow: GameFlow = {
			leadChanges: 11,
			ties: 9,
			maxLead: [8, 7],
			lastLead: {
				side: 0,
				pid: 11,
				period: 5,
				clock: 1.4,
				pts: [112, 110],
				by: 2,
			},
			lastTie: { period: 5, clock: 20, pts: 110 },
			late: [
				{ clock: 300, pts: [92, 94] },
				{ clock: 120, pts: [98, 98] },
			],
			finish: [
				ev(1, 21, 2, "mid", 4, 4.0, [100, 100]),
				ev(0, 12, 2, "rim", 5, 200, [102, 100]),
				ev(1, 22, 2, "rim", 5, 150, [102, 102]),
				ev(0, 11, 3, "tp", 5, 100, [105, 102]),
				ev(1, 21, 3, "tp", 5, 60, [105, 105]),
				ev(0, 11, 2, "ft", 5, 40, [107, 105]),
				ev(1, 22, 3, "tp", 5, 30, [107, 108]),
				ev(0, 12, 3, "tp", 5, 24, [110, 108]),
				ev(1, 21, 2, "rim", 5, 20, [110, 110]),
				ev(0, 11, 2, "mid", 5, 1.4, [112, 110]),
			],
		};
		const g = game([home, away], {
			overtimes: 1,
			flow,
			clutchPlays: [
				'<a href="#">Bo Bull</a> made a basket with 4.0 seconds remaining to force overtime.',
				'<a href="#">Ace Hawk</a> made a game-winning basket with 1.4 seconds remaining.',
			],
		});
		const recap = getAutoRecap(g);
		clean(recap);
		assert.match(recap, /Ace Hawk .*jumper with 1\.4 seconds/);
		assert.match(recap, /Bo Bull.*(overtime|extra period)/);
		assert.deepEqual(verifyRecap(recap, g), []);
	});

	test("a blowout says how big it got, and a skid says how long", () => {
		const home = squad(
			{ tid: 1, name: "Spurs", ptsQtrs: [36, 30, 33, 28] },
			{ name: "Ace Spur", pid: 11, pts: 26, fg: 9, fga: 14 },
			127,
		);
		const away = squad(
			{
				tid: 2,
				name: "Blazers",
				ptsQtrs: [22, 24, 20, 30],
				streak: { won: false, count: 5 },
			},
			{ name: "Bo Blazer", pid: 21, pts: 19, reb: 12 },
			96,
		);
		const flow: GameFlow = { leadChanges: 0, ties: 0, maxLead: [38, 0] };
		const g = game([home, away], { flow });
		let bigLead = 0;
		let skid = 0;
		for (let gid = 1; gid <= 10; gid++) {
			const recap = getAutoRecap({ ...g, gid });
			clean(recap);
			if (
				/as many as 38|lead reached 38|up by 38 at their biggest/.test(recap)
			) {
				bigLead += 1;
			}
			if (
				/fifth straight loss|lost five in a row|dropped five straight|fifth in a row|5 straight losses/.test(
					recap,
				)
			) {
				skid += 1;
			}
			assert.deepEqual(verifyRecap(recap, { ...g, gid }), []);
		}
		assert.ok(bigLead >= 8, `bigLead ${bigLead}`);
		assert.ok(skid >= 8, `skid ${skid}`);
	});
	test("a rookie is called one, and a veteran's age rides on his name", () => {
		const rookie = squad(
			{ tid: 1, name: "Hawks" },
			{
				name: "Ace Hawk",
				pid: 11,
				pts: 26,
				reb: 6,
				fg: 10,
				fga: 18,
				rookie: true,
			},
			104,
		);
		const away = squad(
			{ tid: 2, name: "Bulls" },
			{ name: "Bo Bull", pid: 21, pts: 22 },
			96,
		);
		let called = 0;
		for (let gid = 1; gid <= 20; gid++) {
			const recap = getAutoRecap(game([rookie, away], { gid }));
			clean(recap);
			// "Rookie Ace Hawk scored...", or "...from rookie Ace Hawk".
			if (/[Rr]ookie Ace Hawk/.test(recap)) {
				called += 1;
			}
			assert.deepEqual(verifyRecap(recap, game([rookie, away], { gid })), []);
		}
		assert.ok(called >= 3 && called <= 17, `${called}`);

		const vet = squad(
			{ tid: 1, name: "Hawks" },
			{ name: "Ace Hawk", pid: 11, pts: 26, reb: 6, fg: 10, fga: 18, age: 36 },
			104,
		);
		let aged = 0;
		for (let gid = 1; gid <= 20; gid++) {
			const recap = getAutoRecap(game([vet, away], { gid }));
			clean(recap);
			// "Ace Hawk, 36, scored...", or "...from 36-year-old Ace Hawk".
			if (/Ace Hawk, 36,|36-year-old Ace Hawk/.test(recap)) {
				aged += 1;
			}
		}
		assert.ok(aged >= 2 && aged <= 14, `${aged}`);
	});

	test("the Nth 30-point game of the season, once the count means something", () => {
		const home = squad(
			{ tid: 1, name: "Hawks" },
			{
				name: "Ace Hawk",
				pid: 11,
				pts: 33,
				reb: 6,
				fg: 12,
				fga: 22,
				entering: {
					gp: 20,
					high: { pts: 38, reb: 12, ast: 8, tp: 6, stl: 3, blk: 2 },
					totals: { pts: 500, reb: 120, ast: 80, tp: 40, stl: 20, blk: 10 },
					streaks: { twenty: 2, thirty: 0, doubleDouble: 0 },
					counts: { twenty: 12, thirty: 5, forty: 0 },
				},
			},
			110,
		);
		const away = squad(
			{ tid: 2, name: "Bulls" },
			{ name: "Bo Bull", pid: 21, pts: 22 },
			98,
		);
		let counted = 0;
		for (let gid = 1; gid <= 10; gid++) {
			const recap = getAutoRecap(game([home, away], { gid }));
			clean(recap);
			if (
				/sixth 30-point game|six 30-point games|six games of 30 or more|30 or more six times/.test(
					recap,
				)
			) {
				counted += 1;
			}
			assert.deepEqual(verifyRecap(recap, game([home, away], { gid })), []);
		}
		assert.ok(counted >= 5, `${counted}`);
	});
	// "Keegan Ingram had 9 points, 19 rebounds, and 6 steals, and Naji
	// Ingram had a double-double, 11 points and 14 rebounds."
	test("two support lines in one sentence do not share a verb", () => {
		for (let gid = 1; gid <= 12; gid++) {
			const home = squad(
				{ tid: 1, name: "Hawks" },
				{ name: "Ace Hawk", pid: 11, pts: 30, fg: 12, fga: 21 },
				110,
			);
			home.players[1] = player("Reb Hawk", 12, {
				pts: 10,
				reb: 19,
				stl: 2,
			});
			home.players[2] = player("Thief Hawk", 13, { pts: 14, stl: 5 });
			const away = squad(
				{ tid: 2, name: "Bulls" },
				{ name: "Bo Bull", pid: 21, pts: 22 },
				98,
			);
			const recap = getAutoRecap(game([home, away], { gid }));
			assert.notMatch(
				recap,
				/(?:Reb|Thief) Hawk (\w+) [^.]*, and (?:Reb|Thief) Hawk \1\b/,
				recap,
			);
		}
	});

	// "Reb Hawk recorded 6 steals for the Hawks" of a night with 19
	// rebounds the piece never told.
	test("a man told for his steals or blocks gets the rest of a big line", () => {
		let named = 0;
		for (let gid = 1; gid <= 12; gid++) {
			const home = squad(
				{ tid: 1, name: "Hawks" },
				{ name: "Ace Hawk", pid: 11, pts: 30, fg: 12, fga: 21 },
				110,
			);
			home.players[1] = player("Reb Hawk", 12, {
				pts: 9,
				reb: 19,
				stl: 6,
			});
			const away = squad(
				{ tid: 2, name: "Bulls" },
				{ name: "Bo Bull", pid: 21, pts: 22 },
				98,
			);
			const recap = getAutoRecap(game([home, away], { gid }));
			if (recap.includes("Reb Hawk")) {
				named += 1;
				assert.include(recap, "19 rebounds", recap);
			}
		}
		assert.isAbove(named, 0);
	});

	// One recap in five carried a free-throw count ("The whistle went one
	// way: 29 attempts from the line for the Hawks, 14 for the Bulls").
	test("a free-throw gap is told only when it is big", () => {
		const make = (gid: number, fta: number) => {
			const home = squad(
				{ tid: 1, name: "Hawks" },
				{ name: "Ace Hawk", pid: 11, pts: 28, ft: fta - 3, fta },
				110,
			);
			const away = squad(
				{ tid: 2, name: "Bulls" },
				{ name: "Bo Bull", pid: 21, pts: 24 },
				101,
			);
			return getAutoRecap(game([home, away], { gid }));
		};
		const FT =
			// (His own "making 14 of 17 free throws" is his line, not the gap.)
			/(?<!making \d+ of \d+ )free throws to|attempts from the line|to the line|at the line|of the whistle|free throws in/;
		let big = 0;
		for (let gid = 1; gid <= 16; gid++) {
			// 29 attempts to 14.
			assert.notMatch(make(gid, 17), FT, make(gid, 17));
			// 38 attempts to 14.
			if (FT.test(make(gid, 26))) {
				big += 1;
			}
		}
		assert.isAbove(big, 0);
	});

	// "Walker Green racked up 32 points..." and a paragraph on "Walker
	// Green's previous season high was 31.": the wire writes "a season-high
	// 32 points".
	test("a season high is in his line, not a footnote", () => {
		const entering = (high: { pts: number; reb: number }) => ({
			gp: 20,
			high: { ...high, ast: 8, tp: 6, stl: 3, blk: 2 },
			totals: { pts: 500, reb: 120, ast: 80, tp: 40, stl: 20, blk: 10 },
			streaks: { twenty: 0, thirty: 0, doubleDouble: 0 },
			counts: { twenty: 12, thirty: 0, forty: 0 },
		});
		for (let gid = 1; gid <= 12; gid++) {
			const home = squad(
				{ tid: 1, name: "Hawks" },
				{
					name: "Ace Hawk",
					pid: 11,
					pts: 33,
					fg: 12,
					fga: 22,
					entering: entering({ pts: 27, reb: 12 }),
				},
				110,
			);
			const away = squad(
				{ tid: 2, name: "Bulls" },
				{
					name: "Bo Bull",
					pid: 21,
					pts: 24,
					reb: 15,
					entering: entering({ pts: 30, reb: 13 }),
				},
				98,
			);
			const g = game([home, away], { gid });
			const recap = getAutoRecap(g);
			clean(recap);
			assert.match(
				recap,
				/(?:\ba|his|Ace Hawk's) season-high 33 points\b/,
				recap,
			);
			assert.match(recap, /season-high 15 rebounds/, recap);
			assert.notMatch(
				recap,
				/previous season high|season high of|a season high for|best night on the glass/,
				recap,
			);
			assert.deepEqual(verifyRecap(recap, g), [], recap);
		}
		// The reader holds the figure to his night and his old best.
		const home = squad(
			{ tid: 1, name: "Hawks" },
			{
				name: "Ace Hawk",
				pid: 11,
				pts: 33,
				entering: entering({ pts: 35, reb: 12 }),
			},
			110,
		);
		const away = squad(
			{ tid: 2, name: "Bulls" },
			{ name: "Bo Bull", pid: 21 },
			98,
		);
		const g = game([home, away]);
		for (const said of [
			"Ace Hawk had a season-high 33 points.",
			"Ace Hawk had a season-high 34 points.",
		]) {
			assert.include(
				verifyRecap(`**x**\n\n${said}`, g).map((v) => v.kind),
				"season high",
				said,
			);
		}
	});

	// Finals Game 1: "James Wiseman racked up a season-high 27 points" from
	// a man who had scored 39 in the regular season - the high had been
	// measured against his playoff games alone.
	test("in the playoffs a season high is over the regular season too", () => {
		const entering = {
			gp: 15,
			high: { pts: 24, reb: 11, ast: 4, tp: 4, stl: 2, blk: 2 },
			totals: { pts: 300, reb: 140, ast: 30, tp: 30, stl: 10, blk: 20 },
			streaks: { twenty: 0, thirty: 0, doubleDouble: 0 },
			counts: { twenty: 6, thirty: 2, forty: 0 },
			season: {
				gp: 80,
				high: { pts: 39, reb: 13, ast: 4, tp: 5, stl: 3, blk: 3 },
				counts: { twenty: 40, thirty: 6, forty: 0 },
			},
		};
		const series = {
			round: 3,
			numRounds: 4,
			bestOf: 7,
			homeAbbrev: "BUC",
			awayAbbrev: "BLA",
			homeSeed: 1,
			awaySeed: 1,
			homeWon: 0,
			awayWon: 0,
		};
		let played = 0;
		for (let gid = 1; gid <= 12; gid++) {
			const home = squad(
				{ tid: 1, name: "Bucks" },
				{
					name: "James Wiseman",
					pid: 11,
					pts: 27,
					reb: 12,
					fg: 10,
					fga: 15,
					entering,
				},
				129,
			);
			const away = squad(
				{ tid: 2, name: "Blazers" },
				{ name: "Franz Wagner", pid: 21, pts: 21 },
				84,
			);
			const g = game([home, away], { gid, playoffs: true, series });
			const recap = getAutoRecap(g);
			clean(recap);
			assert.notMatch(recap, /season-high 27|season high/, recap);
			if (/playoff-high 27 points|playoff high/.test(recap)) {
				played += 1;
			}
			assert.deepEqual(verifyRecap(recap, g), [], recap);
		}
		assert.isAbove(played, 0);

		const home = squad(
			{ tid: 1, name: "Bucks" },
			{
				name: "James Wiseman",
				pid: 11,
				pts: 27,
				reb: 12,
				fg: 10,
				fga: 15,
				entering,
			},
			129,
		);
		const away = squad(
			{ tid: 2, name: "Blazers" },
			{ name: "Franz Wagner", pid: 21, pts: 21 },
			84,
		);
		const g = game([home, away], { playoffs: true, series });
		const kinds = (said: string) =>
			verifyRecap(`**x**\n\n${said}`, g).map((v) => v.kind);
		assert.deepEqual(kinds("James Wiseman had a season-high 27 points."), [
			"season high",
		]);
		assert.deepEqual(kinds("James Wiseman had a playoff-high 27 points."), []);
		assert.deepEqual(kinds("James Wiseman topped his playoff high of 24."), []);
		assert.deepEqual(kinds("James Wiseman topped his season high of 24."), [
			"season high",
		]);
		assert.deepEqual(
			kinds("The 12 rebounds were a playoff high for James Wiseman."),
			[],
		);
		assert.deepEqual(
			kinds("The 12 rebounds were a season high for James Wiseman."),
			["season high"],
		);
		// Counts: the playoffs' own, or the whole season's.
		home.players[0]!.pts = 31;
		assert.deepEqual(
			kinds("It was James Wiseman's third 30-point game of the playoffs."),
			[],
		);
		assert.deepEqual(
			kinds("James Wiseman has three 30-point games this postseason."),
			[],
		);
		assert.deepEqual(
			kinds("James Wiseman has three 30-point games this season."),
			["count of 30"],
		);
		assert.deepEqual(
			kinds("James Wiseman has seven 30-point games this season."),
			[],
		);
		// His shooting coming in: the playoff mark is not his season's.
		home.players[0]!.seasonAvg = {
			gp: 80,
			min: 34,
			pts: 22,
			reb: 9,
			ast: 2,
			stl: 1,
			blk: 1,
			tov: 2,
			fgp: 51.3,
			tpp: 36,
			ftp: 75,
		};
		home.players[0]!.playoffAvg = {
			...home.players[0]!.seasonAvg,
			gp: 15,
			fgp: 45.2,
		};
		assert.deepEqual(
			kinds(
				"James Wiseman was 10-of-15 from the floor, far better than the 45.2% he had managed in the playoffs.",
			),
			[],
		);
		assert.deepEqual(
			kinds(
				"James Wiseman was 10-of-15 from the floor, far better than the 45.2% he had managed on the season.",
			),
			["shooting coming in"],
		);
	});

	test("the reader holds a streak, a count and a high against what he carried in", () => {
		const home = squad(
			{ tid: 1, name: "Hawks" },
			{
				name: "Ace Hawk",
				pid: 11,
				pts: 33,
				entering: {
					gp: 20,
					high: { pts: 31, reb: 12, ast: 8, tp: 6, stl: 3, blk: 2 },
					totals: { pts: 500, reb: 120, ast: 80, tp: 40, stl: 20, blk: 10 },
					streaks: { twenty: 4, thirty: 1, doubleDouble: 0 },
					counts: { twenty: 12, thirty: 5, forty: 0 },
				},
			},
			110,
		);
		const away = squad(
			{ tid: 2, name: "Bulls" },
			{ name: "Bo Bull", pid: 21, pts: 22 },
			98,
		);
		const g = game([home, away]);
		const wrong = [
			"Ace Hawk has not been held under 20 in seven games.",
			"It was Ace Hawk's fifth 30-point game of the season.",
			"Ace Hawk had not scored more than 30 in a game this season.",
		].join(" ");
		const found = verifyRecap(`**x**\n\n${wrong}`, g).map((v) => v.kind);
		assert.deepEqual(found, ["streak of 20", "count of 30", "season high"]);
		assert.deepEqual(
			verifyRecap(
				"**x**\n\nAce Hawk has scored 30 or more five times this season.",
				g,
			).map((v) => v.kind),
			["count of 30"],
		);
		// His best against tonight's opponent, however it is put.
		home.players[0]!.vsOpponent = { games: 3, bestPts: 15, avgPts: 12 };
		for (const said of [
			"Ace Hawk had not managed more than 17 points against the Bulls this season.",
			"The Bulls had held Ace Hawk to 12 or fewer in every earlier meeting.",
		]) {
			assert.deepEqual(
				verifyRecap(`**x**\n\n${said}`, g).map((v) => v.kind),
				["against this opponent"],
				said,
			);
		}
		assert.deepEqual(
			verifyRecap(
				"**x**\n\nAce Hawk had not managed more than 15 points against the Bulls this season.",
				g,
			),
			[],
		);
		const right = [
			"Ace Hawk has not been held under 20 in five games.",
			"It was his sixth 30-point game of the season.",
			"He had not scored more than 31 in a game this season.",
		].join(" ");
		assert.deepEqual(verifyRecap(`**x**\n\n${right}`, g), []);
		// A previous high, of whatever column it names.
		const kinds = (s: string) =>
			verifyRecap(`**x**\n\n${s}`, g).map((v) => v.kind);
		assert.deepEqual(kinds("Ace Hawk's previous season high was 31."), []);
		assert.deepEqual(kinds("Ace Hawk's previous season high was 29."), [
			"season high",
		]);
		assert.deepEqual(
			kinds("Ace Hawk's previous season high was 12 rebounds."),
			[],
		);
		assert.deepEqual(kinds("Ace Hawk's previous season high was 9 assists."), [
			"season high",
		]);
	});

	// "They were 12 up going into the fourth" was never held to the
	// quarters; only "it was 80-68 going into the fourth" was.
	test("the reader holds a margin going into a quarter, and a lead stretched", () => {
		const home = squad(
			{ tid: 1, name: "Hawks", ptsQtrs: [28, 26, 27, 29] },
			{ name: "Ace Hawk", pid: 11, pts: 30, fg: 12, fga: 22 },
			110,
		);
		const away = squad(
			{ tid: 2, name: "Kings", ptsQtrs: [24, 25, 26, 27] },
			{ name: "Rex King", pid: 21, pts: 28, fg: 11, fga: 21 },
			102,
		);
		const g = game([home, away], {
			flow: { leadChanges: 2, ties: 1, maxLead: [14, 3], maxLeadAt: [4, 1] },
		});
		// 81-75 after three: a 6-point game.
		for (const wrong of [
			"The Hawks were 9 up going into the fourth.",
			"It was a 4-point game entering the fourth.",
			"Going into the fourth, the Hawks were up 8.",
			"The Hawks took a 7-point lead into the fourth and stretched it to 14.",
		]) {
			assert.deepEqual(
				verifyRecap(`**x**\n\n${wrong}`, g).map((v) => v.kind),
				["margin entering a quarter"],
				wrong,
			);
		}
		assert.deepEqual(
			verifyRecap(
				"**x**\n\nThe Hawks took a 6-point lead into the fourth and stretched it to 15.",
				g,
			).map((v) => v.kind),
			["biggest lead"],
		);
		assert.deepEqual(
			verifyRecap(
				"**x**\n\nIt was a 6-point game entering the fourth. The Hawks took a 6-point lead into the fourth and stretched it to 14.",
				g,
			),
			[],
		);
	});

	test("the reader holds a shooting percentage to a shooting line", () => {
		const home = squad(
			{ tid: 1, name: "Hawks", ptsQtrs: [28, 26, 27, 29] },
			{
				name: "Ace Hawk",
				pid: 11,
				pts: 30,
				fg: 12,
				fga: 20,
				seasonAvg: {
					gp: 20,
					min: 34,
					pts: 22,
					reb: 5,
					ast: 4,
					stl: 1,
					blk: 0,
					tov: 2,
					fgp: 44.8,
					tpp: 35,
					ftp: 80,
				},
			},
			110,
		);
		const away = squad(
			{ tid: 2, name: "Kings", ptsQtrs: [24, 25, 26, 27] },
			{ name: "Rex King", pid: 21, pts: 28, fg: 11, fga: 21 },
			102,
		);
		const g = game([home, away]);
		const fg = (t: RecapTeam) =>
			(100 * t.players.reduce((a, p) => a + p.fg, 0)) /
			t.players.reduce((a, p) => a + p.fga, 0);
		const right = [
			`The Hawks shot ${fg(home).toFixed(1)}% from the floor.`,
			"Ace Hawk was 12-of-20 from the floor, far better than the 44.8% he had managed on the season.",
			"He shot 60% on the night.",
		].join(" ");
		assert.deepEqual(verifyRecap(`**x**\n\n${right}`, g), []);
		assert.deepEqual(
			verifyRecap(
				`**x**\n\nThe Kings shot just ${(fg(away) - 3).toFixed(1)}% as a team.`,
				g,
			).map((v) => v.kind),
			["percentage"],
		);
	});

	// "hitting 4 of 7 threes" is a split like "4-of-7", and held to one.
	test("the reader holds a written-out split to a shooting line", () => {
		const home = squad(
			{ tid: 1, name: "Hawks", ptsQtrs: [28, 26, 27, 29] },
			{ name: "Ace Hawk", pid: 11, pts: 29, fg: 10, fga: 20, tp: 4, tpa: 7 },
			110,
		);
		const away = squad(
			{ tid: 2, name: "Kings", ptsQtrs: [24, 25, 26, 27] },
			{ name: "Rex King", pid: 21, pts: 28, fg: 11, fga: 21 },
			102,
		);
		const g = game([home, away]);
		assert.deepEqual(
			verifyRecap(
				"**x**\n\nAce Hawk scored 29 points, hitting 4 of 7 threes.",
				g,
			),
			[],
		);
		assert.deepEqual(
			verifyRecap(
				"**x**\n\nAce Hawk scored 29 points, hitting 5 of 7 threes.",
				g,
			).map((v) => v.kind),
			["shooting split"],
		);
		assert.deepEqual(
			verifyRecap(
				"**x**\n\nAce Hawk scored 29 points, hitting all 7 of his threes.",
				g,
			).map((v) => v.kind),
			["shooting split"],
		);
	});

	test("the reader holds a team high to the box score", () => {
		const home = squad(
			{ tid: 1, name: "Hawks", ptsQtrs: [28, 26, 27, 29] },
			{ name: "Ace Hawk", pid: 11, pts: 29, fg: 10, fga: 20 },
			110,
		);
		const away = squad(
			{ tid: 2, name: "Kings", ptsQtrs: [24, 25, 26, 27] },
			{ name: "Rex King", pid: 21, pts: 28, fg: 11, fga: 21 },
			102,
		);
		const g = game([home, away]);
		const kinds = (s: string) =>
			verifyRecap(`**x**\n\n${s}`, g).map((v) => v.kind);
		assert.deepEqual(kinds("Ace Hawk had a team-high 29 points."), []);
		assert.deepEqual(kinds("Rex King had a team-high 28 points."), []);
		assert.include(kinds("Ace Hawk had a team-high 27 points."), "team high");
		// The second-best man on the side has no team high.
		home.players.push({
			...home.players[0]!,
			name: "Bo Hawk",
			pid: 12,
			pts: 20,
		});
		assert.deepEqual(kinds("Bo Hawk had a team-high 20 points."), [
			"team high",
		]);
	});

	test("the reader holds series claims against the bracket", () => {
		const home = squad(
			{ tid: 1, name: "Hawks", ptsQtrs: [28, 26, 27, 29] },
			{ name: "Ace Hawk", pid: 11, pts: 30, fg: 12, fga: 22 },
			110,
		);
		const away = squad(
			{ tid: 2, name: "Kings", ptsQtrs: [24, 25, 26, 27] },
			{ name: "Rex King", pid: 21, pts: 28, fg: 11, fga: 21 },
			102,
		);
		// Hawks win Game 4 to lead the series 3-1: entering 2-1, best of 7.
		const g = game([home, away], {
			playoffs: true,
			series: {
				round: 1,
				numRounds: 4,
				bestOf: 7,
				homeAbbrev: home.abbrev,
				awayAbbrev: away.abbrev,
				homeSeed: 2,
				awaySeed: 7,
				homeWon: 2,
				awayWon: 1,
			},
		});

		const right = [
			"The Hawks beat the Kings 110-102 in Game 4 of the First Round.",
			"They take a 3-1 series lead.",
			"The #2 seed is one win from putting out the #7 seed.",
			"Game 5 is in Atlanta.",
		].join(" ");
		assert.deepEqual(verifyRecap(`**x**\n\n${right}`, g), []);

		const wrong = [
			"The Hawks beat the Kings 110-102 in Game 5 of the First Round.",
			"They take a 3-2 series lead.",
			"The #3 seed is two wins from putting out the #7 seed.",
			"Game 6 is in Atlanta.",
		].join(" ");
		const kinds = verifyRecap(`**x**\n\n${wrong}`, g).map((v) => v.kind);
		assert.includeMembers(kinds, [
			"series game number",
			"series score",
			"series seed",
			"series wins remaining",
			"series next game",
		]);

		// The next-game check is on the NUMBER, not the phrasing: a new way of
		// pointing at the next game cannot smuggle a wrong one past the desk.
		for (const phrasing of [
			"The series resumes in Atlanta with Game 7.",
			"They meet again in Atlanta for Game 7.",
			"Back at it in Atlanta for Game 7.",
			"Game 7 is in Atlanta.",
		]) {
			const kinds2 = verifyRecap(
				`**x**\n\nThe Hawks beat the Kings 110-102. ${phrasing}`,
				g,
			).map((v) => v.kind);
			assert.include(kinds2, "series next game", phrasing);
		}
		// ...and the right number passes in every one of those shapes.
		for (const phrasing of [
			"Game 5 is in Atlanta.",
			"The series resumes in Atlanta with Game 5.",
			"They meet again in Atlanta for Game 5.",
			"Next is Game 5, in Atlanta.",
			"Game 5 is in Atlanta.",
			"Back at it in Atlanta for Game 5.",
		]) {
			const kinds3 = verifyRecap(
				`**x**\n\nThe Hawks beat the Kings 110-102 in Game 4 of the First Round. ${phrasing}`,
				g,
			).map((v) => v.kind);
			assert.notInclude(kinds3, "series next game", phrasing);
		}
	});

	test("the title clinch knows the franchise's history", () => {
		const mk = (titleHistory?: RecapTeam["titleHistory"]) => {
			const home = squad(
				{ tid: 1, name: "Hawks", titleHistory },
				{ name: "Ace Hawk", pid: 11, pts: 32, fg: 12, fga: 22 },
				112,
			);
			const away = squad(
				{ tid: 2, name: "Kings" },
				{ name: "Rex King", pid: 21, pts: 28, fg: 11, fga: 21 },
				101,
			);
			return game([home, away], {
				playoffs: true,
				series: {
					round: 4,
					numRounds: 4,
					bestOf: 7,
					homeAbbrev: home.abbrev,
					awayAbbrev: away.abbrev,
					homeWon: 3,
					awayWon: 1,
				},
			});
		};

		// A franchise with a past: third title, first since 2015.
		const g1 = mk({ titles: [2008, 2015], seasons: 30, season: 2025 });
		const r1 = getAutoRecap(g1);
		clean(r1);
		assert.match(
			r1,
			/third championship in franchise history, and the first since 2015/,
		);
		assert.deepEqual(verifyRecap(r1, g1), []);

		// Back-to-back.
		const g2 = mk({ titles: [2024], seasons: 10, season: 2025 });
		const r2 = getAutoRecap(g2);
		assert.match(r2, /back-to-back championships/);
		assert.deepEqual(verifyRecap(r2, g2), []);

		// A first for an established franchise.
		const g3 = mk({ titles: [], seasons: 30, season: 2025 });
		const r3 = getAutoRecap(g3);
		assert.match(r3, /first championship in franchise history/);
		assert.deepEqual(verifyRecap(r3, g3), []);

		// A brand-new expansion team keeps quiet about "franchise history".
		const g4 = mk({ titles: [], seasons: 1, season: 2025 });
		assert.notMatch(getAutoRecap(g4), /franchise history/);

		// And the reader catches lies about the record.
		const lies = [
			"The Hawks beat the Kings 112-101 to win the title.",
			"It is the first championship in franchise history.",
			"That makes it back-to-back championships.",
			"It is the fifth championship in franchise history, and the first since 2008.",
		].join(" ");
		const kinds = verifyRecap(`**x**\n\n${lies}`, g1).map((v) => v.kind);
		assert.includeMembers(kinds, [
			"franchise first title",
			"back-to-back claim",
			"franchise title count",
			"franchise last title year",
		]);
	});

	// "Heat put the Nuggets out in five" over "Evan Hayes went for 23 points
	// as the Heat came back to top the Nuggets 124-111": the wrap's lead
	// left the series to its closing paragraph.
	test("a wrap's lead tells the series its marquee game ended", () => {
		const series = (home: RecapTeam, away: RecapTeam, won: number) => ({
			round: 2,
			numRounds: 4,
			bestOf: 7,
			homeAbbrev: home.abbrev,
			awayAbbrev: away.abbrev,
			homeWon: won,
			awayWon: 2,
		});
		for (let day = 1; day <= 12; day++) {
			const home = squad(
				{ tid: 1, name: "Hawks" },
				{ name: "Ace Hawk", pid: 11, pts: 33, fg: 12, fga: 22 },
				118,
			);
			const away = squad(
				{ tid: 2, name: "Kings" },
				{ name: "Rex King", pid: 21, pts: 24, fg: 9, fga: 20 },
				104,
			);
			const h2 = squad(
				{ tid: 3, name: "Suns" },
				{ name: "Cy Sun", pid: 31 },
				99,
			);
			const a2 = squad(
				{ tid: 4, name: "Jazz" },
				{ name: "Di Jazz", pid: 41 },
				95,
			);
			const wrap = getAutoDayRecap({
				season: 2025,
				day,
				playoffs: true,
				games: [
					game([home, away], {
						day,
						playoffs: true,
						series: series(home, away, 3),
					}),
					game([h2, a2], {
						gid: 78,
						day,
						playoffs: true,
						series: series(h2, a2, 1),
					}),
				],
			});
			clean(wrap);
			const lead = wrap.split("\n\n").find((p) => !p.startsWith("*"))!;
			const first = lead.split(/(?<=\.) /)[0]!;
			assert.match(first, /Hawks/, wrap);
			assert.match(
				first,
				/close out the series in six|closing out the series in six|win the series in six|in Game 6/,
				wrap,
			);
		}
	});

	// "Scoot Carter had 26 points in the Bulls' 109-97 win over the Jazz to
	// win the series in six": the infinitive hung off the man.
	test("a wrap's series tail follows the team, not a man's line", () => {
		const names = ["Hawks", "Kings", "Suns", "Jazz", "Bulls", "Nets"];
		for (let day = 1; day <= 12; day++) {
			const games = [0, 1, 2].map((i) => {
				const home = squad(
					{ tid: i * 2 + 1, name: names[i * 2]! },
					{
						name: `Ace ${names[i * 2]}`,
						pid: i * 20 + 11,
						pts: 30 + i,
						reb: 12,
					},
					110 + i * 3,
				);
				const away = squad(
					{ tid: i * 2 + 2, name: names[i * 2 + 1]! },
					{ name: `Bo ${names[i * 2 + 1]}`, pid: i * 20 + 21, pts: 20 },
					100,
				);
				return game([home, away], {
					gid: 80 + i,
					day,
					playoffs: true,
					series: {
						round: 1,
						numRounds: 4,
						bestOf: 7,
						homeAbbrev: home.abbrev,
						awayAbbrev: away.abbrev,
						homeWon: 2,
						awayWon: 3,
					},
				});
			});
			const wrap = getAutoDayRecap({
				season: 2025,
				day,
				playoffs: true,
				games,
			});
			clean(wrap);
			assert.notMatch(
				wrap,
				/in the [A-Z]\w+'s? \d+-\d+ win over the [A-Z]\w+ to /,
				wrap,
			);
		}
	});

	// "Suns sweep the Hornets" over a night the Heat, the Pistons, the
	// Thunder and the Lakers finished sweeps too.
	test("a night that ends three series is headlined by all of them", () => {
		const names = ["Hawks", "Kings", "Suns", "Jazz", "Bulls", "Nets"];
		const games = [0, 1, 2].map((i) => {
			const home = squad(
				{ tid: i * 2 + 1, name: names[i * 2]! },
				{ name: `Ace ${names[i * 2]}`, pid: i * 20 + 11, pts: 25 + i },
				110 + i,
			);
			const away = squad(
				{ tid: i * 2 + 2, name: names[i * 2 + 1]! },
				{ name: `Bo ${names[i * 2 + 1]}`, pid: i * 20 + 21, pts: 20 },
				100,
			);
			return game([home, away], {
				gid: 80 + i,
				playoffs: true,
				series: {
					round: 1,
					numRounds: 4,
					bestOf: 7,
					homeAbbrev: home.abbrev,
					awayAbbrev: away.abbrev,
					homeWon: 3,
					awayWon: 0,
				},
			});
		});
		const wrap = getAutoDayRecap({
			season: 2025,
			day: 12,
			playoffs: true,
			games,
		});
		clean(wrap);
		const head = wrap.split("\n")[0]!;
		assert.match(head, /all finish sweeps\*\*$/, wrap);
		for (const team of ["Hawks", "Suns", "Bulls"]) {
			assert.include(head, team, wrap);
		}
	});

	// "Obi Brooks' 46 not enough as the Magic top the Celtics" over "Quentin
	// Jackson led the way with 22 points... as the Magic beat the Celtics".
	test("a wrap headlined by a losing big night leads on him", () => {
		let led = 0;
		for (let day = 1; day <= 12; day++) {
			const home = squad(
				{ tid: 1, name: "Magic" },
				{ name: "Ace Magic", pid: 11, pts: 22, reb: 9, fg: 9, fga: 17 },
				115,
			);
			const away = squad(
				{ tid: 2, name: "Celtics" },
				{ name: "Bo Celtic", pid: 21, pts: 48, reb: 10, fg: 17, fga: 30 },
				107,
			);
			const other = [
				squad({ tid: 3, name: "Kings" }, { name: "Cy King", pid: 31 }, 112),
				squad({ tid: 4, name: "Suns" }, { name: "Di Sun", pid: 41 }, 96),
			] as [RecapTeam, RecapTeam];
			const wrap = getAutoDayRecap({
				season: 2025,
				day,
				playoffs: false,
				games: [game([home, away], { day }), game(other, { gid: 78, day })],
			});
			clean(wrap);
			const [head, ...rest] = wrap.split("\n\n");
			// A headline names him as the wire does, by his surname.
			if (!/\bCeltic\b/.test(head!)) {
				continue;
			}
			led += 1;
			const body = rest.filter((p) => !/^\*[^\n]*\*$/.test(p));
			assert.match(
				body[0]!,
				/^Bo Celtic (?:put up|scored|poured in|had) 48 points/,
				wrap,
			);
			assert.strictEqual(wrap.match(/48 points/g)?.length, 1, wrap);
		}
		assert.isAbove(led, 0);
	});

	// "Grant Green put up 29 points as the Lakers took down the Pistons
	// 124-114" was the whole lede of the night that won them the title; not
	// one of 45 series-ending ledes said the series was over.
	test("a series-ending game says so in its lede, and once", () => {
		const cases: [number, number, number, RegExp][] = [
			// round, winner's wins before, loser's wins before, lede
			[1, 3, 1, /to close out the series 4-1|to win the series in five games/],
			[1, 3, 0, /to finish a four-game sweep/],
			[2, 3, 3, /in Game 7 to reach the Conference Finals/],
			[4, 3, 2, /to win the Finals 4-2/],
			[4, 3, 3, /in Game 7 to win the title/],
		];
		for (const [round, won, lost, lede] of cases) {
			for (let gid = 1; gid <= 12; gid++) {
				const home = squad(
					{ tid: 1, name: "Hawks" },
					{ name: "Ace Hawk", pid: 11, pts: 30, fg: 11, fga: 21 },
					112,
				);
				const away = squad(
					{ tid: 2, name: "Kings" },
					{ name: "Rex King", pid: 21, pts: 24, fg: 9, fga: 20 },
					101,
				);
				const g = game([home, away], {
					gid,
					playoffs: true,
					series: {
						round,
						numRounds: 4,
						bestOf: 7,
						homeAbbrev: home.abbrev,
						awayAbbrev: away.abbrev,
						homeWon: won,
						awayWon: lost,
					},
				});
				const recap = getAutoRecap(g);
				clean(recap);
				const first = recap.split("\n\n")[1]!.split(/(?<=\.) /)[0]!;
				assert.match(first, lede, recap);
				assert.notMatch(
					recap.split("\n\n").slice(1).join(" ").replace(first, ""),
					/took the series|closed out the series|won the series|series goes to|are champions|finished a \d-0 sweep/,
					recap,
				);
				assert.deepEqual(verifyRecap(recap, g), [], recap);
			}
		}
	});
});

describe("pickByDay", () => {
	test("consecutive days rotate instead of gambling", () => {
		const pool = ["A", "B", "C"];
		const rng = () => 0.5;
		const byDay: string[] = [];
		for (let day = 1; day <= 6; day++) {
			beginRecapBatch();
			byDay.push(pickByDay(day, rng, pool, "t"));
			endRecapBatch();
		}
		// Never the same variant two days running, and the whole pool gets used.
		for (let i = 1; i < byDay.length; i++) {
			assert.notEqual(byDay[i], byDay[i - 1]);
		}
		assert.deepEqual([...new Set(byDay)].sort(), pool);
	});

	test("two uses in one night differ, and the same day reproduces itself", () => {
		const pool = ["east", "west"];
		const rng = () => 0.5;
		beginRecapBatch();
		const first = pickByDay(9, rng, pool, "conf");
		const second = pickByDay(9, rng, pool, "conf");
		endRecapBatch();
		assert.notEqual(first, second);
		beginRecapBatch();
		assert.equal(pickByDay(9, rng, pool, "conf"), first);
		endRecapBatch();
	});
});

describe("facts told once, in English", () => {
	const l10 = (results: boolean[]) =>
		results.map((won, i) => ({
			opp: "BUL",
			home: i % 2 === 0,
			won,
			pts: won ? 105 : 95,
			oppPts: won ? 95 : 105,
		}));

	test("a skid is not restated as recent form", () => {
		// "It was the Suns' eighth straight loss." followed by "The Suns had
		// lost every one of their last seven coming in." is one fact twice,
		// with two numbers that look like they disagree.
		const home = squad(
			{ tid: 1, name: "Hawks" },
			{ name: "Ace Hawk", pid: 11, pts: 27, fg: 10, fga: 18 },
			105,
		);
		const away = squad(
			{
				tid: 2,
				name: "Suns",
				streak: { won: false, count: 8 },
				streakBefore: { won: false, count: 7 },
				last10: l10([false, false, false, false, false, false, false, false]),
			},
			{ name: "Bo Sun", pid: 21, pts: 22, fg: 8, fga: 20 },
			98,
		);
		const g = game([home, away]);
		const recap = getAutoRecap(g);
		clean(recap);
		// The streak is worth saying once; the form note must then stay quiet.
		const streakSaid =
			/straight loss|lost eight in a row|dropped eight straight|eighth in a row|straight losses/.test(
				recap,
			);
		const formSaid =
			/had lost (?:every one of|\w+ of) their last|arrived having dropped|rough stretch for/.test(
				recap,
			);
		assert.ok(streakSaid, recap);
		assert.ok(!formSaid, `skid restated as form:\n${recap}`);
		assert.deepEqual(verifyRecap(recap, g), []);
	});

	// "...ending the Knicks' 6-game winning streak" in the lede, then "It
	// snapped the Knicks' six-game winning streak" in the notes: one fact
	// twice, in two styles.
	test("a streak the winner ended is told once, spelled out", () => {
		for (let gid = 1; gid < 30; gid++) {
			const home = squad(
				{ tid: 1, name: "Kings" },
				{ name: "Ace King", pid: 11, pts: 27, fg: 10, fga: 18 },
				113,
			);
			const away = squad(
				{
					tid: 2,
					name: "Knicks",
					streak: { won: false, count: 1 },
					streakBefore: { won: true, count: 6 },
					last10: l10([false, true, true, true, true, true, true]),
				},
				{ name: "Bo Knick", pid: 21, pts: 22, fg: 8, fga: 20 },
				108,
			);
			const recap = getAutoRecap(game([home, away], { gid }));
			const told = recap.match(
				/six-game winning streak|won six in a row until|six-game run/g,
			);
			assert.strictEqual(told?.length, 1, recap);
			assert.notMatch(recap, /6-game winning streak[^*]*$/, recap);
		}
	});

	// "Isaiah Carter swats 5 as the Hornets slip past the Timberwolves" sat
	// over the night an eleven-game winning streak ended, and "Hawks end the
	// Kings' 9-game winning streak" over a body that never said so.
	test("a long streak ended is the headline, and the body tells it too", () => {
		const make = (gid: number, lost: Partial<RecapTeam>, won = {}) => {
			const home = squad(
				{ tid: 1, name: "Hornets", ...won },
				{ name: "Ace Hornet", pid: 11, pts: 21, fg: 8, fga: 17 },
				110,
			);
			const away = squad(
				{ tid: 2, name: "Wolves", ...lost },
				{ name: "Bo Wolf", pid: 21, pts: 20, fg: 8, fga: 19 },
				104,
			);
			return getAutoRecap(game([home, away], { gid }));
		};
		for (let gid = 1; gid < 30; gid++) {
			const run = make(gid, {
				streak: { won: false, count: 1 },
				streakBefore: { won: true, count: 11 },
				last10: l10([false, true, true, true, true, true, true, true]),
			});
			const [head, ...body] = run.split("\n\n");
			assert.match(head!, /11-game win(?:ning)? streak/, run);
			assert.match(body[0]!, /11-game winning streak/, run);
			clean(run);

			const skid = make(
				gid,
				{},
				{
					streak: { won: true, count: 1 },
					streakBefore: { won: false, count: 8 },
					last10: l10([true, false, false, false, false, false, false]),
				},
			);
			const [skidHead, ...skidBody] = skid.split("\n\n");
			assert.match(skidHead!, /8-game (?:skid|losing streak)/, skid);
			assert.match(skidBody[0]!, /eight-game losing streak/, skid);
			clean(skid);
		}
	});

	test("a skid the headline names is in the body", () => {
		let named = 0;
		for (let gid = 1; gid < 60; gid++) {
			const home = squad(
				{ tid: 1, name: "Nets" },
				{ name: "Ace Net", pid: 11, pts: 18, fg: 7, fga: 15 },
				99,
			);
			const away = squad(
				{
					tid: 2,
					name: "Nuggets",
					streak: { won: false, count: 7 },
					streakBefore: { won: false, count: 6 },
					last10: l10([false, false, false, false, false, false, false]),
				},
				{ name: "Bo Nugget", pid: 21, pts: 17, fg: 7, fga: 18 },
				92,
			);
			// Underdogs, so the upset headlines can name the skid.
			const recap = getAutoRecap(
				game([home, away], { gid, spread: { favTid: 2, points: 7 } }),
			);
			const [head, ...body] = recap.split("\n\n");
			if (/straight|in a row|losing streak/.test(head!)) {
				named += 1;
				assert.match(
					body.join(" "),
					/Nuggets[^.]*(?:straight|in a row|losing streak)|(?:straight|in a row|losing streak)[^.]*Nuggets/,
					recap,
				);
			}
		}
		assert.isAbove(named, 3);
	});

	test("two meetings are 'both', never 'all two'", () => {
		const home = squad(
			{
				tid: 1,
				name: "Hawks",
				seasonSeries: { won: 1, lost: 0, left: 0 },
			},
			{ name: "Ace Hawk", pid: 11, pts: 27, fg: 10, fga: 18 },
			110,
		);
		const away = squad(
			{ tid: 2, name: "Bulls", seasonSeries: { won: 0, lost: 1, left: 0 } },
			{ name: "Bo Bull", pid: 21, pts: 24, fg: 9, fga: 19 },
			101,
		);
		// Every phrasing in the pool, across many seeds.
		for (let gid = 1; gid < 40; gid++) {
			const recap = getAutoRecap(game([home, away], { gid }));
			assert.notMatch(recap, /all two\b/, recap);
		}
	});
});

// "Magic knock off the Knicks 118-113" of a game the 7-point underdogs
// trailed by 20 in the first quarter (10 at the break), and "Down 13" of a
// game trailed by 17: the comeback is the score log's biggest deficit, and
// at 15 or more it outranks the upset.
describe("the deficit a comeback came from", () => {
	const make = (gid: number) => {
		const magic = squad(
			{ tid: 1, name: "Magic", ptsQtrs: [20, 27, 28, 43] },
			{ name: "Obi Jackson", pid: 11, pts: 26, fg: 8, fga: 12 },
			118,
		);
		const knicks = squad(
			{ tid: 2, name: "Knicks", ptsQtrs: [35, 22, 24, 32] },
			{ name: "Walker Ingram", pid: 21, pts: 27, ast: 14, fg: 10, fga: 22 },
			113,
		);
		return game([magic, knicks], {
			gid,
			spread: { favTid: 2, points: 7 },
			flow: {
				leadChanges: 4,
				ties: 3,
				maxLead: [6, 20],
				maxLeadAt: [4, 1],
				lastLead: { side: 0, period: 4, clock: 67, pts: [111, 108] },
			},
		});
	};

	test("is the biggest the log saw, and leads over the upset", () => {
		for (let gid = 900; gid < 915; gid++) {
			const g = make(gid);
			const recap = getAutoRecap(g);
			const top = recap.split("\n\n").slice(0, 2).join(" ");
			assert.match(
				top,
				/20-point|from 20 down|Down 20|rall|come back|came back|erase/,
				recap,
			);
			assert.notMatch(recap, /\b10-point deficit|from 10 down|Down 10,/, recap);
			assert.deepStrictEqual(verifyRecap(recap, g), [], recap);
		}
	});

	test("the accuracy reader holds a deficit to the log", () => {
		const g = make(900);
		assert.deepStrictEqual(
			verifyRecap(
				"**x**\n\nThe Magic erased a 25-point deficit to beat the Knicks 118-113.",
				g,
			).map((v) => v.kind),
			["deficit"],
		);
	});

	// 47-57 at the half. "Tied at N at the break" is a halftime score, not the
	// game's last tie.
	test("the accuracy reader holds a halftime score to the quarters", () => {
		const g = make(900);
		const kinds = (s: string) =>
			verifyRecap(`**x**\n\n${s}`, g).map((v) => v.kind);
		assert.deepStrictEqual(kinds("The Magic trailed 47-57 at halftime."), []);
		assert.deepStrictEqual(kinds("It was 52-52 at halftime."), [
			"halftime score",
		]);
		assert.deepStrictEqual(kinds("The teams were tied at 47 at the break."), [
			"halftime score",
		]);
	});
});

// Up 13 going into the fourth, won by 3: "It was a 13-point game entering
// the fourth" went straight to a three that cut it to one, and the quarter
// that made it close was never told - in all 16 such games of a corpus.
describe("the lead that nearly went", () => {
	test("the losers' last quarter is told, with an article that fits", () => {
		let told = 0;
		for (let gid = 300; gid < 330; gid++) {
			const lakers = squad(
				{ tid: 1, name: "Lakers", ptsQtrs: [30, 28, 30, 19] },
				{ name: "Grant Green", pid: 11, pts: 22, fg: 8, fga: 17 },
				107,
			);
			const bulls = squad(
				{ tid: 2, name: "Bulls", ptsQtrs: [20, 22, 33, 29] },
				{ name: "Xavier Carter", pid: 21, pts: 24, fg: 9, fga: 20 },
				104,
			);
			const g = game([lakers, bulls], {
				gid,
				flow: {
					leadChanges: 2,
					ties: 1,
					maxLead: [21, 2],
					maxLeadAt: [3, 1],
					lastLead: { side: 0, period: 1, clock: 400, pts: [8, 6] },
				},
			});
			const recap = getAutoRecap(g);
			clean(recap);
			// A lead of 21 that ended as a three-point game: the quarter the
			// losers did it in is told, every time.
			assert.match(
				recap,
				/fourth quarter 29-19|\b[Aa] 29-19 fourth quarter/,
				recap,
			);
			told += 1;
			assert.notMatch(
				recap,
				/\ba (?:8|11|18)-|\ba (?:eight|eleven|eighteen)-/,
				recap,
			);
			assert.deepStrictEqual(verifyRecap(recap, g), [], recap);
		}
		assert.isAbove(told, 0);
	});
});

// "It was a 22th straight game out for Amen Green", and "send the Pistons to
// a eighth straight defeat".
describe("ordinals", () => {
	test("past the words, the right suffix", () => {
		assert.strictEqual(ordinal(15), "15th");
		assert.strictEqual(ordinal(16), "16th");
		assert.strictEqual(ordinal(21), "21st");
		assert.strictEqual(ordinal(22), "22nd");
		assert.strictEqual(ordinal(23), "23rd");
		assert.strictEqual(ordinal(111), "111th");
		assert.strictEqual(ordinal(112), "112th");
	});

	test("a number takes the article it sounds like", () => {
		assert.strictEqual(aNum(8), "an 8");
		assert.strictEqual(aNum(81), "an 81");
		assert.strictEqual(aNum(11), "an 11");
		assert.strictEqual(aNum(18), "an 18");
		assert.strictEqual(aNum(115), "a 115");
		assert.strictEqual(aNum(28), "a 28");
	});

	test("a figure, and a finished text, take the article they sound like", () => {
		assert.strictEqual(aFigure("85-80"), "an 85-80");
		assert.strictEqual(aFigure("115-93"), "a 115-93");
		assert.strictEqual(aFigure("11-9"), "an 11-9");
		assert.strictEqual(
			fixArticles(
				"A 18-2 run gave them a 81-point edge in a 115-93 win and a 11-of-15 night.",
			),
			"An 18-2 run gave them an 81-point edge in a 115-93 win and an 11-of-15 night.",
		);
	});

	test("and the article that sounds right", () => {
		assert.strictEqual(aOrdinal(8), "an eighth");
		assert.strictEqual(aOrdinal(11), "an 11th");
		assert.strictEqual(aOrdinal(18), "an 18th");
		assert.strictEqual(aOrdinal(22), "a 22nd");
		assert.strictEqual(aOrdinal(3), "a third");
	});
});

// "Sore achilles kept Anthony Lowry out": a singular tendon ending in s was
// read as a plural, and a man's name lost its capital.
// "The Heat assisted on 31 of their 41 baskets": one team's assists and
// field goals, exactly.
describe("assisted baskets", () => {
	test("are held to one team's box score", () => {
		const a = squad(
			{ tid: 1, name: "Magic", ptsQtrs: [25, 25, 25, 25] },
			{ name: "Obi Jackson", pid: 11, pts: 26, ast: 9, fg: 10, fga: 18 },
			100,
		);
		const b = squad(
			{ tid: 2, name: "Knicks", ptsQtrs: [24, 24, 24, 24] },
			{ name: "Walker Ingram", pid: 21, pts: 27, ast: 4, fg: 11, fga: 22 },
			96,
		);
		const g = game([a, b], { gid: 990 });
		const ast = a.players.reduce((s, p) => s + p.ast, 0);
		const fg = a.players.reduce((s, p) => s + p.fg, 0);
		const kinds = (s: string) =>
			verifyRecap(`**x**\n\n${s}`, g).map((v) => v.kind);
		assert.deepStrictEqual(
			kinds(`The Magic assisted on ${ast} of their ${fg} baskets.`),
			[],
		);
		assert.deepStrictEqual(
			kinds(`The Magic assisted on ${ast + 1} of their ${fg} baskets.`),
			["assists"],
		);
	});
});

describe("injury names in prose", () => {
	test("singular names ending in s keep their article", () => {
		assert.strictEqual(injuryPhrase("Sore Achilles"), "a sore Achilles");
		assert.strictEqual(
			injuryPhrase("Bruised Quadriceps"),
			"a bruised quadriceps",
		);
		assert.strictEqual(
			injuryPhrase("Achilles Tendinitis"),
			"Achilles tendinitis",
		);
		assert.strictEqual(injuryPhrase("Back Spasms"), "back spasms");
		assert.strictEqual(injuryPhrase("Torn ACL"), "a torn ACL");
	});
});

// The reader never counted threes: "They knocked down 18 threes" went
// unchecked against a box score that has every make and attempt.
describe("the accuracy reader counts threes", () => {
	const home = squad(
		{ tid: 1, name: "Hawks" },
		{ name: "Ace Hawk", pid: 11, pts: 27, tp: 5, tpa: 9 },
		110,
	);
	const away = squad(
		{ tid: 2, name: "Bulls" },
		{ name: "Bo Bull", pid: 21, pts: 24, tp: 2, tpa: 6 },
		101,
	);
	const g = game([home, away]);
	// Hawks 5-of-21 (the star 5-of-9, six others 0-of-2), Bulls 2-of-18.
	const kinds = (text: string) =>
		verifyRecap(`**x**\n\n${text}`, g).map((v) => v.kind);

	test("a team's makes, a man's makes and the gap pass", () => {
		assert.deepEqual(kinds("The Hawks knocked down 5 threes."), []);
		assert.deepEqual(kinds("The Hawks made 3 more threes than the Bulls."), []);
		assert.deepEqual(kinds("The Bulls missed 16 of their 18 threes."), []);
	});

	test("a count the box score does not have is caught", () => {
		assert.deepEqual(kinds("The Hawks knocked down 17 threes."), ["threes"]);
		assert.deepEqual(kinds("The Bulls missed 15 of their 18 threes."), [
			"threes",
		]);
	});
});

// A NIGHT OF COMEBACKS. "...the Clippers erased a 15-point deficit to beat
// the Wizards 109-102, and the Bucks erased a 24-point deficit to beat the
// Raptors 101-94" said it the same way twice in one sentence; "the Pistons
// erased a 19-point deficit to beat the Rockets 107-105 to win the series in
// six" stacked one infinitive on another; and "the Nuggets rallied past the
// Knicks 126-106" was a 20-point win.
describe("a night of comebacks", () => {
	const NAMES = [
		"Hawks",
		"Kings",
		"Suns",
		"Jazz",
		"Bulls",
		"Nets",
		"Heat",
		"Magic",
	];
	const match = (
		i: number,
		down: number,
		w: number,
		l: number,
		over: Partial<RecapGame> = {},
		starPts = 22,
	) => {
		const home = squad(
			{ tid: i * 2 + 1, name: NAMES[i * 2]! },
			{ name: `Ace ${NAMES[i * 2]}`, pid: i * 20 + 11, pts: starPts },
			w,
		);
		const away = squad(
			{ tid: i * 2 + 2, name: NAMES[i * 2 + 1]! },
			{ name: `Bo ${NAMES[i * 2 + 1]}`, pid: i * 20 + 21, pts: 18 },
			l,
		);
		return game([home, away], {
			gid: 80 + i,
			flow: {
				leadChanges: 3,
				ties: 2,
				maxLead: [Math.max(w - l, 1), down],
				maxLeadAt: [4, 2],
			},
			...over,
		});
	};

	test("two comebacks in one list are told two ways", () => {
		let both = 0;
		for (let day = 1; day <= 12; day++) {
			const games = [
				match(0, 3, 121, 100, { day }, 41),
				match(1, 16, 109, 102, { day }),
				match(2, 24, 101, 94, { day }),
				match(3, 18, 112, 106, { day }),
			];
			const wrap = getAutoDayRecap({
				season: 2025,
				day,
				playoffs: false,
				games,
			});
			clean(wrap);
			const told = ["16", "24", "18"].filter((n) =>
				[`${n}-point deficit`, ` ${n} down`, ` ${n} points down`].some((t) =>
					wrap.includes(t),
				),
			);
			if (told.length >= 2) {
				both += 1;
			}
			assert.isAtMost(
				wrap.match(/-point deficit to beat/g)?.length ?? 0,
				1,
				wrap,
			);
			assert.notMatch(
				wrap,
				/came back from \d+ down[^.]*came back from \d+ down/,
				wrap,
			);
			assert.notMatch(
				wrap,
				/rallied from \d+ points down[^.]*rallied from \d+ points down/,
				wrap,
			);
		}
		assert.isAbove(both, 0);
	});

	test("a series won from behind does not stack two infinitives", () => {
		for (let day = 1; day <= 12; day++) {
			const games = [
				match(0, 19, 107, 105, { day, playoffs: true }),
				match(1, 13, 124, 111, { day, playoffs: true }),
				match(2, 4, 102, 96, { day, playoffs: true }),
			].map((g, i) => ({
				...g,
				series: {
					round: 1,
					numRounds: 4,
					bestOf: 7,
					homeAbbrev: g.teams[0].abbrev,
					awayAbbrev: g.teams[1].abbrev,
					homeWon: 3,
					awayWon: i === 2 ? 1 : 2,
				},
			}));
			const wrap = getAutoDayRecap({
				season: 2025,
				day,
				playoffs: true,
				games,
			});
			clean(wrap);
			for (const sentence of wrap.split(/(?<=\.)\s+|\n+/)) {
				for (const clause of sentence.split(/, (?:and )?(?=the [A-Z])/)) {
					assert.notMatch(
						clause,
						/\bto (?:beat|top|take down|knock off)\b[^,]*\bto (?:win|close|finish|complete|sweep|take)\b/,
						wrap,
					);
				}
			}
		}
	});

	test("a side that trailed and won by 20 did not rally past anybody", () => {
		for (let day = 1; day <= 12; day++) {
			const games = [
				match(0, 16, 126, 106, { day }, 40),
				match(1, 2, 110, 104, { day }),
				match(2, 2, 99, 92, { day }),
			];
			const wrap = getAutoDayRecap({
				season: 2025,
				day,
				playoffs: false,
				games,
			});
			clean(wrap);
			assert.notMatch(
				wrap,
				/(?:rallied past|stormed back to beat|came back to top) the Kings 126-106/,
				wrap,
			);
		}
	});

	// "Lakers storm back to beat the Heat 109-101 to take Game 1".
	test("a playoff headline won from behind does not stack two infinitives", () => {
		let told = 0;
		for (let gid = 1; gid <= 24; gid++) {
			// 13 down at the half.
			const g = match(0, 13, 109, 101, {
				gid,
				playoffs: true,
				series: {
					round: 1,
					numRounds: 4,
					bestOf: 7,
					homeAbbrev: "HAW",
					awayAbbrev: "KIN",
					homeWon: 0,
					awayWon: 0,
				},
			});
			g.teams[0].ptsQtrs = [20, 22, 30, 37];
			g.teams[1].ptsQtrs = [30, 25, 24, 22];
			const recap = getAutoRecap(g);
			clean(recap);
			const head = recap.split("\n")[0]!;
			if (
				/storm back to beat|come back to top|rally from \d+ down/.test(head)
			) {
				told += 1;
			}
			assert.notMatch(head, /\bto (?:beat|top)\b.* to /, recap);
		}
		assert.isAbove(told, 0);
	});
});

// "Walker Ingram had a double-double of his own, 21 points and 12 assists,
// and Xavier Ingram posted a double-double, 18 points and 10 rebounds.
// Keegan Green finished with a double-double (16 points, 10 assists, and 5
// blocks) for the Lakers." The label is said once a paragraph.
describe("one double-double label a paragraph", () => {
	test("the lines after the first are told plain", () => {
		assert.deepEqual(
			spareDoubleLabels([
				"Walker Ingram had a double-double of his own, 21 points and 12 assists, and Xavier Ingram posted a double-double, 18 points and 10 rebounds.",
				"Keegan Green finished with a double-double (16 points, 10 assists, and 5 blocks) for the Lakers.",
				"Grant Jackson's double-double (13 points and a season-high 12 rebounds) was the best of the Thunder.",
				"Jaden Ellis added a double-double with 14 points and 10 rebounds.",
			]),
			[
				"Walker Ingram had a double-double of his own, 21 points and 12 assists, and Xavier Ingram posted 18 points and 10 rebounds.",
				"Keegan Green finished with 16 points, 10 assists, and 5 blocks for the Lakers.",
				"Grant Jackson (13 points and a season-high 12 rebounds) was the best of the Thunder.",
				"Jaden Ellis added 14 points and 10 rebounds.",
			],
		);
		// A streak of them is not the label, and a triple-double is always
		// called one.
		assert.deepEqual(
			spareDoubleLabels([
				"That is four double-doubles in a row for Franz Jackson.",
				"Cade Jackson came up with a double-double, 18 points and 10 rebounds, and Bo Jackson posted a triple-double (12 points, 10 rebounds, and 10 assists).",
			]),
			[
				"That is four double-doubles in a row for Franz Jackson.",
				"Cade Jackson came up with a double-double, 18 points and 10 rebounds, and Bo Jackson posted a triple-double (12 points, 10 rebounds, and 10 assists).",
			],
		);
	});

	test("a game full of them says it once a paragraph", () => {
		for (let gid = 1; gid <= 20; gid++) {
			const home = squad(
				{ tid: 1, name: "Lakers" },
				{ name: "Ace Laker", pid: 11, pts: 31, fg: 12, fga: 21 },
				118,
			);
			home.players[1] = { ...home.players[1]!, name: "Cy Laker", reb: 12 };
			home.players[2] = { ...home.players[2]!, name: "Di Laker", ast: 11 };
			const away = squad(
				{ tid: 2, name: "Kings" },
				{ name: "Rex King", pid: 21, pts: 22, reb: 13, fg: 9, fga: 19 },
				104,
			);
			away.players[1] = { ...away.players[1]!, name: "Al King", ast: 10 };
			const g = game([home, away], { gid });
			const recap = getAutoRecap(g);
			clean(recap);
			for (const para of recap.split("\n\n").slice(1)) {
				assert.isAtMost(
					para.match(/\bdouble-double\b(?!s)/g)?.length ?? 0,
					1,
					recap,
				);
			}
			assert.deepEqual(verifyRecap(recap, g), [], recap);
		}
	});
});

// "Naji Green supplied 19 points and Keegan Green 16 for the Lakers. Shots
// fell for the Lakers - 54.2% from the field."
describe("not 'for the Lakers' twice running", () => {
	test("a stock line right behind one takes a sibling's shape", () => {
		assert.deepEqual(
			spareForThe([
				"Naji Green supplied 19 points and Keegan Green 16 for the Lakers.",
				"Shots fell for the Lakers - 54.2% from the field.",
				"Vince King led the scoring with 22 points for the Trail Blazers.",
				"It came from everywhere for the Trail Blazers - seven in double figures.",
				"Payton Dunn finished with 25 points for the 76ers.",
				"Up next for the 76ers: the Timberwolves, on the road.",
				"Amen Hayes sat out for the Heat.",
				"Next up for the Heat is the Nuggets, at home.",
			]),
			[
				"Naji Green supplied 19 points and Keegan Green 16 for the Lakers.",
				"The Lakers shot 54.2% from the field.",
				"Vince King led the scoring with 22 points for the Trail Blazers.",
				"Seven Trail Blazers reached double figures.",
				"Payton Dunn finished with 25 points for the 76ers.",
				"The 76ers face the Timberwolves next, on the road.",
				"Amen Hayes sat out for the Heat.",
				"The Heat face the Nuggets next, at home.",
			],
		);
		// Not after a sentence about somebody else.
		const apart = [
			"Payton Dunn finished with 25 points for the Mavericks.",
			"Up next for the Lakers: the Bulls, on the road.",
		];
		assert.deepEqual(spareForThe(apart), apart);
	});
});

// "Evan Foster, who came in averaging 14.7 points a game, racked up 27
// points and 7 assists on 10-of-15 shooting as the Rockets stunned the
// Thunder in Game 1 of the First Round despite 33 points and 12 assists from
// Darius Jackson" - 42 words. The average goes in a lede with room for it,
// and otherwise in the body.
describe("a lede with room for the average", () => {
	const make = (gid: number, threes: number, playoffs: boolean) => {
		const home = squad(
			{ tid: 1, name: "Rockets" },
			{
				name: "Evan Foster",
				pid: 11,
				pts: 30,
				fg: 11,
				fga: 22,
				tp: threes,
				tpa: 10,
				ft: 8 - threes,
				fta: 9,
				seasonAvg: {
					gp: 20,
					min: 30,
					pts: 14.7,
					reb: 4,
					ast: 3,
					stl: 1,
					blk: 0,
					tov: 2,
					fgp: 44,
					tpp: 35,
					ftp: 80,
				},
			},
			112,
		);
		const away = squad(
			{ tid: 2, name: "Thunder" },
			{ name: "Bo Thunder", pid: 21, pts: 22, fg: 9, fga: 20 },
			101,
		);
		return game([home, away], {
			gid,
			playoffs,
			...(playoffs
				? {
						series: {
							round: 1,
							numRounds: 4,
							bestOf: 7,
							homeAbbrev: home.abbrev,
							awayAbbrev: away.abbrev,
							homeWon: 0,
							awayWon: 0,
						},
					}
				: {}),
		});
	};

	test("not beside a flourish or a series, and the body tells it", () => {
		let roomy = 0;
		for (let gid = 1; gid <= 30; gid++) {
			for (const [threes, playoffs] of [
				[6, false],
				[2, true],
				[2, false],
			] as const) {
				const g = make(gid, threes, playoffs);
				const recap = getAutoRecap(g);
				clean(recap);
				const body = recap.split("\n\n").slice(1);
				// The lede, or the star's own sentence after a result lede.
				const lead = body[0]!;
				if (threes === 6 || playoffs) {
					assert.notInclude(lead, "who came in averaging", recap);
				} else if (recap.includes("14.7")) {
					// In the lede's own clause, or in the note on his night
					// that follows his line.
					roomy += 1;
				}
				assert.isAtMost(recap.match(/14\.7/g)?.length ?? 0, 1, recap);
				if (threes === 6 && !playoffs) {
					assert.include(recap, "14.7", recap);
				}
				assert.deepEqual(verifyRecap(recap, g), [], recap);
			}
		}
		assert.isAbove(roomy, 0);
	});
});

// "The Wizards were up 8 at the half, 60-52. Going into the fourth, the
// Wizards were up 2." The score going into the last quarter is told against
// the half that was just told.
describe("the fourth told against the half", () => {
	const make = (gid: number, wq: number[], lq: number[]) => {
		const home = squad(
			{ tid: 1, name: "Wizards", ptsQtrs: wq },
			{ name: "Ace Wizard", pid: 11, pts: 26, fg: 10, fga: 20 },
			wq.reduce((a, b) => a + b, 0),
		);
		const away = squad(
			{ tid: 2, name: "Kings", ptsQtrs: lq },
			{ name: "Rex King", pid: 21, pts: 22, fg: 9, fga: 20 },
			lq.reduce((a, b) => a + b, 0),
		);
		return game([home, away], { gid });
	};

	test("not the same side 'up' twice running", () => {
		let told = 0;
		for (let gid = 1; gid <= 30; gid++) {
			for (const [wq, lq] of [
				// Up 8 at the half, 2 after three, won by 3.
				[
					[30, 30, 20, 22],
					[25, 27, 26, 21],
				],
				// Up 4 at the half, 9 after three, won by 4.
				[
					[28, 26, 30, 18],
					[26, 24, 25, 23],
				],
			]) {
				const g = make(gid, wq!, lq!);
				const recap = getAutoRecap(g);
				clean(recap);
				for (const para of recap.split("\n\n").slice(1)) {
					const sentences = para.split(/(?<=\.) (?=[A-Z])/);
					for (let i = 1; i < sentences.length; i++) {
						const cur = sentences[i]!;
						if (
							/going into the fourth/.test(cur) &&
							/\b(?:half|halftime|break)\b/.test(sentences[i - 1]!) &&
							/Wizards/.test(sentences[i - 1]!)
						) {
							assert.notMatch(
								cur,
								/Wizards were|were \d+ up|were up \d+/,
								recap,
							);
						}
					}
					// The half and where it stood after three are one sentence
					// now, with one subject: "led 60-52 at halftime and 80-78
					// after three quarters".
					for (const cur of sentences) {
						if (
							/\b(?:half|halftime|break)\b/.test(cur) &&
							/after three quarters|going into the fourth|end of the third/.test(
								cur,
							)
						) {
							told += 1;
							assert.isAtMost(
								cur.match(/\b(?:The )?Wizards (?:were|led)\b/g)?.length ?? 0,
								1,
								recap,
							);
						}
					}
				}
				assert.deepEqual(verifyRecap(recap, g), [], recap);
			}
		}
		assert.isAbove(told, 0);
	});

	test("the reader holds the new forms to the quarters", () => {
		const g = make(1, [30, 30, 20, 30], [25, 27, 26, 22]);
		const kinds = (text: string) =>
			verifyRecap(`**x**\n\n${text}`, g).map((v) => v.kind);
		assert.deepEqual(
			kinds("The lead was down to 2 going into the fourth."),
			[],
		);
		assert.deepEqual(kinds("It was down to 2 going into the fourth."), []);
		assert.deepEqual(kinds("The lead was down to 3 going into the fourth."), [
			"margin entering a quarter",
		]);
		assert.deepEqual(kinds("The lead had grown to 9 going into the fourth."), [
			"margin entering a quarter",
		]);
		assert.deepEqual(kinds("The lead was out to 9 going into the fourth."), [
			"margin entering a quarter",
		]);
	});
});

// "The Pelicans led 59-39 at halftime. From there, they led by as many as
// 27." After a sentence that said "led", the peak is the lead's.
describe("not 'led' twice running", () => {
	test("the peak after a halftime lead is the lead's", () => {
		let told = 0;
		for (let gid = 1; gid <= 40; gid++) {
			const home = squad(
				{ tid: 1, name: "Pelicans", ptsQtrs: [30, 30, 32, 20] },
				{ name: "Ace Pelican", pid: 11, pts: 26, fg: 10, fga: 20 },
				112,
			);
			const away = squad(
				{ tid: 2, name: "Kings", ptsQtrs: [28, 24, 22, 28] },
				{ name: "Rex King", pid: 21, pts: 22, fg: 9, fga: 20 },
				102,
			);
			const g = game([home, away], {
				gid,
				flow: { leadChanges: 2, ties: 1, maxLead: [20, 3], maxLeadAt: [3, 1] },
			});
			const recap = getAutoRecap(g);
			clean(recap);
			for (const para of recap.split("\n\n").slice(1)) {
				const sentences = para.split(/(?<=\.) (?=[A-Z])/);
				for (let i = 1; i < sentences.length; i++) {
					if (/ led \d+-\d+/.test(sentences[i - 1]!)) {
						assert.notMatch(sentences[i]!, /\bled by as many as\b/, recap);
					}
				}
				// And inside one sentence: "led 60-52 at halftime and by as many
				// as 20", never "led ... and led by as many as".
				for (const cur of sentences) {
					assert.notMatch(cur, / led \d+-\d+[^.]* led by as many as/, recap);
					if (/ led \d+-\d+ at halftime and /.test(cur)) {
						told += 1;
					}
				}
			}
			assert.deepEqual(verifyRecap(recap, g), [], recap);
		}
		assert.isAbove(told, 0);
	});
});

// THE DECK'S STORY IS THE BODY'S. "Hawks rally past the Pistons from 20
// down" over "Isaiah Ellis had a night-high 36 points... in the Pistons'
// 123-106 loss to the Hawks"; "Celtics rally past the Magic from 20 down"
// over a body that never gave the game, because the Knicks had also won
// 103-100; and "Payton Lowry's 28 powers the Spurs past the Bucks" over a
// body without Payton Lowry.
describe("the deck and the headline are told below", () => {
	const NAMES = [
		"Hawks",
		"Pistons",
		"Celtics",
		"Magic",
		"Knicks",
		"Mavericks",
		"Suns",
		"Jazz",
		"Bulls",
		"Nets",
	];
	const match = (
		i: number,
		w: number,
		l: number,
		opts: { down?: number; star?: number; loserStar?: number } = {},
	) => {
		const home = squad(
			{ tid: i * 2 + 1, name: NAMES[i * 2]! },
			{
				name: `Ace ${NAMES[i * 2]}`,
				pid: i * 20 + 11,
				pts: opts.star ?? 22,
				fg: 9,
				fga: 19,
			},
			w,
		);
		const away = squad(
			{ tid: i * 2 + 2, name: NAMES[i * 2 + 1]! },
			{
				name: `Bo ${NAMES[i * 2 + 1]}`,
				pid: i * 20 + 21,
				pts: opts.loserStar ?? 18,
				fg: 8,
				fga: 18,
			},
			l,
		);
		return game([home, away], {
			gid: 80 + i,
			flow: {
				leadChanges: 3,
				ties: 2,
				maxLead: [Math.max(w - l, 1), opts.down ?? 4],
				maxLeadAt: [4, 2],
			},
		});
	};

	test("a headline comeback is told, and a shared final does not hide a game", () => {
		let deckComebacks = 0;
		for (let day = 1; day <= 15; day++) {
			const games = [
				// The marquee: a big night.
				match(0, 121, 100, { star: 44 }),
				// A comeback whose loser had the night's second line.
				match(1, 103, 100, { down: 20, loserStar: 38 }),
				// Another 103-100, told through its star.
				match(2, 103, 100, { star: 36 }),
				match(3, 110, 97),
				match(4, 99, 92),
			].map((g) => ({ ...g, day }));
			const wrap = getAutoDayRecap({
				season: 2025,
				day,
				playoffs: false,
				games,
			});
			clean(wrap);
			const [deck = "", ...rest] = wrap.split("\n\n");
			const body = rest.join(" ");
			for (const t of [
				"Hawks",
				"Pistons",
				"Celtics",
				"Magic",
				"Knicks",
				"Mavericks",
				"Suns",
				"Jazz",
				"Bulls",
				"Nets",
			]) {
				assert.include(body, t, wrap);
			}
			const cb = /(\w+) rally from (\d+) down/.exec(deck);
			if (cb) {
				deckComebacks += 1;
				assert.match(
					body,
					new RegExp(
						`${cb[2]}(?:-point deficit| down| points down)|trailing by ${cb[2]}`,
					),
					wrap,
				);
			}
		}
		assert.isAbove(deckComebacks, 0);
	});

	test("the headline's man is named below it", () => {
		let told = 0;
		for (let day = 1; day <= 15; day++) {
			// Payton has the line; Vince hit the go-ahead three.
			const spurs = squad(
				{ tid: 1, name: "Spurs" },
				{ name: "Payton Spur", pid: 11, pts: 34, reb: 9, fg: 13, fga: 22 },
				118,
			);
			spurs.players[1] = { ...spurs.players[1]!, name: "Vince Spur", pid: 12 };
			const bucks = squad(
				{ tid: 2, name: "Bucks" },
				{ name: "Bo Buck", pid: 21, pts: 24 },
				116,
			);
			const series = (home: RecapTeam, away: RecapTeam) => ({
				round: 2,
				numRounds: 4,
				bestOf: 7,
				homeAbbrev: home.abbrev,
				awayAbbrev: away.abbrev,
				homeWon: 2,
				awayWon: 0,
			});
			const marquee = game([spurs, bucks], {
				gid: 70,
				day,
				playoffs: true,
				series: series(spurs, bucks),
				flow: {
					leadChanges: 9,
					ties: 4,
					maxLead: [8, 6],
					maxLeadAt: [2, 3],
					lastLead: {
						side: 0,
						pid: 12,
						period: 4,
						clock: 85,
						pts: [115, 113],
						by: 3,
					},
					finish: [ev(0, 12, 3, "tp", 4, 85, [115, 113])],
				},
			});
			const others = [
				squad({ tid: 3, name: "Suns" }, { name: "Cy Sun", pid: 31 }, 104),
				squad({ tid: 4, name: "Jazz" }, { name: "Di Jazz", pid: 41 }, 96),
			] as [RecapTeam, RecapTeam];
			const wrap = getAutoDayRecap({
				season: 2025,
				day,
				playoffs: true,
				games: [
					marquee,
					game(others, {
						gid: 71,
						day,
						playoffs: true,
						series: series(others[0], others[1]),
					}),
				],
			});
			clean(wrap);
			const [head, ...rest] = wrap.split("\n\n");
			const body = rest.filter((p) => !/^\*[^\n]*\*$/.test(p)).join(" ");
			for (const name of ["Payton Spur", "Vince Spur"]) {
				if (head!.includes(name)) {
					told += 1;
					assert.include(body, name, wrap);
				}
			}
		}
		assert.isAbove(told, 0);
	});
});

// "The bigger picture: the Timberwolves (4-1) hold a narrow lead in the
// Western Conference" - six games in, nothing. A perfect start is a story.
describe("the standings once there are some", () => {
	const slate = (day: number) => [
		game(
			[
				squad(
					{ tid: 1, name: "Hawks" },
					{ name: "Ace Hawk", pid: 11, pts: 30 },
					112,
				),
				squad({ tid: 2, name: "Kings" }, { name: "Rex King", pid: 21 }, 101),
			],
			{ gid: 1, day },
		),
		game(
			[
				squad({ tid: 3, name: "Suns" }, { name: "Cy Sun", pid: 31 }, 104),
				squad({ tid: 4, name: "Jazz" }, { name: "Di Jazz", pid: 41 }, 96),
			],
			{ gid: 2, day },
		),
	];
	// The leader is news on a night that changed the top: the unbeaten
	// Hawks won again, the Kings lost.
	const conf = (won: number, lost: number) => ({
		name: "Western Conference",
		teams: [
			{
				rank: 1,
				tid: lost === 0 ? 1 : 2,
				abbrev: lost === 0 ? "HAW" : "KIN",
				region: "",
				name: lost === 0 ? "Hawks" : "Kings",
				won,
				lost,
				gb: 0,
			},
			{
				rank: 2,
				tid: 5,
				abbrev: "NET",
				region: "",
				name: "Nets",
				won: won - 1,
				lost: lost + 1,
				gb: 1,
			},
		],
	});
	const wrap = (won: number, lost: number, day: number) =>
		getAutoDayRecap({
			season: 2025,
			day,
			playoffs: false,
			games: slate(day),
			standings: { day, confs: [conf(won, lost)] },
		});

	test("a 4-1 or 6-2 leader is not news; 5-0 and 9-3 are", () => {
		for (let day = 1; day <= 8; day++) {
			assert.notMatch(wrap(4, 1, day), /\bthe West\b/, wrap(4, 1, day));
			assert.notMatch(wrap(6, 2, day), /\bthe West\b/, wrap(6, 2, day));
			assert.match(wrap(5, 0, day), /\bthe West\b/, wrap(5, 0, day));
			assert.match(wrap(9, 3, day), /\bthe West\b/, wrap(9, 3, day));
		}
	});
});

// "Suns end a 7-game skid" over a body whose roundup filled up before the
// Suns' game came round; "Keegan Brooks triple-doubles" over "Keegan
// Brooks' 37 points, 13 rebounds, and 13 assists came in the Celtics' loss".
describe("every headline game is told, and a triple-double by name", () => {
	const NAMES = [
		"Hawks",
		"Kings",
		"Suns",
		"Jazz",
		"Bulls",
		"Nets",
		"Heat",
		"Magic",
		"Knicks",
		"Lakers",
		"Bucks",
		"Spurs",
		"Pacers",
		"Nuggets",
		"Hornets",
		"Pistons",
		"Clippers",
		"Rockets",
		"Celtics",
		"Raptors",
	];
	const pair = (i: number, w: number, l: number, day: number) => {
		const home = squad(
			{ tid: i * 2 + 1, name: NAMES[i * 2]! },
			{ name: `Ace ${NAMES[i * 2]}`, pid: i * 20 + 11, pts: 20 + (i % 4) },
			w,
		);
		const away = squad(
			{ tid: i * 2 + 2, name: NAMES[i * 2 + 1]! },
			{ name: `Bo ${NAMES[i * 2 + 1]}`, pid: i * 20 + 21, pts: 17 },
			l,
		);
		return game([home, away], { gid: 300 + i, day });
	};

	test("a headline's skid-ender is told on a full night", () => {
		let told = 0;
		for (let day = 1; day <= 12; day++) {
			const games = Array.from({ length: 10 }, (_, i) =>
				pair(i, 110 + (i % 5), 100 + (i % 3), day),
			);
			// The Suns end a seven-game skid in a plain 10-point win, the
			// quietest game of a ten-game night: the others' best men score
			// 24 to 33.
			games.forEach((g, i) => {
				g.teams[0].players[0]!.pts = 24 + i;
			});
			games[1]!.teams[0].players[0]!.pts = 12;
			games[1]!.teams[0].streakBefore = { won: false, count: 7 };
			const wrap = getAutoDayRecap({
				season: 2025,
				day,
				playoffs: false,
				games,
			});
			clean(wrap);
			const [deck = ""] = wrap.split("\n\n");
			if (/Suns (?:end|snap)/.test(deck)) {
				told += 1;
				const body = wrap.split("\n\n").slice(1).join(" ");
				assert.match(body, /Suns/, wrap);
				assert.match(body, /seven-game|7-game/, wrap);
			}
		}
		assert.isAbove(told, 0);
	});

	test("a losing triple-double is called one", () => {
		let told = 0;
		for (let day = 1; day <= 12; day++) {
			const games = Array.from({ length: 4 }, (_, i) =>
				pair(i, 112 + i, 104, day),
			);
			// The Kings' man: 37, 13 and 13 in an 8-point loss.
			games[0]!.teams[1].players[0] = {
				...games[0]!.teams[1].players[0]!,
				pts: 37,
				reb: 13,
				ast: 13,
				fg: 14,
				fga: 26,
			};
			const wrap = getAutoDayRecap({
				season: 2025,
				day,
				playoffs: false,
				games,
			});
			clean(wrap);
			const body = wrap
				.split("\n\n")
				.slice(1)
				.filter((p) => !/^\*[^\n]*\*$/.test(p))
				.join(" ");
			if (body.includes("37 points")) {
				told += 1;
				assert.match(
					body,
					/triple-double[^.]*37 points|37 points[^.]*triple-double/,
					wrap,
				);
			}
		}
		assert.isAbove(told, 0);
	});
});

// "The Pistons held off the Mavericks" of a game they trailed 87-79 after
// three; "The Nuggets handled the Hornets 115-110" of one in which a
// 15-point lead came down to five. The verb fits the arc.
describe("the verb fits the arc", () => {
	const make = (gid: number, wq: number[], lq: number[], flow: GameFlow) => {
		const home = squad(
			{ tid: 1, name: "Pistons", ptsQtrs: wq },
			{ name: "Ace Piston", pid: 11, pts: 27, ast: 6, fg: 10, fga: 20 },
			wq.reduce((a, b) => a + b, 0),
		);
		const away = squad(
			{ tid: 2, name: "Mavericks", ptsQtrs: lq },
			{ name: "Bo Maverick", pid: 21, pts: 24, fg: 9, fga: 20 },
			lq.reduce((a, b) => a + b, 0),
		);
		return game([home, away], { gid, flow });
	};

	test("behind after three, they rallied; a lead let go was not handled", () => {
		for (let gid = 1; gid <= 40; gid++) {
			// 79-87 after three, 115-107 at the end, in front for good at 4:51.
			const rally = make(gid, [28, 28, 23, 36], [27, 28, 32, 20], {
				leadChanges: 6,
				ties: 3,
				maxLead: [8, 12],
				maxLeadAt: [4, 3],
				lastLead: { side: 0, period: 4, clock: 291, pts: [100, 99] },
			});
			const r1 = getAutoRecap(rally);
			clean(r1);
			const [head1, lede1] = r1.split("\n\n");
			assert.notMatch(
				`${head1} ${lede1!.split(/(?<=\.) /)[0]}`,
				/\bhel[dl] off\b|\bsurviv|\bhandle|cruise|roll(?:s|ed)? past/,
				r1,
			);
			assert.deepEqual(verifyRecap(r1, rally), [], r1);

			// Up 20 in the second, won by five.
			const blown = make(gid, [32, 33, 25, 25], [22, 23, 33, 32], {
				leadChanges: 1,
				ties: 1,
				maxLead: [20, 2],
				maxLeadAt: [2, 1],
				lastLead: { side: 0, period: 1, clock: 600, pts: [5, 4] },
			});
			const r2 = getAutoRecap(blown);
			clean(r2);
			const [head2, lede2] = r2.split("\n\n");
			assert.notMatch(
				`${head2} ${lede2!.split(/(?<=\.) /)[0]}`,
				/\bhandle|cruise|roll(?:s|ed)? past|r[au]n away|pull(?:s|ed)? away|blow(?:s|ed)? out|\brout/,
				r2,
			);
			assert.deepEqual(verifyRecap(r2, blown), [], r2);
		}
	});
});

// "They were still 18 up going into the fourth. Quentin Ingram forced
// overtime on a three-pointer at the buzzer" skipped the quarter that got
// the Pelicans there, and left Quentin Ingram's club to a guess; "...and
// regulation ended tied at 93. They ran off 18 straight points in the
// third" told the third quarter after the fourth.
describe("an overtime game told in order", () => {
	test("an 18-point lead lost in the fourth is told before the tie", () => {
		let told = 0;
		for (let gid = 1; gid <= 30; gid++) {
			const home = squad(
				{ tid: 1, name: "Raptors", ptsQtrs: [24, 18, 30, 16, 9] },
				{ name: "Ace Raptor", pid: 11, pts: 26, fg: 10, fga: 21 },
				97,
			);
			const away = squad(
				{ tid: 2, name: "Pelicans", ptsQtrs: [14, 16, 24, 34, 6] },
				{ name: "Quentin Pelican", pid: 21, pts: 25, fg: 9, fga: 20 },
				94,
			);
			const g = game([home, away], {
				gid,
				overtimes: 1,
				flow: {
					leadChanges: 2,
					ties: 2,
					maxLead: [23, 2],
					maxLeadAt: [3, 5],
					lastLead: { side: 0, pid: 11, period: 5, clock: 30, pts: [95, 94] },
					finish: [
						ev(1, 21, 3, "tp", 4, 0.2, [88, 88]),
						ev(1, 22, 2, "rim", 5, 200, [90, 92]),
						ev(0, 11, 3, "tp", 5, 30, [95, 94]),
						ev(0, 12, 2, "ft", 5, 5, [97, 94]),
					],
				},
			});
			const recap = getAutoRecap(g);
			clean(recap);
			assert.match(
				recap,
				/(?:took|won) the fourth quarter 34-16|34-16 fourth/,
				recap,
			);
			for (const para of recap.split("\n\n").slice(1)) {
				const sentences = para.split(/(?<=\.) (?=[A-Z])/);
				sentences.forEach((s, i) => {
					if (/^Quentin Pelican\b.*(?:forced overtime|to overtime)/.test(s)) {
						told += 1;
						assert.include(sentences[i - 1] ?? "", "Pelicans", recap);
					}
				});
			}
			assert.deepEqual(verifyRecap(recap, g), [], recap);
		}
		assert.isAbove(told, 0);
	});

	test("a run in the third goes before regulation's end", () => {
		for (let gid = 1; gid <= 30; gid++) {
			const home = squad(
				{ tid: 1, name: "Wizards", ptsQtrs: [20, 23, 30, 20, 16] },
				{ name: "Ace Wizard", pid: 11, pts: 33, fg: 12, fga: 24 },
				109,
			);
			const away = squad(
				{ tid: 2, name: "Warriors", ptsQtrs: [30, 31, 14, 18, 15] },
				{ name: "Bo Warrior", pid: 21, pts: 23, fg: 9, fga: 20 },
				108,
			);
			const g = game([home, away], {
				gid,
				overtimes: 1,
				flow: {
					leadChanges: 4,
					ties: 3,
					maxLead: [4, 21],
					maxLeadAt: [5, 2],
					run: { side: 0, pts: 18, period: 3, clock: 400, endPeriod: 3 },
					lastLead: { side: 0, pid: 11, period: 5, clock: 73, pts: [104, 103] },
				},
			});
			const recap = getAutoRecap(g);
			clean(recap);
			const run = recap.indexOf("18 straight points");
			const end = recap.indexOf("regulation ended");
			if (run >= 0 && end >= 0) {
				assert.isBelow(run, end, recap);
			}
			assert.deepEqual(verifyRecap(recap, g), [], recap);
		}
	});
});

// THE PART OF THE GAME THE FINISH NEEDS. Each of these left a story that
// jumped from a big lead to a one-possession finish with nothing between.
describe("how it got close", () => {
	const story = (hq: number[], aq: number[], flow: GameFlow, overtimes = 0) => {
		const sum = (q: number[]) => q.reduce((a, b) => a + b, 0);
		const home = squad(
			{ tid: 1, name: "Hawks", ptsQtrs: hq },
			{ name: "Ace Hawk", pid: 11, pts: 27, reb: 7, fg: 10, fga: 19 },
			sum(hq),
		);
		const away = squad(
			{ tid: 2, name: "Bulls", ptsQtrs: aq },
			{ name: "Bo Bull", pid: 21, pts: 24, reb: 9, fg: 9, fga: 20 },
			sum(aq),
		);
		return (gid: number) => {
			const g = game([home, away], { gid, flow, overtimes });
			const recap = getAutoRecap(g);
			clean(recap);
			assert.deepEqual(verifyRecap(recap, g), [], recap);
			return recap;
		};
	};

	test("a lead stretched to 20 and nearly lost says who made it close", () => {
		const recap = story([28, 27, 30, 20], [25, 22, 23, 32], {
			leadChanges: 1,
			ties: 1,
			maxLead: [20, 2],
			maxLeadAt: [4, 1],
			lastLead: { side: 0, period: 1, clock: 600, pts: [5, 3], by: 2 },
		});
		let told = 0;
		for (let gid = 1; gid <= 12; gid++) {
			const text = recap(gid);
			if (/as many as 20/.test(text)) {
				assert.match(
					text,
					/Bulls (?:took|won) the fourth quarter 32-20|32-20 fourth quarter got the Bulls/,
					text,
				);
				told += 1;
			}
		}
		assert.isAbove(told, 0);
	});

	test("a lead that came back in the last quarter says so", () => {
		const recap = story([26, 26, 30, 20], [24, 24, 22, 29], {
			leadChanges: 4,
			ties: 2,
			maxLead: [14, 2],
			maxLeadAt: [3, 4],
			lastLead: { side: 0, period: 4, clock: 70, pts: [100, 99], by: 2 },
		});
		let told = 0;
		for (let gid = 1; gid <= 12; gid++) {
			const text = recap(gid);
			if (/as many as 14/.test(text)) {
				assert.match(
					text,
					/Bulls (?:took|won) the fourth quarter 29-20|29-20 fourth quarter got the Bulls/,
					text,
				);
				told += 1;
			}
		}
		assert.isAbove(told, 0);
	});

	test("up at the half, down after it, winners in overtime", () => {
		const recap = story(
			[30, 28, 18, 24, 12],
			[25, 23, 35, 17, 8],
			{
				leadChanges: 3,
				ties: 2,
				maxLead: [12, 12],
				maxLeadAt: [2, 3],
				lastLead: { side: 0, period: 5, clock: 150, pts: [104, 102], by: 2 },
			},
			1,
		);
		for (let gid = 1; gid <= 12; gid++) {
			const text = recap(gid);
			assert.match(
				text,
				/Hawks [^.]*58-48[^.]*, but the Bulls were up 7 going into the fourth\. (?:The Hawks|They) (?:won|took) the fourth quarter 24-17\b/,
				text,
			);
		}
	});
});

test("the checker holds 'in just N minutes' to his minutes", () => {
	const home = squad(
		{ tid: 1, name: "Hawks" },
		{ name: "Ace Hawk", pid: 11, pts: 30, min: 26, fg: 11, fga: 18 },
		130,
	);
	const away = squad(
		{ tid: 2, name: "Bulls" },
		{ name: "Bo Bull", pid: 21, pts: 20 },
		100,
	);
	const g = game([home, away]);
	const said = (min: number) =>
		verifyRecap(
			`**Hawks rout the Bulls**\n\nAce Hawk scored 30 points in just ${min} minutes as the Hawks routed the Bulls 130-100.`,
			g,
		).filter((v) => v.kind === "minutes");
	assert.lengthOf(said(26), 0);
	assert.lengthOf(said(22), 1);
});
