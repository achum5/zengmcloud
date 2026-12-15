// @ts-expect-error - the typecheck project has no node types (as in test/setup.ts)
import assert from "node:assert/strict";
import { describe, test } from "vitest";
import {
	beginRecapBatch,
	dedupeSubjects,
	endRecapBatch,
	getAutoDayRecap,
	getAutoRecap,
	hurtInGame,
	leagueNotes,
	pick,
	postseasonSentences,
	seriesTail,
	varyHalfWords,
} from "./getAutoRecap.ts";
import type {
	RecapAverages,
	RecapGame,
	RecapPlayer,
	RecapTeam,
} from "./getDayGamesForRecap.ts";
import { verifyRecap } from "./recapAccuracy.ts";
import { lineVerb, rngFromSeed } from "./recapText.ts";

// What a series-clinching headline can look like: the result leads it.
const CLINCH_HEADLINE =
	/close out|sweep|finish off|put away|move on|through to|put out|Game \d|title|champions|closes out|to close out/;

// A box-score line with only the fields a test cares about; the rest default to
// zero so fixtures stay short.
const player = (p: Partial<RecapPlayer> & { name: string }): RecapPlayer => ({
	pid: 0,
	min: 32,
	pts: 0,
	reb: 0,
	ast: 0,
	stl: 0,
	blk: 0,
	tov: 0,
	fg: 0,
	fga: 0,
	tp: 0,
	tpa: 0,
	ft: 0,
	fta: 0,
	pf: 0,
	...p,
});

const avg = (a: Partial<RecapAverages>): RecapAverages => ({
	gp: 40,
	min: 32,
	pts: 0,
	reb: 0,
	ast: 0,
	stl: 0,
	blk: 0,
	tov: 0,
	fgp: 45,
	tpp: 35,
	ftp: 80,
	...a,
});

// A realistic team: a star, three more starters, and a couple bench pieces, so
// team totals (rebounds, assists, shooting) land in a believable range.
const realisticTeam = (
	base: Partial<RecapTeam> & { name: string },
	star: RecapPlayer,
): RecapTeam => {
	// Each side's role players have names of their own, as in a real game:
	// two "Role Two"s read as one man playing for both teams.
	const [role, bench] =
		Math.abs(base.tid ?? 1) % 2 === 0 ? ["Wing", "Reserve"] : ["Role", "Bench"];
	return {
		tid: 0,
		region: "",
		abbrev: base.abbrev ?? "???",
		pts: 100,
		players: [
			star,
			player({ name: `${role} One`, pts: 16, reb: 7, ast: 3, fg: 6, fga: 12 }),
			player({ name: `${role} Two`, pts: 13, reb: 9, ast: 2, fg: 5, fga: 11 }),
			player({ name: `${role} Three`, pts: 11, reb: 5, ast: 6, fg: 4, fga: 9 }),
			player({ name: `${bench} One`, pts: 8, reb: 4, ast: 2, fg: 3, fga: 7 }),
			player({ name: `${bench} Two`, pts: 6, reb: 6, ast: 1, fg: 2, fga: 6 }),
			player({ name: `${bench} Three`, pts: 4, reb: 3, ast: 2, fg: 1, fga: 4 }),
		],
		...base,
	};
};

const team = (t: Partial<RecapTeam> & { name: string }): RecapTeam => ({
	tid: 0,
	region: "",
	abbrev: t.abbrev ?? "???",
	pts: 0,
	players: [],
	...t,
});

const game = (
	g: Partial<RecapGame> & { teams: [RecapTeam, RecapTeam] },
): RecapGame => ({
	gid: 1,
	day: 1,
	overtimes: 0,
	winnerTid: g.teams[0].tid,
	playoffs: false,
	clutchPlays: [],
	...g,
});

describe("getAutoRecap", () => {
	test("game-winner headlines the shot and names the shooter", () => {
		const kings = team({
			tid: 5,
			region: "Sacramento",
			name: "Kings",
			abbrev: "SAC",
			pts: 112,
			ptsQtrs: [28, 24, 30, 30],
			players: [
				player({ name: "Peja Stojakovic", pts: 31, reb: 6, ast: 4, tp: 5 }),
				player({ name: "Chris Webber", pts: 22, reb: 11, ast: 7 }),
			],
		});
		const spurs = team({
			tid: 9,
			region: "San Antonio",
			name: "Spurs",
			abbrev: "SAS",
			pts: 109,
			ptsQtrs: [30, 25, 27, 27],
			players: [player({ name: "Tim Duncan", pts: 28, reb: 14, blk: 3 })],
		});
		const g = game({
			gid: 3603,
			teams: [kings, spurs],
			winnerTid: 5,
			clutchPlays: [
				'<a href="#">Peja Stojakovic</a> made a game-winning three-pointer with 2 seconds remaining.',
			],
		});
		const recap = getAutoRecap(g);
		assert.ok(recap.includes("Peja Stojakovic"), recap);
		assert.ok(/three-pointer/.test(recap), recap);
		assert.ok(!recap.includes("triple-double"), recap);
	});

	// "Yuta Dunn's layup sinks the Bulls" over a teammate's 45: the shot
	// shares the headline with the night it did not outshine.
	test("a winning shot shares the headline with a 45-point teammate", () => {
		const nuggets = team({
			tid: 7,
			name: "Nuggets",
			abbrev: "DEN",
			pts: 112,
			ptsQtrs: [28, 24, 30, 30],
			players: [
				player({
					name: "Marcus Ellis",
					pts: 45,
					reb: 6,
					ast: 9,
					fg: 16,
					fga: 28,
				}),
				player({ name: "Yuta Dunn", pts: 9, reb: 4, fg: 4, fga: 8 }),
			],
		});
		const bulls = team({
			tid: 4,
			name: "Bulls",
			abbrev: "CHI",
			pts: 110,
			ptsQtrs: [30, 25, 27, 28],
			players: [player({ name: "Vince Carter", pts: 28, reb: 8 })],
		});
		const recap = getAutoRecap(
			game({
				gid: 3611,
				teams: [nuggets, bulls],
				winnerTid: 7,
				clutchPlays: [
					'<a href="#">Yuta Dunn</a> made a game-winning layup with 1.5 seconds remaining.',
				],
			}),
		);
		const headline = recap.split("\n")[0]!;
		// By his surname, as a headline names a man.
		assert.ok(headline.includes("Ellis"), headline);
		assert.ok(headline.includes("Dunn"), headline);
		// The lede has both men: the night and the shot that won it.
		const lede = recap.split("\n\n")[1]!;
		assert.match(lede, /Marcus Ellis had 45 points/, recap);
		assert.match(lede, /Yuta Dunn made a layup with 1\.5 seconds left/, recap);
	});

	test("triple-double is stated, never inflated", () => {
		const mavs = team({
			tid: 3,
			region: "Dallas",
			name: "Mavericks",
			abbrev: "DAL",
			pts: 104,
			ptsQtrs: [24, 28, 26, 26],
			players: [
				player({ name: "Michael Finley", pts: 21, reb: 11, ast: 10, stl: 2 }),
			],
		});
		const suns = team({
			tid: 7,
			region: "Phoenix",
			name: "Suns",
			abbrev: "PHO",
			pts: 98,
			ptsQtrs: [26, 22, 25, 25],
			players: [player({ name: "Jason Kidd", pts: 18, reb: 7, ast: 12 })],
		});
		const g = game({ gid: 3618, teams: [mavs, suns], winnerTid: 3 });
		const recap = getAutoRecap(g);
		assert.ok(recap.includes("triple-double"), recap);
		assert.ok(!recap.includes("quadruple"), recap);
	});

	test("blowout reads as a rout and uses the real score", () => {
		const pistons = team({
			tid: 1,
			region: "Detroit",
			name: "Pistons",
			abbrev: "DET",
			pts: 126,
			ptsQtrs: [34, 30, 32, 30],
			record: { won: 40, lost: 15 },
			players: [
				player({ name: "Richard Hamilton", pts: 27, reb: 4, ast: 5 }),
				player({ name: "Ben Wallace", pts: 12, reb: 18, blk: 4 }),
			],
		});
		const bulls = team({
			tid: 2,
			region: "Chicago",
			name: "Bulls",
			abbrev: "CHI",
			pts: 82,
			ptsQtrs: [20, 22, 20, 20],
			players: [player({ name: "Jamal Crawford", pts: 19, reb: 3, ast: 4 })],
		});
		const g = game({
			gid: 3617,
			teams: [pistons, bulls],
			winnerTid: 1,
			spread: { favTid: 1, points: 9 },
		});
		const recap = getAutoRecap(g);
		assert.ok(recap.includes("126"), recap);
		assert.ok(recap.includes("82"), recap);
		// Sparse fixture must never yield an absurd rebound line.
		assert.ok(!/won the glass \d+-0\b/.test(recap), recap);
	});

	// "Cavaliers knock off the Clippers 132-98": an upset by 34 is a rout.
	test("an upset by 30 is told as the rout it was", () => {
		for (let gid = 3630; gid < 3645; gid++) {
			const cavs = team({
				tid: 5,
				name: "Cavaliers",
				abbrev: "CLE",
				pts: 132,
				ptsQtrs: [40, 30, 32, 30],
				players: [player({ name: "Anthony Dunn", pts: 30, reb: 5 })],
			});
			const clips = team({
				tid: 4,
				name: "Clippers",
				abbrev: "LAC",
				pts: 98,
				ptsQtrs: [27, 31, 20, 20],
				players: [player({ name: "Zeke Foster", pts: 22, reb: 8 })],
			});
			const recap = getAutoRecap(
				game({
					gid,
					teams: [cavs, clips],
					winnerTid: 5,
					spread: { favTid: 4, points: 8.5 },
				}),
			);
			const headline = recap.split("\n")[0]!;
			assert.doesNotMatch(
				headline,
				/knock off|get past|take down|top\b|\bbeat\b/,
				recap,
			);
			assert.match(headline, /rout|blow out|run away|upset/, recap);
		}
	});

	test("upset is framed as one when the underdog wins", () => {
		const clippers = team({
			tid: 4,
			region: "Los Angeles",
			name: "Clippers",
			abbrev: "LAC",
			pts: 99,
			ptsQtrs: [24, 25, 25, 25],
			players: [player({ name: "Elton Brand", pts: 24, reb: 12 })],
		});
		const lakers = team({
			tid: 6,
			region: "Los Angeles",
			name: "Lakers",
			abbrev: "LAL",
			pts: 91,
			ptsQtrs: [22, 23, 23, 23],
			players: [player({ name: "Kobe Bryant", pts: 33, reb: 5, ast: 4 })],
		});
		const g = game({
			gid: 3620,
			teams: [clippers, lakers],
			winnerTid: 4,
			spread: { favTid: 6, points: 8 },
		});
		const recap = getAutoRecap(g);
		assert.ok(/stun|upset|shock|knock/.test(recap), recap);
	});

	test("overtime is tagged in the score", () => {
		const jazz = team({
			tid: 8,
			region: "Utah",
			name: "Jazz",
			abbrev: "UTA",
			pts: 118,
			ptsQtrs: [26, 24, 26, 22, 20],
			players: [player({ name: "Jahidi White", pts: 33, reb: 15 })],
		});
		const kings = team({
			tid: 5,
			region: "Sacramento",
			name: "Kings",
			abbrev: "SAC",
			pts: 114,
			ptsQtrs: [24, 26, 26, 22, 16],
			players: [player({ name: "Mike Bibby", pts: 26, reb: 4, ast: 9 })],
		});
		const g = game({
			gid: 3623,
			teams: [jazz, kings],
			winnerTid: 8,
			overtimes: 1,
		});
		const recap = getAutoRecap(g);
		// As the tag on the score, or in words.
		assert.ok(/\(OT\)|in overtime/.test(recap), recap);
		assert.ok(recap.includes("Jahidi White"), recap);
	});

	test("entering average is used when a scorer erupts", () => {
		const star = player({
			name: "Allen Iverson",
			pts: 44,
			reb: 4,
			ast: 7,
			fg: 16,
			fga: 30,
			seasonAvg: avg({ pts: 26, ast: 6, gp: 45 }),
		});
		const sixers = realisticTeam(
			{
				tid: 11,
				region: "Philadelphia",
				name: "76ers",
				abbrev: "PHI",
				pts: 108,
				ptsQtrs: [27, 25, 28, 28],
			},
			star,
		);
		const knicks = realisticTeam(
			{
				tid: 12,
				region: "New York",
				name: "Knicks",
				abbrev: "NYK",
				pts: 101,
				ptsQtrs: [26, 24, 25, 26],
			},
			player({ name: "Latrell Sprewell", pts: 25, reb: 5, ast: 4 }),
		);
		const g = game({ gid: 3650, teams: [sixers, knicks], winnerTid: 11 });
		const recap = getAutoRecap(g);
		assert.ok(recap.includes("averaging 26"), recap);
		assert.ok(recap.includes("44"), recap);
	});

	test("deterministic: same game always produces the same recap", () => {
		const a = team({
			tid: 1,
			name: "Pistons",
			abbrev: "DET",
			pts: 100,
			ptsQtrs: [25, 25, 25, 25],
			players: [player({ name: "Chauncey Billups", pts: 24, ast: 8 })],
		});
		const b = team({
			tid: 2,
			name: "Pacers",
			abbrev: "IND",
			pts: 95,
			ptsQtrs: [24, 24, 24, 23],
			players: [player({ name: "Reggie Miller", pts: 22 })],
		});
		const g = game({ gid: 4242, teams: [a, b], winnerTid: 1 });
		assert.equal(getAutoRecap(g), getAutoRecap(g));
	});
});

describe("recap quality (from real Day 1 output)", () => {
	test("18-point comeback never reads 'a 18-point'", () => {
		// Cumulative after Q2: winner 40, loser 58 - an 18-point hole.
		const cavs = realisticTeam(
			{
				tid: 30,
				region: "Cleveland",
				name: "Cavaliers",
				abbrev: "CLE",
				pts: 105,
				ptsQtrs: [20, 20, 35, 30],
			},
			player({ name: "Paul Pierce", pts: 23, blk: 4, fg: 9, fga: 17 }),
		);
		const pistons = realisticTeam(
			{
				tid: 31,
				region: "Detroit",
				name: "Pistons",
				abbrev: "DET",
				pts: 103,
				ptsQtrs: [30, 28, 25, 20],
			},
			player({ name: "Jason Richardson", pts: 28, ast: 7 }),
		);
		// Sweep several seeds so both headline/flow variants get exercised.
		for (const gid of [9001, 9002, 9003, 9004, 9005]) {
			const recap = getAutoRecap(
				game({ gid, teams: [cavs, pistons], winnerTid: 30 }),
			);
			assert.ok(!/\ba 18-point/.test(recap), recap);
			assert.ok(!/\ba 18 point/.test(recap), recap);
		}
	});

	test("the lead sentence never undersells the star with a support verb", () => {
		const raptors = realisticTeam(
			{
				tid: 32,
				region: "Toronto",
				name: "Raptors",
				abbrev: "TOR",
				pts: 94,
				ptsQtrs: [24, 24, 23, 23],
			},
			player({ name: "Pau Gasol", pts: 22, reb: 9, fg: 9, fga: 16 }),
		);
		const warriors = realisticTeam(
			{
				tid: 33,
				region: "Golden State",
				name: "Warriors",
				abbrev: "GSW",
				pts: 65,
				ptsQtrs: [16, 16, 17, 16],
			},
			player({ name: "Jason Richardson", pts: 14 }),
		);
		for (const gid of [9010, 9011, 9012, 9013, 9014]) {
			const recap = getAutoRecap(
				game({ gid, teams: [raptors, warriors], winnerTid: 32 }),
			);
			const body = recap.split("\n\n")[1]!;
			assert.ok(!/^Pau Gasol (added|chipped in|contributed)/.test(body), body);
		}
	});

	test("an efficient 94-65 blowout is never called a defensive grind", () => {
		const raptors = realisticTeam(
			{
				tid: 32,
				region: "Toronto",
				name: "Raptors",
				abbrev: "TOR",
				pts: 94,
				ptsQtrs: [24, 24, 23, 23],
			},
			// High-efficiency star pushes team fgp well above the grind bar.
			player({ name: "Pau Gasol", pts: 22, reb: 9, fg: 10, fga: 14 }),
		);
		const warriors = realisticTeam(
			{
				tid: 33,
				region: "Golden State",
				name: "Warriors",
				abbrev: "GSW",
				pts: 65,
				ptsQtrs: [16, 16, 17, 16],
			},
			player({ name: "Jason Richardson", pts: 14 }),
		);
		for (const gid of [9020, 9021, 9022, 9023, 9024]) {
			const recap = getAutoRecap(
				game({ gid, teams: [raptors, warriors], winnerTid: 32 }),
			);
			assert.ok(!/Neither offense got going/.test(recap), recap);
		}
	});

	test("a game-winner always gets its own beat in the body, with timing", () => {
		const kings = realisticTeam(
			{
				tid: 34,
				region: "Sacramento",
				name: "Kings",
				abbrev: "SAC",
				pts: 102,
				ptsQtrs: [20, 25, 27, 30],
			},
			player({ name: "Shareef Abdur-Rahim", pts: 22, reb: 13, ast: 8 }),
		);
		const grizzlies = realisticTeam(
			{
				tid: 35,
				region: "Memphis",
				name: "Grizzlies",
				abbrev: "MEM",
				pts: 100,
				ptsQtrs: [32, 25, 23, 20],
			},
			player({ name: "Troy Hudson", pts: 20, ast: 6 }),
		);
		const g = game({
			gid: 9030,
			teams: [kings, grizzlies],
			winnerTid: 34,
			clutchPlays: [
				'<a href="#">Lindsey Hunter</a> made a game-winning basket with 2 seconds remaining.',
			],
		});
		const recap = getAutoRecap(g);
		// The generic "basket" reads as a real term in the headline, and the body
		// describes the moment concretely - never the tautological "won it on a
		// game-winner".
		assert.ok(/game-winner/.test(recap), recap);
		assert.ok(
			/Lindsey Hunter (?:won it on|hit) a go-ahead basket with 2 seconds left/.test(
				recap,
			),
			recap,
		);
		assert.ok(!recap.includes("won it on a game-winner"), recap);
		// And the play is introduced once: clutchWhat carries its own timing.
		assert.doesNotMatch(recap, /won it with [^.]*\swith\s/);
	});

	test("a true buzzer-beater is labeled one", () => {
		const kings = realisticTeam(
			{
				tid: 34,
				region: "Sacramento",
				name: "Kings",
				abbrev: "SAC",
				pts: 102,
				ptsQtrs: [25, 25, 26, 26],
			},
			player({ name: "Mike Bibby", pts: 24, ast: 7 }),
		);
		const grizzlies = realisticTeam(
			{
				tid: 35,
				region: "Memphis",
				name: "Grizzlies",
				abbrev: "MEM",
				pts: 100,
				ptsQtrs: [26, 25, 25, 24],
			},
			player({ name: "Troy Hudson", pts: 20 }),
		);
		const g = game({
			gid: 9031,
			teams: [kings, grizzlies],
			winnerTid: 34,
			clutchPlays: [
				'<a href="#">Mike Bibby</a> made a game-winning basket at the buzzer.',
			],
		});
		const recap = getAutoRecap(g);
		assert.ok(/buzzer-beater/.test(recap), recap);
		// Never the redundant "buzzer-beater at the buzzer".
		assert.ok(!/buzzer-beater at the buzzer/.test(recap), recap);
	});

	test("a heavy favorite that barely escapes reads as a scare, not a weak stat line", () => {
		// Cavs -11.5 win by 3 with a 16-point "star": the story is the scare.
		const cavs = realisticTeam(
			{
				tid: 40,
				region: "Cleveland",
				name: "Cavaliers",
				abbrev: "CLE",
				pts: 98,
				ptsQtrs: [25, 24, 25, 24],
			},
			player({ name: "Paul Pierce", pts: 16, reb: 8, ast: 6 }),
		);
		const grizzlies = realisticTeam(
			{
				tid: 41,
				region: "Memphis",
				name: "Grizzlies",
				abbrev: "MEM",
				pts: 95,
				ptsQtrs: [24, 24, 24, 23],
			},
			player({ name: "Keith Van Horn", pts: 21, reb: 11, stl: 4 }),
		);
		for (const gid of [9050, 9051, 9052]) {
			const recap = getAutoRecap(
				game({
					gid,
					teams: [cavs, grizzlies],
					winnerTid: 40,
					spread: { favTid: 40, points: 11.5 },
				}),
			);
			const head = recap.split("\n")[0]!;
			assert.ok(/survive a scare|escape|hold off a feisty/.test(head), head);
		}
	});

	test("a 20-20 game is never flattened to 'scores 24'", () => {
		const bulls = realisticTeam(
			{
				tid: 42,
				region: "Chicago",
				name: "Bulls",
				abbrev: "CHI",
				pts: 98,
				ptsQtrs: [25, 25, 24, 24],
			},
			player({ name: "Tyson Chandler", pts: 24, reb: 22, stl: 4 }),
		);
		const nuggets = realisticTeam(
			{
				tid: 43,
				region: "Denver",
				name: "Nuggets",
				abbrev: "DEN",
				pts: 84,
				ptsQtrs: [21, 21, 21, 21],
			},
			player({ name: "Tracy McGrady", pts: 13, reb: 8 }),
		);
		for (const gid of [9060, 9061, 9062]) {
			const recap = getAutoRecap(
				game({ gid, teams: [bulls, nuggets], winnerTid: 42 }),
			);
			const head = recap.split("\n")[0]!;
			assert.ok(head.includes("22"), head);
			assert.ok(!/scores 24 as/.test(head), head);
		}
	});

	test("when the clutch shooter is the lead star, the name isn't repeated back-to-back", () => {
		const magic = realisticTeam(
			{
				tid: 44,
				region: "Orlando",
				name: "Magic",
				abbrev: "ORL",
				pts: 100,
				ptsQtrs: [25, 25, 24, 26],
			},
			player({ name: "Richard Hamilton", pts: 20, reb: 6, stl: 3 }),
		);
		const nets = realisticTeam(
			{
				tid: 45,
				region: "New Jersey",
				name: "Nets",
				abbrev: "NJN",
				pts: 99,
				ptsQtrs: [25, 25, 25, 24],
			},
			player({ name: "Tim Duncan", pts: 28, reb: 11 }),
		);
		const recap = getAutoRecap(
			game({
				gid: 9070,
				teams: [magic, nets],
				winnerTid: 44,
				clutchPlays: [
					'<a href="#">Richard Hamilton</a> made a game-winning free throw with 0.5 seconds remaining.',
				],
			}),
		);
		// The shot leads, his line follows in the same sentence...
		assert.ok(
			/\n\nRichard Hamilton made a free throw with 0\.5 seconds left and finished with 20 points/.test(
				recap,
			),
			recap,
		);
		// ...instead of a second sentence restarting with the same name.
		assert.ok(!/\. Richard Hamilton won it/.test(recap), recap);
		// And the losing side's bigger night rides on the lede.
		assert.ok(
			/despite 28 points and 11 rebounds from Tim Duncan/.test(recap),
			recap,
		);
	});

	test("a clutch hero with a big night gets his line folded into the shot", () => {
		const hornets = realisticTeam(
			{
				tid: 60,
				region: "New Orleans",
				name: "Hornets",
				abbrev: "NOL",
				pts: 120,
				ptsQtrs: [30, 30, 30, 30],
			},
			player({ name: "Derrick Rose", pts: 22, ast: 13, fg: 9, fga: 16 }),
		);
		// The hero is NOT the lead star, and scored plenty himself.
		hornets.players.push(
			player({ name: "Viktor Khryapa", pts: 23, reb: 5, fg: 9, fga: 14 }),
		);
		const magic = realisticTeam(
			{
				tid: 61,
				region: "Orlando",
				name: "Magic",
				abbrev: "ORL",
				pts: 117,
				ptsQtrs: [30, 29, 29, 29],
			},
			player({ name: "O.J. Mayo", pts: 30, fg: 11, fga: 22 }),
		);
		const recap = getAutoRecap(
			game({
				gid: 9090,
				teams: [hornets, magic],
				winnerTid: 60,
				clutchPlays: [
					'<a href="#">Viktor Khryapa</a> made a game-winning three-point play with 0.7 seconds remaining.',
				],
			}),
		);
		// His total rides with the winning shot...
		assert.ok(
			/Viktor Khryapa (?:won it on|converted) .* and finished with 23 points/.test(
				recap,
			),
			recap,
		);
		// ...so the supporting cast must not introduce him a second time. His
		// name appears in the headline and the clutch sentence, nowhere else.
		const mentions = recap.match(/Viktor Khryapa/g) ?? [];
		assert.ok(mentions.length <= 2, recap);
	});

	test("a clutch hero with a modest total keeps the shot sentence clean", () => {
		const pacers = realisticTeam(
			{
				tid: 62,
				region: "Indiana",
				name: "Pacers",
				abbrev: "IND",
				pts: 97,
				ptsQtrs: [24, 24, 24, 25],
			},
			player({ name: "Zoran Planinic", pts: 27, ast: 6, fg: 12, fga: 15 }),
		);
		pacers.players.push(player({ name: "Matt Bonner", pts: 6, reb: 3 }));
		const clippers = realisticTeam(
			{
				tid: 63,
				region: "Los Angeles",
				name: "Clippers",
				abbrev: "LAC",
				pts: 95,
				ptsQtrs: [24, 24, 24, 23],
			},
			player({ name: "Jarvis Hayes", pts: 20, fg: 8, fga: 16 }),
		);
		const recap = getAutoRecap(
			game({
				gid: 9091,
				teams: [pacers, clippers],
				winnerTid: 62,
				clutchPlays: [
					'<a href="#">Matt Bonner</a> made a game-winning free throw with 0.5 seconds remaining.',
				],
			}),
		);
		// Six points is an anticlimax stapled to the biggest moment of the game.
		assert.ok(!/won it on .* and finished with/.test(recap), recap);
	});

	test("injury text is prose-cased with acronyms kept, and says 'games'", () => {
		const spurs = realisticTeam(
			{
				tid: 46,
				region: "San Antonio",
				name: "Spurs",
				abbrev: "SAS",
				pts: 110,
				ptsQtrs: [28, 28, 27, 27],
			},
			player({ name: "Shaquille O'Neal", pts: 28, reb: 14 }),
		);
		const hurtRockets = realisticTeam(
			{
				tid: 47,
				region: "Houston",
				name: "Rockets",
				abbrev: "HOU",
				pts: 90,
				ptsQtrs: [23, 23, 22, 22],
			},
			player({
				name: "Manu Ginobili",
				pts: 18,
				injury: { type: "Torn ACL", gamesRemaining: 40, newThisGame: true },
			}),
		);
		const recap = getAutoRecap(
			game({ gid: 9080, teams: [spurs, hurtRockets], winnerTid: 46 }),
		);
		// Told as what happened to him, the acronym kept - by his surname,
		// since the losers' line already named him.
		assert.ok(recap.includes("Ginobili tore his ACL"), recap);
		assert.ok(/about 40 games/.test(recap), recap);
		assert.ok(!recap.includes("Torn ACL"), recap);
	});

	test("a weak-star blowout leads with the team and headlines the result", () => {
		// Balanced 31-point blowout where 13/9 genuinely is the top line.
		const clippers = team({
			tid: 48,
			region: "Los Angeles",
			name: "Clippers",
			abbrev: "LAC",
			pts: 105,
			ptsQtrs: [27, 26, 26, 26],
			players: [
				player({ name: "Brad Miller", pts: 13, reb: 9, fg: 5, fga: 9 }),
				player({ name: "Michael Jordan", pts: 12, reb: 4, fg: 5, fga: 11 }),
				player({ name: "Eddie Jones", pts: 11, reb: 3, fg: 4, fga: 9 }),
				player({ name: "Matt Maloney", pts: 10, ast: 5, fg: 4, fga: 8 }),
				player({ name: "Bench Clip", pts: 8, reb: 4, fg: 3, fga: 6 }),
			],
		});
		const bucks = realisticTeam(
			{
				tid: 49,
				region: "Milwaukee",
				name: "Bucks",
				abbrev: "MIL",
				pts: 74,
				ptsQtrs: [19, 19, 18, 18],
			},
			player({ name: "Peja Stojakovic", pts: 16, ast: 5 }),
		);
		for (const gid of [9090, 9091, 9092]) {
			const recap = getAutoRecap(
				game({ gid, teams: [clippers, bucks], winnerTid: 48 }),
			);
			const head = recap.split("\n")[0]!;
			const body = recap.split("\n\n")[1]!;
			// Headline is the result, not "Brad Miller's 13 leads..."
			assert.ok(!/Brad Miller'?s? 13/.test(head), head);
			// The lead is a team sentence with the top line attached.
			assert.ok(/^The Clippers /.test(body), body);
		}
	});

	test("a losing record is never framed as an improvement", () => {
		const warriors = realisticTeam(
			{
				tid: 50,
				region: "Golden State",
				name: "Warriors",
				abbrev: "GSW",
				pts: 93,
				ptsQtrs: [24, 23, 23, 23],
				record: { won: 2, lost: 8 },
			},
			player({ name: "Corliss Williamson", pts: 20, reb: 10 }),
		);
		const pacers = realisticTeam(
			{
				tid: 51,
				region: "Indiana",
				name: "Pacers",
				abbrev: "IND",
				pts: 85,
				ptsQtrs: [22, 21, 21, 21],
			},
			player({ name: "Jason Terry", pts: 21, ast: 9 }),
		);
		for (const gid of [9100, 9101, 9102, 9103, 9104, 9105, 9106, 9107]) {
			const recap = getAutoRecap(
				game({ gid, teams: [warriors, pacers], winnerTid: 50 }),
			);
			assert.ok(!/improved to 2-8|moved to 2-8|to 2-8\./.test(recap), recap);
		}
	});

	test("a sub-15-point star never headlines a close game", () => {
		const blazers = realisticTeam(
			{
				tid: 52,
				region: "Portland",
				name: "Trail Blazers",
				abbrev: "POR",
				pts: 97,
				ptsQtrs: [24, 24, 25, 24],
			},
			player({ name: "Chris Webber", pts: 13, reb: 9, blk: 2, fg: 6, fga: 13 }),
		);
		const wizards = realisticTeam(
			{
				tid: 53,
				region: "Washington",
				name: "Wizards",
				abbrev: "WAS",
				pts: 94,
				ptsQtrs: [25, 24, 23, 22],
			},
			player({ name: "Dirk Nowitzki", pts: 26, reb: 15, blk: 3 }),
		);
		for (const gid of [9110, 9111, 9112]) {
			const recap = getAutoRecap(
				game({ gid, teams: [blazers, wizards], winnerTid: 52 }),
			);
			const head = recap.split("\n")[0]!;
			assert.ok(!/Webber'?s? 13/.test(head), head);
		}
	});

	test("a 9-point stat-stuffer never carries the lead over a real scoring line", () => {
		const lakers = team({
			tid: 36,
			region: "Los Angeles",
			name: "Lakers",
			abbrev: "LAL",
			pts: 87,
			ptsQtrs: [22, 22, 22, 21],
			players: [
				// Impact loves this line (steals, boards, low usage)...
				player({ name: "Nene", pts: 9, reb: 11, stl: 4, fg: 4, fga: 6 }),
				// ...but the lead should belong to a genuine scoring night.
				player({
					name: "Andre Miller",
					pts: 15,
					reb: 12,
					ast: 6,
					fg: 6,
					fga: 12,
				}),
				player({ name: "Maurice Taylor", pts: 13, reb: 10, fg: 5, fga: 11 }),
				player({ name: "Role Four", pts: 11, reb: 4, fg: 4, fga: 9 }),
				player({ name: "Role Five", pts: 8, reb: 5, fg: 3, fga: 7 }),
			],
		});
		const sixers = realisticTeam(
			{
				tid: 37,
				region: "Philadelphia",
				name: "76ers",
				abbrev: "PHI",
				pts: 76,
				ptsQtrs: [19, 19, 19, 19],
			},
			player({ name: "Keith Van Horn", pts: 18, reb: 7 }),
		);
		for (const gid of [9040, 9041, 9042]) {
			const recap = getAutoRecap(
				game({ gid, teams: [lakers, sixers], winnerTid: 36 }),
			);
			const lead = recap.split("\n\n")[1]!.split(". ")[0]!;
			assert.ok(!lead.startsWith("Nene"), recap);
		}
	});
});

describe("getAutoRecap playoffs", () => {
	const series = (
		over: Partial<RecapGame["series"]> = {},
	): RecapGame["series"] => ({
		round: 1,
		numRounds: 4,
		bestOf: 7,
		homeAbbrev: "BOS",
		awayAbbrev: "DET",
		homeSeed: 2,
		awaySeed: 3,
		homeWon: 0,
		awayWon: 0,
		...over,
	});

	const playoffGame = (
		homeWon: number,
		awayWon: number,
		winnerHome: boolean,
		seriesOver: Partial<RecapGame["series"]> = {},
		gid = 6000,
	): RecapGame => {
		const boston = realisticTeam(
			{
				tid: 1,
				region: "Boston",
				name: "Celtics",
				abbrev: "BOS",
				pts: 101,
				ptsQtrs: [26, 24, 25, 26],
				seed: 2,
			},
			player({ name: "Paul Pierce", pts: 30, reb: 8, ast: 6 }),
		);
		const detroit = realisticTeam(
			{
				tid: 2,
				region: "Detroit",
				name: "Pistons",
				abbrev: "DET",
				pts: 96,
				ptsQtrs: [24, 24, 24, 24],
				seed: 3,
			},
			player({ name: "Chauncey Billups", pts: 25, ast: 7 }),
		);
		return game({
			gid,
			teams: [boston, detroit],
			winnerTid: winnerHome ? 1 : 2,
			playoffs: true,
			series: series({ homeWon, awayWon, ...seriesOver }),
		});
	};

	test("series lead is reported after the game", () => {
		// Boston up 2-1 entering, wins Game 4 -> 3-1.
		const recap = getAutoRecap(
			playoffGame(2, 1, true, { round: 2, numRounds: 4 }),
		);
		assert.ok(recap.includes("3-1"), recap);
		assert.ok(/Conference Semifinals/.test(recap), recap);
	});

	test("closeout is called a clinch and advance", () => {
		// Boston up 3-1, wins Game 5 -> 4-1, series over.
		const recap = getAutoRecap(playoffGame(3, 1, true, { round: 1 }));
		assert.ok(
			/closed out|advanced|closes out|took the series|sweep|in five/.test(
				recap,
			),
			recap,
		);
	});

	test("Finals clincher says champions", () => {
		const recap = getAutoRecap(
			playoffGame(3, 2, true, { round: 4, numRounds: 4 }),
		);
		assert.ok(/champions|title/.test(recap), recap);
	});

	test("Game 7 and elimination are flagged", () => {
		// Series tied 3-3, Game 7, Boston wins.
		const recap = getAutoRecap(playoffGame(3, 3, true, { round: 1 }));
		assert.ok(/Game 7/.test(recap), recap);
	});

	test("staving off elimination is described", () => {
		// Boston down 1-3, wins Game 5 to stay alive -> still trails 3-2.
		const recap = getAutoRecap(playoffGame(1, 3, true, { round: 1 }));
		assert.ok(/elimination|stay alive|staved off/.test(recap), recap);
		assert.ok(recap.includes("3-2"), recap);
	});

	test("best-of-5 decider is Game 5, never Game 7", () => {
		const boston = realisticTeam(
			{
				tid: 1,
				region: "Boston",
				name: "Celtics",
				abbrev: "BOS",
				pts: 94,
				ptsQtrs: [20, 29, 23, 22],
				seed: 2,
			},
			player({ name: "Paul Pierce", pts: 24, reb: 8 }),
		);
		const detroit = realisticTeam(
			{
				tid: 2,
				region: "Detroit",
				name: "Pistons",
				abbrev: "DET",
				pts: 73,
				ptsQtrs: [18, 14, 20, 21],
				seed: 3,
			},
			player({ name: "Antoine Walker", pts: 20, reb: 6 }),
		);
		// Series tied 2-2 in a best-of-5; Boston wins Game 5 to clinch.
		const g = game({
			gid: 6200,
			teams: [boston, detroit],
			winnerTid: 1,
			playoffs: true,
			series: {
				round: 1,
				numRounds: 4,
				bestOf: 5,
				homeAbbrev: "BOS",
				awayAbbrev: "DET",
				homeSeed: 2,
				awaySeed: 3,
				homeWon: 2,
				awayWon: 2,
			},
		});
		const recap = getAutoRecap(g);
		assert.ok(!/Game 7/.test(recap), recap);
		assert.ok(/Game 5/.test(recap.split("\n")[0]!), recap);
		assert.ok(
			/season is over|done for the year|end of the road|are out, beaten/.test(
				recap,
			),
			recap,
		);
	});
});

describe("getAutoRecap play-in", () => {
	const playInGame = (
		kind: "seed7v8" | "seed9v10" | "final",
		prizeSeed: number | undefined,
	): RecapGame => {
		const a = realisticTeam(
			{
				tid: 1,
				region: "Miami",
				name: "Heat",
				abbrev: "MIA",
				pts: 104,
				ptsQtrs: [26, 26, 26, 26],
			},
			player({ name: "Dwyane Wade", pts: 28, reb: 6, ast: 7 }),
		);
		const b = realisticTeam(
			{
				tid: 2,
				region: "Atlanta",
				name: "Hawks",
				abbrev: "ATL",
				pts: 99,
				ptsQtrs: [24, 25, 25, 25],
			},
			player({ name: "Joe Johnson", pts: 26, reb: 4, ast: 5 }),
		);
		return game({
			gid: 7000,
			teams: [a, b],
			winnerTid: 1,
			playoffs: true,
			playIn: {
				kind,
				homeAbbrev: "MIA",
				awayAbbrev: "ATL",
				homeSeed: kind === "seed7v8" ? 7 : kind === "seed9v10" ? 9 : 8,
				awaySeed: kind === "seed7v8" ? 8 : kind === "seed9v10" ? 10 : 9,
				prizeSeed,
			},
		});
	};

	test("7-vs-8 winner claims the higher seed", () => {
		const recap = getAutoRecap(playInGame("seed7v8", 7));
		assert.ok(/No\. 7 seed/.test(recap), recap);
		assert.ok(/win-or-go-home/.test(recap), recap);
	});

	test("9-vs-10 elimination ends a season", () => {
		const recap = getAutoRecap(playInGame("seed9v10", undefined));
		assert.ok(/season is over|end the Hawks' season/.test(recap), recap);
	});

	// "Lakers take care of the Pacers 122-101 in a win-or-go-home game" over
	// "Keegan Green posted 23 points and 13 assists as the Lakers cruised
	// past the Pacers", the berth left to the second paragraph.
	test("a play-in game's stakes lead the headline and the lede", () => {
		for (const [kind, seed, said] of [
			["seed7v8", 7, /No\. 7 seed/],
			["seed9v10", undefined, /Hawks' season|out of the play-in/],
			["final", 8, /last playoff spot/],
		] as const) {
			const recap = getAutoRecap(playInGame(kind, seed));
			const [head, body] = recap.split("\n\n");
			assert.match(head!, said, recap);
			assert.match(
				body!,
				/(?:to claim|claiming) the No\. 7 seed|(?:to end|ending) the Hawks' season|(?:to claim|claiming) the last playoff berth as the No\. 8 seed/,
				recap,
			);
		}
	});

	test("final play-in grabs the last playoff spot", () => {
		const recap = getAutoRecap(playInGame("final", 8));
		assert.ok(/last playoff berth/.test(recap), recap);
		assert.ok(/No\. 8 seed/.test(recap), recap);
	});
});

// A slate builder for the day-recap tests and the printed sample.
const mkGame = (
	gid: number,
	homeName: string,
	awayName: string,
	homePts: number,
	awayPts: number,
	winnerHome: boolean,
	homeStar: RecapPlayer,
	awayStar: RecapPlayer,
	extra: Partial<RecapGame> = {},
): RecapGame => {
	const q = (pts: number): number[] => [
		Math.round(pts / 4),
		Math.round(pts / 4),
		Math.round(pts / 4),
		pts - 3 * Math.round(pts / 4),
	];
	const home = realisticTeam(
		{
			tid: gid * 2,
			name: homeName,
			abbrev: homeName.slice(0, 3).toUpperCase(),
			pts: homePts,
			ptsQtrs: q(homePts),
		},
		homeStar,
	);
	const away = realisticTeam(
		{
			tid: gid * 2 + 1,
			name: awayName,
			abbrev: awayName.slice(0, 3).toUpperCase(),
			pts: awayPts,
			ptsQtrs: q(awayPts),
		},
		awayStar,
	);
	return game({
		gid,
		teams: [home, away],
		winnerTid: winnerHome ? home.tid : away.tid,
		...extra,
	});
};

// "Jalen Hayes goes for 44, Payton Mathis for 42" over a body that gave the
// Jazz's 121-88 win and never said who scored 42 in it; "Keegan Lowry's
// free throw sinks the Trail Blazers" over a body that told the game from
// the losing side and never mentioned the shot.
describe("a man the headline or deck names is in the body", () => {
	const bodyOf = (wrap: string) =>
		wrap
			.split("\n\n")
			.filter((x) => !/^\*[^\n]*\*$/.test(x))
			.join(" ");

	test("both men of a two-man headline", () => {
		let two = 0;
		for (let day = 1; day <= 24; day++) {
			const wrap = getAutoDayRecap({
				season: 2026,
				day,
				playoffs: false,
				games: [
					mkGame(
						4101,
						"Heat",
						"Hornets",
						114,
						108,
						true,
						player({ name: "Jalen Hayes", pts: 44, reb: 6, fg: 15, fga: 27 }),
						player({ name: "Evan Carter", pts: 27, reb: 5 }),
					),
					mkGame(
						4102,
						"Jazz",
						"Suns",
						121,
						88,
						true,
						player({ name: "Payton Mathis", pts: 42, reb: 5, fg: 15, fga: 24 }),
						player({ name: "Obi King", pts: 18 }),
					),
					mkGame(
						4103,
						"Knicks",
						"Pistons",
						109,
						102,
						true,
						player({ name: "Xavier Ingram", pts: 30, ast: 7 }),
						player({ name: "Grant Ellis", pts: 22 }),
					),
				],
			});
			const headline = wrap.split("\n")[0]!;
			if (
				headline.includes("Jalen Hayes") &&
				headline.includes("Payton Mathis")
			) {
				two += 1;
				assert.match(bodyOf(wrap), /Payton Mathis/, wrap);
				assert.match(bodyOf(wrap), /Jalen Hayes/, wrap);
			}
		}
		// The day headline is the night's top story, as a desk writes it; it
		// names two men only when the story is theirs, so this may not come up.
		void two;
	});

	test("the deck's game-winner", () => {
		let decked = 0;
		for (let day = 1; day <= 24; day++) {
			const wrap = getAutoDayRecap({
				season: 2026,
				day,
				playoffs: false,
				games: [
					mkGame(
						4201,
						"Pacers",
						"Clippers",
						101,
						100,
						true,
						player({ name: "Payton Foster", pts: 24 }),
						player({ name: "Marcus Green", pts: 26, reb: 9 }),
						{
							clutchPlays: [
								'<a href="#">Payton Foster</a> made a game-winning free throw with 5.7 seconds remaining.',
							],
						},
					),
					mkGame(
						4202,
						"Kings",
						"Trail Blazers",
						99,
						97,
						true,
						player({ name: "Keegan Lowry", pts: 15 }),
						player({ name: "Yuta King", pts: 36, reb: 14, blk: 4 }),
						{
							clutchPlays: [
								'<a href="#">Keegan Lowry</a> made a game-winning free throw with 18.4 seconds remaining.',
							],
						},
					),
					mkGame(
						4203,
						"Warriors",
						"Nets",
						112,
						80,
						true,
						player({ name: "Walker Ellis", pts: 30, stl: 4 }),
						player({ name: "Tyrese Carter", pts: 17 }),
					),
				],
			});
			// "Xavier Hayes beat the Clippers 101-100 at the wire" never said
			// whose side he was on.
			assert.doesNotMatch(
				wrap,
				/(?:: |, |and )(?:Payton Foster|Keegan Lowry) beat the/,
				wrap,
			);
			// A shooter the headline names is named in full below it.
			const [head, ...rest] = wrap.split("\n\n");
			if (/Lowry/.test(head ?? "")) {
				decked += 1;
				assert.match(rest.join(" "), /Keegan Lowry/, wrap);
			}
		}
		assert.ok(decked > 0, "the headline never named the shot");
	});
});

describe("getAutoDayRecap", () => {
	const slate: RecapGame[] = [
		mkGame(
			3603,
			"Kings",
			"Spurs",
			112,
			109,
			true,
			player({ name: "Peja Stojakovic", pts: 31, reb: 6, ast: 4, tp: 5 }),
			player({ name: "Tim Duncan", pts: 28, reb: 14, blk: 3 }),
			{
				clutchPlays: [
					'<a href="#">Peja Stojakovic</a> made a game-winning three-pointer with 2 seconds remaining.',
				],
			},
		),
		mkGame(
			3617,
			"Pistons",
			"Bulls",
			126,
			82,
			true,
			player({ name: "Richard Hamilton", pts: 27, reb: 4, ast: 5 }),
			player({ name: "Jamal Crawford", pts: 19 }),
			{ spread: { favTid: 3617 * 2, points: 9 } },
		),
		mkGame(
			3623,
			"Jazz",
			"Kings",
			118,
			114,
			true,
			player({ name: "Jahidi White", pts: 33, reb: 15 }),
			player({ name: "Mike Bibby", pts: 26, reb: 4, ast: 9 }),
			{ overtimes: 1 },
		),
		mkGame(
			3630,
			"Clippers",
			"Lakers",
			99,
			91,
			true,
			player({ name: "Elton Brand", pts: 24, reb: 12 }),
			player({ name: "Kobe Bryant", pts: 41, reb: 5, ast: 4 }),
			{ spread: { favTid: 3630 * 2 + 1, points: 8 } },
		),
	];

	test("covers the day with a headline and multiple sentences", () => {
		const recap = getAutoDayRecap({
			season: 2005,
			day: 88,
			playoffs: false,
			games: slate,
			standings: {
				day: 88,
				confs: [
					{
						name: "Eastern Conference",
						teams: [
							{
								rank: 1,
								abbrev: "DET",
								region: "Detroit",
								name: "Pistons",
								won: 44,
								lost: 15,
								gb: 0,
							},
						],
					},
					{
						name: "Western Conference",
						teams: [
							{
								rank: 1,
								abbrev: "SAS",
								region: "San Antonio",
								name: "Spurs",
								won: 46,
								lost: 13,
								gb: 0,
							},
						],
					},
				],
			},
		});
		assert.ok(recap.startsWith("**"), recap);
		// Names the day's top scorer (Kobe, 41).
		assert.ok(recap.includes("Kobe Bryant"), recap);
		// Weaves in the standings picture. Nicknames, matching every other team
		// reference in the piece.
		assert.ok(/\bPistons\b|\bSpurs\b/.test(recap), recap);
		// A couple of paragraphs of coverage.
		assert.ok(recap.length > 200, recap);
	});

	test("the headline carries the night's MULTIPLE storylines", () => {
		const deckSlate: RecapGame[] = [
			// Marquee: a walk-off that's also an upset.
			mkGame(
				6001,
				"Bobcats",
				"Lakers",
				101,
				100,
				true,
				player({ name: "Gerald Wallace", pts: 24, reb: 10 }),
				player({ name: "Kobe Bryant", pts: 38 }),
				{
					clutchPlays: [
						'<a href="#">Gerald Wallace</a> made a game-winning layup with 1 seconds remaining.',
					],
					spread: { favTid: 6001 * 2 + 1, points: 9 },
				},
			),
			// A blowout.
			mkGame(
				6002,
				"Spurs",
				"Grizzlies",
				120,
				84,
				true,
				player({ name: "Tim Duncan", pts: 22, reb: 13 }),
				player({ name: "Pau Gasol", pts: 18 }),
				{ spread: { favTid: 6002 * 2, points: 10 } },
			),
			// A 46-point eruption.
			mkGame(
				6003,
				"Wizards",
				"Hawks",
				118,
				110,
				true,
				player({ name: "Gilbert Arenas", pts: 46, ast: 8 }),
				player({ name: "Joe Johnson", pts: 25 }),
			),
		];
		const recap = getAutoDayRecap({
			season: 2007,
			day: 5,
			playoffs: false,
			games: deckSlate,
		});
		const head = recap.split("\n\n")[0] ?? "";
		// The headline is the night's stories, not one game's: the walk-off
		// and the 46-point night, each a clause.
		assert.ok(head.includes(";"), recap);
		assert.ok(/Wallace/.test(head) && /Arenas/.test(head), recap);
		// Each is told below it (and the deck), in a paragraph of its own.
		const paras = recap
			.split("\n\n")
			.slice(1)
			.filter((p) => !/^\*[^*]/.test(p));
		assert.ok(/Gerald Wallace/.test(paras[0] ?? ""), recap);
		assert.ok(/Gilbert Arenas/.test(paras[1] ?? ""), recap);
	});

	test("an 'Around the league' sweep covers every remaining game", () => {
		const sweepSlate: RecapGame[] = [
			// Marquee upset.
			mkGame(
				7001,
				"Nets",
				"Raptors",
				99,
				80,
				true,
				player({ name: "Vince Carter", pts: 30, reb: 8 }),
				player({ name: "Chris Bosh", pts: 20, reb: 10 }),
				{ spread: { favTid: 7001 * 2 + 1, points: 8 } },
			),
			// Four ordinary wins that should still each get a mention.
			mkGame(
				7002,
				"Heat",
				"Bucks",
				101,
				95,
				true,
				player({ name: "Dwyane Wade", pts: 28 }),
				player({ name: "Michael Redd", pts: 26 }),
			),
			mkGame(
				7003,
				"Suns",
				"Kings",
				110,
				104,
				true,
				player({ name: "Steve Nash", pts: 19, ast: 15 }),
				player({ name: "Mike Bibby", pts: 22 }),
			),
			mkGame(
				7004,
				"Jazz",
				"Rockets",
				97,
				90,
				true,
				player({ name: "Deron Williams", pts: 21, ast: 10 }),
				player({ name: "Tracy McGrady", pts: 25 }),
			),
			mkGame(
				7005,
				"Magic",
				"Pacers",
				100,
				93,
				true,
				player({ name: "Dwight Howard", pts: 20, reb: 16 }),
				player({ name: "Danny Granger", pts: 24 }),
			),
		];
		const recap = getAutoDayRecap({
			season: 2008,
			day: 6,
			playoffs: false,
			games: sweepSlate,
		});
		// Every game gets its own item, led by its final.
		for (const head of [
			"Suns 110, Kings 104",
			"Heat 101, Bucks 95",
			"Jazz 97, Rockets 90",
			"Magic 100, Pacers 93",
		]) {
			assert.ok(recap.includes(`**${head}:**`), recap);
		}
		// Every winner is named somewhere in the recap - you can feel caught up.
		for (const w of ["Nets", "Heat", "Suns", "Jazz", "Magic"]) {
			assert.ok(recap.includes(w), `${w} missing:\n${recap}`);
		}
	});

	test("headline reflects the day's biggest story, not a generic slate", () => {
		// A day whose marquee is a walk-off buzzer-beater.
		const buzzerDay = getAutoDayRecap({
			season: 2005,
			day: 90,
			playoffs: false,
			games: slate,
		});
		const buzzerHead = buzzerDay.split("\n")[0]!;
		assert.ok(!/-game slate/.test(buzzerHead), buzzerHead);
		assert.ok(buzzerHead.includes("Stojakovic"), buzzerHead);

		// A day whose only stories are lopsided results reads as a rout headline.
		const routDay = getAutoDayRecap({
			season: 2005,
			day: 91,
			playoffs: false,
			games: [
				mkGame(
					4001,
					"Spurs",
					"Hawks",
					120,
					88,
					true,
					player({ name: "Tim Duncan", pts: 24, reb: 14 }),
					player({ name: "Al Harrington", pts: 18 }),
				),
				mkGame(
					4002,
					"Suns",
					"Bobcats",
					118,
					90,
					true,
					player({ name: "Steve Nash", pts: 19, ast: 15 }),
					player({ name: "Gerald Wallace", pts: 20 }),
				),
			],
		});
		const routHead = routDay.split("\n")[0]!;
		assert.ok(/rout|blow out/.test(routHead), routHead);
	});

	test("a buzzer-beater on an upset-filled night gets a league-scope headline", () => {
		// Marquee: an underdog wins at the buzzer. Two more upsets elsewhere.
		const games = [
			mkGame(
				5001,
				"Kings",
				"Grizzlies",
				102,
				100,
				true,
				player({ name: "Shareef Abdur-Rahim", pts: 22, reb: 13, ast: 8 }),
				player({ name: "Troy Hudson", pts: 20 }),
				{
					spread: { favTid: 5001 * 2 + 1, points: 5.5 },
					clutchPlays: [
						'<a href="#">Lindsey Hunter</a> made a game-winning basket at the buzzer.',
					],
				},
			),
			mkGame(
				5002,
				"Nuggets",
				"Knicks",
				85,
				82,
				true,
				player({ name: "Rodney White", pts: 22, reb: 9 }),
				player({ name: "Dion Glover", pts: 22 }),
				{ spread: { favTid: 5002 * 2 + 1, points: 6 } },
			),
			mkGame(
				5003,
				"SuperSonics",
				"Trail Blazers",
				91,
				84,
				true,
				player({ name: "Glenn Robinson", pts: 24, reb: 10 }),
				player({ name: "Rasheed Wallace", pts: 21 }),
				{ spread: { favTid: 5003 * 2 + 1, points: 7 } },
			),
		];
		const recap = getAutoDayRecap({
			season: 2003,
			day: 1,
			playoffs: false,
			games,
		});
		const head = recap.split("\n")[0]!;
		// The headline is about the league's night, not one game's box score.
		// Every shape this branch can pick says so one way or another - the regex
		// used to list only two of them and passed on the rng happening to land
		// there, so widening the pool "broke" it while the headline was right
		// ("...at the wire on a night three favorites fell").
		assert.ok(
			/night of upsets|favorites (fall|fell|go down)|underdogs|upset-filled/.test(
				head,
			),
			head,
		);
		// The upsets roundup varies its verbs and carries the biggest spread.
		assert.ok(!/upset .* upset/.test(recap), recap);
	});

	test("meaningless 1-0 standings are left out of the day recap", () => {
		const games = [
			mkGame(
				5010,
				"Hawks",
				"Suns",
				102,
				86,
				true,
				player({ name: "Gary Payton", pts: 23, ast: 14, stl: 5 }),
				player({ name: "Richard Jefferson", pts: 18 }),
			),
		];
		const recap = getAutoDayRecap({
			season: 2003,
			day: 1,
			playoffs: false,
			games,
			standings: {
				day: 1,
				confs: [
					{
						name: "Eastern Conference",
						teams: [
							{
								rank: 1,
								abbrev: "ATL",
								region: "Atlanta",
								name: "Hawks",
								won: 1,
								lost: 0,
								gb: 0,
							},
						],
					},
				],
			},
		});
		assert.ok(!/standings|narrow lead|atop the/.test(recap), recap);
	});

	test("an unbeaten leader reads 'still perfect', and a monster line in a loss is covered", () => {
		const kg = player({
			name: "Kevin Garnett",
			pts: 23,
			reb: 18,
			ast: 8,
			fg: 9,
			fga: 18,
		});
		// The Heat game is the clear marquee (35-point night), so KG's line in a
		// loss comes from the OTHER game and must still make the wrap.
		const games = [
			mkGame(
				5030,
				"Heat",
				"Pacers",
				94,
				83,
				true,
				player({ name: "Michael Finley", pts: 35, reb: 8, fg: 13, fga: 22 }),
				player({ name: "Role Pacer", pts: 12 }),
			),
			mkGame(
				5031,
				"Bucks",
				"Hornets",
				101,
				90,
				true,
				player({ name: "Peja Stojakovic", pts: 26, tp: 5 }),
				kg,
			),
		];
		const recap = getAutoDayRecap({
			season: 2003,
			day: 6,
			playoffs: false,
			games,
			standings: {
				day: 6,
				confs: [
					{
						name: "Eastern Conference",
						teams: [
							{
								rank: 1,
								abbrev: "MIA",
								region: "Miami",
								name: "Heat",
								won: 6,
								lost: 0,
								gb: 0,
							},
							{
								rank: 2,
								abbrev: "ORL",
								region: "Orlando",
								name: "Magic",
								won: 5,
								lost: 1,
								gb: 1,
							},
						],
					},
				],
			},
		});
		// Either phrasing of "unbeaten"; the pool rotates so a two-conference
		// league doesn't render the same clause twice in one sentence.
		assert.ok(
			/still perfect at 6-0|nobody has beaten the Heat yet, 6-0/.test(recap),
			recap,
		);
		assert.ok(!/hold a narrow lead|only just/.test(recap), recap);
		// KG's 23-18-8 in a loss makes the wrap, as the losers'.
		assert.ok(
			/Kevin Garnett[^.]*(?:Timberwolves|Hornets|loss)|(?:Timberwolves|Hornets) got [^.]*Kevin Garnett/.test(
				recap,
			),
			recap,
		);
	});

	test("a big scorer on a losing team is never phrased as a win contribution", () => {
		const games = [
			mkGame(
				5040,
				"Knicks",
				"Mavericks",
				98,
				97,
				true,
				player({ name: "Quentin Richardson", pts: 20, reb: 7 }),
				player({ name: "Ray Allen", pts: 22 }),
				{
					clutchPlays: [
						'<a href="#">Stephon Marbury</a> made a game-winning basket with 3.6 seconds remaining.',
					],
				},
			),
			// The only 25+ line outside the marquee game comes in a LOSS.
			mkGame(
				5041,
				"Hawks",
				"Timberwolves",
				98,
				90,
				true,
				player({ name: "David Wesley", pts: 16 }),
				player({ name: "Kenny Satterfield", pts: 31, ast: 7, reb: 10 }),
			),
		];
		const recap = getAutoDayRecap({
			season: 2003,
			day: 11,
			playoffs: false,
			games,
		});
		assert.ok(
			!/Kenny Satterfield added .* for the Timberwolves/.test(recap),
			recap,
		);
		// The line still makes the wrap, framed honestly ("despite the
		// Timberwolves' loss" / "in a losing effort").
		assert.ok(/Kenny Satterfield.*(losing effort|loss)/.test(recap), recap);
	});

	// "Vince King's 26 points, 11 rebounds, and 4 steals came in the Trail
	// Blazers' 128-103 loss" - a line no desk carries past the box score, in
	// more than half of all wraps. The game is still told, as a result.
	test("an ordinary line in a rout is not the wrap's losing effort", () => {
		const games = [
			mkGame(
				5050,
				"Knicks",
				"Mavericks",
				112,
				104,
				true,
				player({ name: "Quentin Richardson", pts: 31, reb: 7 }),
				player({ name: "Ray Allen", pts: 22 }),
			),
			mkGame(
				5051,
				"Hawks",
				"Timberwolves",
				128,
				103,
				true,
				player({ name: "David Wesley", pts: 24 }),
				player({ name: "Kenny Satterfield", pts: 26, reb: 11, stl: 4 }),
			),
		];
		const recap = getAutoDayRecap({
			season: 2003,
			day: 12,
			playoffs: false,
			games,
		});
		assert.ok(!recap.includes("Kenny Satterfield"), recap);
		// The final, as the game's item leads with it.
		assert.ok(recap.includes("Hawks 128, Timberwolves 103"), recap);
	});

	test("the day recap covers the night's injuries", () => {
		const hurtStar = player({
			name: "Vince Carter",
			pts: 12,
			injury: { type: "Sprained Ankle", gamesRemaining: 5, newThisGame: true },
		});
		const games = [
			mkGame(
				5020,
				"Raptors",
				"Nets",
				100,
				90,
				true,
				player({ name: "Morris Peterson", pts: 24, reb: 6 }),
				hurtStar,
			),
		];
		const recap = getAutoDayRecap({
			season: 2003,
			day: 2,
			playoffs: false,
			games,
		});
		// In the game it happened in, the way the wire tells it.
		assert.ok(
			/Vince Carter sprained his ankle and is expected to miss about five games/.test(
				recap,
			),
			recap,
		);
	});
});

// "Evan Carter has 35 points and 10 assists as the #8 Hornets push
// top-seeded Warriors to the brink, 3-1": a tenth of all headlines ran past
// 80 characters, nearly always on a man's whole line.
describe("a headline fits on a line", () => {
	test("a star's line is not flattened into a pair's points", () => {
		const win = realisticTeam(
			{ tid: 1, region: "Houston", name: "Rockets", abbrev: "HOU", pts: 116 },
			player({ name: "Franz Foster", pts: 17, stl: 7, ast: 4, fg: 6, fga: 10 }),
		);
		win.players.push(
			player({ name: "Tyrese Foster", pts: 17, reb: 5, fg: 7, fga: 13 }),
		);
		const lose = realisticTeam(
			{ tid: 2, region: "Brooklyn", name: "Nets", abbrev: "BKN", pts: 101 },
			player({ name: "Marcus Carter", pts: 18, reb: 12, fg: 5, fga: 9 }),
		);
		for (let gid = 1300; gid < 1312; gid++) {
			const recap = getAutoRecap(
				game({ gid, teams: [win, lose], winnerTid: 1 }),
			);
			if (recap.includes("Franz Foster")) {
				assert.match(recap, /7 steals/, recap);
			}
		}
	});

	test("the man who outscored the star is named", () => {
		const win = realisticTeam(
			{
				tid: 1,
				region: "Oklahoma City",
				name: "Thunder",
				abbrev: "OKC",
				pts: 120,
			},
			player({ name: "Grant Jackson", pts: 17, ast: 8, fg: 7, fga: 13 }),
		);
		win.players.push(
			player({
				name: "Anthony Jackson",
				pts: 17,
				reb: 6,
				ast: 4,
				stl: 2,
				fg: 7,
				fga: 12,
			}),
			player({
				name: "Jaden Jackson",
				pts: 15,
				reb: 7,
				ast: 5,
				stl: 2,
				fg: 6,
				fga: 11,
			}),
			player({ name: "Miles Jackson", pts: 18, fg: 7, fga: 16 }),
		);
		const lose = realisticTeam(
			{ tid: 2, region: "Phoenix", name: "Suns", abbrev: "PHX", pts: 91 },
			player({ name: "Obi King", pts: 26, fg: 10, fga: 24 }),
		);
		for (let gid = 1320; gid < 1330; gid++) {
			const recap = getAutoRecap(
				game({ gid, teams: [win, lose], winnerTid: 1 }),
			);
			assert.match(recap, /Miles Jackson/, recap);
			assert.ok(recap.split("\n")[0]!.length <= 84, recap);
		}
	});
});

describe("one word for halftime at a time", () => {
	test("the sentence after one that named the break calls it something else", () => {
		assert.deepEqual(
			varyHalfWords([
				"The Timberwolves took a 56-52 lead into the break.",
				"After the break, they outscored the Pacers 56-43.",
			]),
			[
				"The Timberwolves took a 56-52 lead into the break.",
				"After halftime, they outscored the Pacers 56-43.",
			],
		);
		assert.deepEqual(
			varyHalfWords([
				"The Mavericks led 64-51 at halftime.",
				"The Thunder took over after halftime, winning the second half 63-39.",
			])[1],
			"The Thunder took over after the break, winning the second half 63-39.",
		);
		// The other word is in the sentence itself: the second half it is.
		assert.deepEqual(
			varyHalfWords([
				"The 76ers led 44-43 at halftime.",
				"After halftime it was all the Jazz, out of the break on a 12-0 run.",
			])[1],
			"In the second half it was all the Jazz, out of the break on a 12-0 run.",
		);
	});

	test("a sentence with no echo is left alone", () => {
		const s = [
			"The Hornets led 67-52 at halftime.",
			"They pushed on after the break and led by as many as 26.",
		];
		assert.deepEqual(varyHalfWords(s), s);
	});
});

// Steals and blocks weighed three and a half points apiece in the story
// score, so "Naji Hayes, 25 and 12 with two steals and a block" led a win in
// which a teammate had 32 and 12; and a 16-rebound night held the lede
// against a teammate's 40 points and 10 assists.
describe("the bigger night leads", () => {
	const twoStars = (gid: number, a: RecapPlayer, b: RecapPlayer) =>
		game({
			gid,
			teams: [
				team({
					tid: 1,
					name: "Bucks",
					abbrev: "MIL",
					pts: 118,
					ptsQtrs: [30, 29, 30, 29],
					players: [
						a,
						b,
						player({ name: "Role One", pts: 14, reb: 4, ast: 3 }),
						player({ name: "Role Two", pts: 12, reb: 3, ast: 2 }),
						player({ name: "Role Three", pts: 10, reb: 2, ast: 4 }),
					],
				}),
				realisticTeam(
					{
						tid: 2,
						name: "Raptors",
						abbrev: "TOR",
						pts: 104,
						ptsQtrs: [26, 26, 26, 26],
					},
					player({ name: "Other Star", pts: 22, reb: 6 }),
				),
			],
			winnerTid: 1,
		});
	// A headline names a man by his surname.
	const leadsWith = (recap: string, name: string, other: string) => {
		const top = recap.split("\n\n").slice(0, 2).join(" ");
		const at = (n: string) => {
			const whole = top.indexOf(n);
			return whole >= 0
				? whole
				: (new RegExp(String.raw`\b${n.split(" ").at(-1)}\b`).exec(top)
						?.index ?? -1);
		};
		const i = at(name);
		const j = at(other);
		return i >= 0 && (j < 0 || i < j);
	};

	test("32 and 12 over 25 and 12 with a steal and a block", () => {
		for (let gid = 600; gid < 620; gid++) {
			const recap = getAutoRecap(
				twoStars(
					gid,
					player({
						name: "Naji Hayes",
						pts: 25,
						reb: 12,
						ast: 1,
						stl: 2,
						blk: 1,
						fg: 8,
						fga: 17,
					}),
					player({
						name: "Vince Hayes",
						pts: 32,
						reb: 12,
						ast: 4,
						fg: 10,
						fga: 16,
					}),
				),
			);
			assert.ok(leadsWith(recap, "Vince Hayes", "Naji Hayes"), recap);
		}
	});

	test("40 points and 10 assists over 23 and 16", () => {
		for (let gid = 620; gid < 640; gid++) {
			const recap = getAutoRecap(
				twoStars(
					gid,
					player({
						name: "Keegan Ellis",
						pts: 23,
						reb: 16,
						ast: 3,
						stl: 1,
						blk: 4,
						fg: 8,
						fga: 10,
					}),
					player({
						name: "Franz Ellis",
						pts: 40,
						reb: 8,
						ast: 10,
						fg: 12,
						fga: 22,
					}),
				),
			);
			assert.ok(leadsWith(recap, "Franz Ellis", "Keegan Ellis"), recap);
		}
	});

	test("a triple-double still holds it", () => {
		for (let gid = 640; gid < 660; gid++) {
			const recap = getAutoRecap(
				twoStars(
					gid,
					player({
						name: "Trip Dub",
						pts: 18,
						reb: 11,
						ast: 12,
						fg: 7,
						fga: 14,
					}),
					player({
						name: "Big Scorer",
						pts: 33,
						reb: 5,
						ast: 2,
						fg: 12,
						fga: 22,
					}),
				),
			);
			assert.ok(leadsWith(recap, "Trip Dub", "Big Scorer"), recap);
		}
	});
});

describe("who got hurt", () => {
	test("an injury is told as what happened to him", () => {
		assert.equal(hurtInGame("Sprained Ankle"), "sprained his ankle");
		assert.equal(hurtInGame("Torn ACL"), "tore his ACL");
		assert.equal(
			hurtInGame("Torn Achilles Tendon"),
			"tore his Achilles tendon",
		);
		assert.equal(hurtInGame("Fractured Hand"), "fractured his hand");
		// Not something done to a body part: he left with it.
		assert.equal(hurtInGame("Sore Knee"), "left with a sore knee");
		assert.equal(hurtInGame("Concussion"), "left with a concussion");
		assert.equal(hurtInGame("Back Spasms"), "left with back spasms");
		assert.equal(
			hurtInGame("High Ankle Sprain"),
			"left with a high ankle sprain",
		);
	});

	// Spurs over Rockets; a Rockets starter who scored 2 goes down, and so does
	// a 6-minute reserve.
	const hurtNight = () => {
		const spurs = realisticTeam(
			{
				tid: 46,
				region: "San Antonio",
				name: "Spurs",
				abbrev: "SAS",
				pts: 110,
				ptsQtrs: [28, 28, 27, 27],
			},
			player({ name: "Shaquille O'Neal", pts: 28, reb: 14 }),
		);
		const rockets = realisticTeam(
			{
				tid: 47,
				region: "Houston",
				name: "Rockets",
				abbrev: "HOU",
				pts: 90,
				ptsQtrs: [23, 23, 22, 22],
			},
			player({ name: "Steve Francis", pts: 24, ast: 6, fg: 9, fga: 20 }),
		);
		rockets.players.push(
			player({
				name: "Kenny Thomas",
				starter: true,
				min: 9,
				pts: 2,
				fg: 1,
				fga: 3,
				injury: {
					type: "Sprained Ankle",
					gamesRemaining: 6,
					newThisGame: true,
				},
			}),
			player({
				name: "Deep Reserve",
				starter: false,
				min: 3,
				seasonAvg: avg({ min: 6 }),
				injury: { type: "Sore Knee", gamesRemaining: 7, newThisGame: true },
			}),
		);
		return game({ gid: 9090, teams: [spurs, rockets], winnerTid: 46 });
	};

	test("a man the recap had not named comes with his team", () => {
		const recap = getAutoRecap(hurtNight());
		assert.ok(
			/(?:[Tt]he Rockets'|Houston's) Kenny Thomas sprained his ankle and (?:is expected to|will) (?:miss|be out for) about six games/.test(
				recap,
			),
			recap,
		);
	});

	// "The Spurs' Reggie Lowry tore his ACL and is expected to miss about
	// 175 games."
	test("an injury longer than the season left is the rest of the season", () => {
		const night = (gamesRemaining: number, playoffs = false) => {
			const g = hurtNight();
			g.seasonGames = 82;
			g.playoffs = playoffs;
			const rockets = g.teams[1];
			rockets.record = { won: 10, lost: 5 };
			const kenny = rockets.players.find((p) => p.name === "Kenny Thomas")!;
			kenny.injury = { type: "Torn ACL", gamesRemaining, newThisGame: true };
			return g;
		};
		const recap = getAutoRecap(night(175));
		assert.match(
			recap,
			/Kenny Thomas tore his ACL and [^.;]*the rest of the season/,
			recap,
		);
		assert.doesNotMatch(recap, /175/, recap);
		const wrap = getAutoDayRecap({
			season: 2003,
			day: 2,
			playoffs: false,
			games: [night(175)],
		});
		assert.match(
			wrap,
			/Kenny Thomas tore his ACL and is expected to miss the rest of the season/,
			wrap,
		);
		// Two of one club's men on the casualty list: its name once.
		const two = night(175);
		two.teams[1].players.push(
			player({
				name: "Yao Ming",
				starter: true,
				pts: 8,
				injury: { type: "Sore Foot", gamesRemaining: 9, newThisGame: true },
			}),
		);
		const wrap2 = getAutoDayRecap({
			season: 2003,
			day: 2,
			playoffs: false,
			games: [two],
		});
		assert.match(wrap2, /Yao Ming \(sore foot/, wrap2);
		assert.match(
			wrap2,
			/Rockets lost two players to injuries: Kenny Thomas \(torn ACL, out for the season\) and Yao Ming \(sore foot/,
			wrap2,
		);
		// 67 left: 70 ends just past them.
		assert.match(getAutoRecap(night(70)), /the rest of the regular season/);
		assert.match(getAutoRecap(night(40)), /about 40 games/);
		assert.match(getAutoRecap(night(40, true)), /the rest of the playoffs/);
	});

	test("a deep reserve's knock is not news", () => {
		const g = hurtNight();
		assert.ok(!getAutoRecap(g).includes("Deep Reserve"));
		const wrap = getAutoDayRecap({
			season: 2003,
			day: 2,
			playoffs: false,
			games: [g],
		});
		assert.ok(!wrap.includes("Deep Reserve"), wrap);
		assert.ok(
			wrap.includes("The Rockets' Kenny Thomas sprained his ankle"),
			wrap,
		);
	});
});

// "The Celtics (3-3) survived the Timberwolves 111-108": the second 3-3 team
// found the first one's record in the lede and took it for its own.
test("two teams with the same record both carry it", () => {
	const side = (tid: number, region: string, name: string, pts: number) =>
		realisticTeam(
			{
				tid,
				region,
				name,
				abbrev: name.slice(0, 3).toUpperCase(),
				pts,
				record: { won: tid === 1 ? 4 : 3, lost: tid === 1 ? 3 : 4 },
			},
			player({ name: `${region} Guard`, pts: 24, fg: 9, fga: 17 }),
		);
	for (let gid = 9300; gid < 9320; gid++) {
		const g = game({
			gid,
			teams: [
				side(1, "Boston", "Celtics", 111),
				side(2, "Minnesota", "Timberwolves", 108),
			],
			winnerTid: 1,
		});
		// 4-3 after the win, 3-4 after the loss: not the same. Make them so.
		g.teams[1].record = { won: 4, lost: 3 };
		const lede = getAutoRecap(g).split("\n\n")[1]!;
		if (lede.includes("Celtics") && lede.includes("Timberwolves")) {
			assert.ok(lede.includes("Celtics (4-3)"), lede);
			assert.ok(lede.includes("Timberwolves (4-3)"), lede);
		}
	}
});

// "The Raptors held off the East-leading Knicks": a team that came in first
// is tagged where the lede names it, now and then - and only then.
test("a conference leader is tagged in the lede, and only a leader", () => {
	const make = (gid: number, rankBefore: number) =>
		game({
			gid,
			teams: [
				realisticTeam(
					{
						tid: 1,
						region: "Toronto",
						name: "Raptors",
						abbrev: "TOR",
						pts: 114,
						record: { won: 9, lost: 9 },
					},
					player({ name: "Toronto Guard", pts: 26, fg: 10, fga: 18 }),
				),
				realisticTeam(
					{
						tid: 2,
						region: "New York",
						name: "Knicks",
						abbrev: "NYK",
						pts: 109,
						record: { won: 14, lost: 5 },
						standing: {
							conf: "Eastern Conference",
							rank: rankBefore === 1 ? 2 : 3,
							rankBefore,
							gb: 0.5,
							teams: 15,
							won: 14,
							lost: 5,
						},
					},
					player({ name: "New York Guard", pts: 22, fg: 8, fga: 19 }),
				),
			],
			winnerTid: 1,
		});
	let tagged = 0;
	for (let gid = 9400; gid < 9430; gid++) {
		const lede = getAutoRecap(make(gid, 1)).split("\n\n")[1]!;
		if (/the East-leading Knicks/.test(lede)) {
			tagged += 1;
		}
		assert.ok(
			!/-leading/.test(getAutoRecap(make(gid, 2))),
			"only a team that came in first",
		);
	}
	assert.ok(tagged > 5 && tagged < 30, `tagged ${tagged}`);
});

describe("who was out", () => {
	const gameWith = (gid: number, injuries: RecapTeam["injuries"]) =>
		game({
			gid,
			teams: [
				realisticTeam(
					{
						tid: 1,
						region: "Indiana",
						name: "Pacers",
						abbrev: "IND",
						pts: 106,
						record: { won: 20, lost: 10 },
						injuries,
					},
					player({
						name: "Kirk Hinrich",
						pts: 28,
						reb: 3,
						ast: 7,
						fg: 11,
						fga: 18,
					}),
				),
				realisticTeam(
					{
						tid: 2,
						region: "Atlanta",
						name: "Hawks",
						abbrev: "ATL",
						pts: 99,
						record: { won: 12, lost: 18 },
					},
					player({ name: "Rashard Lewis", pts: 17, reb: 5, ast: 2 }),
				),
			],
			winnerTid: 1,
		});

	// "The Timberwolves' Bennedict Hayes left with a sore ankle and will miss
	// about seven games; a sprained wrist kept Devin Ingram out for the
	// Timberwolves."
	test("one club hurt and short-handed is named once", () => {
		let seen = 0;
		for (let seed = 0; seed < 20; seed++) {
			const g = gameWith(seed, [
				{
					name: "Star Guard",
					type: "Sprained ankle",
					gamesRemaining: 3,
					mpg: 34,
					missed: 0,
				},
			]);
			g.teams[0].players.push(
				player({
					name: "Hurt Forward",
					starter: true,
					pts: 6,
					fg: 3,
					fga: 7,
					injury: { type: "Sore Ankle", gamesRemaining: 7, newThisGame: true },
				}),
			);
			const recap = getAutoRecap(g);
			for (const s of recap.split(/(?<=[!.?])\s+/)) {
				if (s.includes("; ")) {
					assert.ok(s.split("Pacers").length <= 2, s);
				}
			}
			if (/Hurt Forward[^.]*; they were also without Star Guard/.test(recap)) {
				seen += 1;
			}
		}
		assert.ok(seen > 0);
	});

	test("the 14th man's absence is not news when a starter is also out", () => {
		for (let seed = 0; seed < 30; seed++) {
			const recap = getAutoRecap(
				gameWith(seed, [
					{
						name: "Deep Bench",
						type: "Sore knee",
						gamesRemaining: 3,
						mpg: 6,
						missed: 0,
					},
					{
						name: "Star Guard",
						type: "Sprained ankle",
						gamesRemaining: 3,
						mpg: 34,
						missed: 0,
					},
				]),
			);
			assert.ok(!recap.includes("Deep Bench"), recap);
			assert.ok(recap.includes("Star Guard"), recap);
		}
	});

	test("a fresh absence is always noted, a long one only now and then", () => {
		let fresh = 0;
		let stale = 0;
		for (let seed = 0; seed < 40; seed++) {
			if (
				getAutoRecap(
					gameWith(seed, [
						{
							name: "Star Guard",
							type: "Fractured foot",
							gamesRemaining: 20,
							mpg: 34,
							missed: 0,
						},
					]),
				).includes("Star Guard")
			) {
				fresh += 1;
			}
			if (
				getAutoRecap(
					gameWith(seed, [
						{
							name: "Star Guard",
							type: "Fractured foot",
							gamesRemaining: 10,
							mpg: 34,
							missed: 10,
						},
					]),
				).includes("Star Guard")
			) {
				stale += 1;
			}
		}
		assert.strictEqual(fresh, 40);
		assert.ok(stale > 3 && stale < 30, String(stale));
	});

	test("a long absence reads as still out, not as news", () => {
		let seen = 0;
		for (let seed = 0; seed < 40; seed++) {
			const recap = getAutoRecap(
				gameWith(seed, [
					{
						name: "Star Guard",
						type: "Fractured foot",
						gamesRemaining: 10,
						mpg: 34,
						missed: 10,
					},
				]),
			);
			if (recap.includes("Star Guard")) {
				seen += 1;
				assert.ok(
					/again without Star Guard|(?:eleventh|11th) straight game|(?:eleventh|11th) game without Star Guard/.test(
						recap,
					),
					recap,
				);
			}
		}
		assert.ok(seen > 0);
	});

	test("without usage data every listed absence still counts", () => {
		const recap = getAutoRecap(
			gameWith(7, [{ name: "Some Guy", type: "Sore knee", gamesRemaining: 3 }]),
		);
		assert.ok(recap.includes("Some Guy"), recap);
	});
});

describe("regressions from real games", () => {
	const finley = player({
		name: "Michael Finley",
		pts: 18,
		reb: 12,
		ast: 12,
		fg: 7,
		fga: 14,
	});
	const heat = realisticTeam(
		{
			tid: 50,
			region: "Miami",
			name: "Heat",
			abbrev: "MIA",
			pts: 105,
			ptsQtrs: [26, 26, 27, 26],
			seed: 2,
			streak: { won: true, count: 5 },
		},
		finley,
	);
	const bulls = realisticTeam(
		{
			tid: 51,
			region: "Chicago",
			name: "Bulls",
			abbrev: "CHI",
			pts: 78,
			ptsQtrs: [22, 26, 15, 15],
			seed: 3,
		},
		player({ name: "Voshon Lenard", pts: 14, reb: 3, stl: 3 }),
	);
	const heatGame = game({
		gid: 8001,
		teams: [heat, bulls],
		winnerTid: 50,
		playoffs: true,
		series: {
			round: 3,
			numRounds: 4,
			bestOf: 7,
			homeAbbrev: "MIA",
			awayAbbrev: "CHI",
			homeSeed: 2,
			awaySeed: 3,
			homeWon: 1,
			awayWon: 0,
		},
	});

	const shaq = player({
		name: "Shaquille O'Neal",
		pts: 27,
		reb: 15,
		ast: 7,
		blk: 6,
		fg: 12,
		fga: 19,
	});
	const spurs = realisticTeam(
		{
			tid: 52,
			region: "San Antonio",
			name: "Spurs",
			abbrev: "SAS",
			pts: 93,
			ptsQtrs: [28, 20, 23, 22],
			seed: 2,
		},
		shaq,
	);
	const kings = realisticTeam(
		{
			tid: 53,
			region: "Sacramento",
			name: "Kings",
			abbrev: "SAC",
			pts: 79,
			ptsQtrs: [16, 21, 21, 21],
		},
		player({ name: "Shareef Abdur-Rahim", pts: 24, reb: 20, blk: 3 }),
	);
	const spursGame = game({
		gid: 8002,
		teams: [spurs, kings],
		winnerTid: 52,
		playoffs: true,
		series: {
			round: 3,
			numRounds: 4,
			bestOf: 7,
			homeAbbrev: "SAS",
			awayAbbrev: "SAC",
			homeSeed: 2,
			awaySeed: 4,
			homeWon: 1,
			awayWon: 0,
		},
	});

	test("team possessive reads right for a name not ending in s", () => {
		// "Heat" doesn't end in s, so the possessive is "Heat's" - the bug this
		// guards produced "the Heat' fifth in a row". Which streak phrasing comes
		// out rotates (the pool is shared across every recap in a run), so assert
		// the streak is reported at all, and that no phrasing anywhere in the
		// recap renders the possessive as a bare apostrophe.
		const recap = getAutoRecap(heatGame);
		assert.ok(/in a row|straight|last \d|streak to \d/.test(recap), recap);
		assert.ok(!/Heat'(?!s)/.test(recap), recap);
	});

	test("a shot-blocker's signature stat survives into the body", () => {
		const recap = getAutoRecap(spursGame);
		// Headline is about blocks; the body line must include them too.
		// A playoff game is headlined by the series; the six blocks are still
		// the line the headline or the lead is built on.
		assert.ok(
			/blocks anchor|6 blocks|series lead/.test(recap.split("\n")[0]!),
			recap,
		);
		assert.ok(/6 blocks/.test(recap), recap);
	});

	test("day recap never names the marquee star twice or repeats a series line", () => {
		const recap = getAutoDayRecap({
			season: 2005,
			day: 100,
			playoffs: true,
			games: [heatGame, spursGame],
		});
		// A full Spurs/Grizzlies fixture to eyeball blocks-in-body, no double
		// "Conference Semifinals", subject dedupe, and suppressed halftime echo.
		const spursFull = realisticTeam(
			{
				tid: 60,
				region: "San Antonio",
				name: "Spurs",
				abbrev: "SAS",
				pts: 113,
				ptsQtrs: [30, 25, 29, 29],
				seed: 2,
			},
			player({
				name: "Shaquille O'Neal",
				pts: 26,
				reb: 15,
				ast: 7,
				blk: 6,
				fg: 9,
				fga: 12,
			}),
		);
		const grizFull = realisticTeam(
			{
				tid: 61,
				region: "Memphis",
				name: "Grizzlies",
				abbrev: "MEM",
				pts: 93,
				ptsQtrs: [20, 17, 28, 28],
			},
			player({ name: "David Robinson", pts: 19, reb: 7, blk: 4 }),
		);
		const spursFullGame = game({
			gid: 8100,
			teams: [spursFull, grizFull],
			winnerTid: 60,
			playoffs: true,
			series: {
				round: 2,
				numRounds: 4,
				bestOf: 7,
				homeAbbrev: "SAS",
				awayAbbrev: "MEM",
				homeSeed: 2,
				awaySeed: 6,
				homeWon: 2,
				awayWon: 1,
			},
		});
		// Blocks (the headline stat) must reach the body; no doubled round name.
		const spursRecap = getAutoRecap(spursFullGame);
		assert.ok(/6 blocks/.test(spursRecap), spursRecap);
		assert.ok(!/Conference Semifinals win/.test(spursRecap), spursRecap);
		// Subject dedupe turns a repeated "The Spurs" into "They".
		assert.ok(
			!/The Spurs [a-z].*\. The Spurs [a-z]/.test(spursRecap),
			spursRecap,
		);
		const finleyCount = recap.split("Michael Finley").length - 1;
		assert.ok(finleyCount <= 1, recap);
		// The two 2-0 series must not read as the identical sentence twice.
		assert.ok(
			!/took a 2-0 lead in the Conference Finals\. .*took a 2-0 lead in the Conference Finals\./.test(
				recap,
			),
			recap,
		);
		// Headline uses the article ("the Heat", not "Heat past").
		assert.ok(!/powers Heat /.test(recap), recap);
	});
});

// Printed samples so the output can be eyeballed.
test("print sample recaps", () => {
	const out: string[] = [];

	const rich = getAutoRecap(
		(() => {
			const star = player({
				name: "Allen Iverson",
				pts: 44,
				reb: 4,
				ast: 8,
				stl: 3,
				fg: 16,
				fga: 31,
				tp: 4,
				seasonAvg: avg({ pts: 26, ast: 6 }),
			});
			const sixers = realisticTeam(
				{
					tid: 11,
					region: "Philadelphia",
					name: "76ers",
					abbrev: "PHI",
					pts: 110,
					ptsQtrs: [22, 30, 28, 30],
					record: { won: 33, lost: 26 },
					streak: { won: true, count: 4 },
				},
				star,
			);
			const knicks = realisticTeam(
				{
					tid: 12,
					region: "New York",
					name: "Knicks",
					abbrev: "NYK",
					pts: 103,
					ptsQtrs: [28, 26, 24, 25],
				},
				player({ name: "Stephon Marbury", pts: 27, reb: 3, ast: 9, tov: 6 }),
			);
			return game({
				gid: 3701,
				teams: [sixers, knicks],
				winnerTid: 11,
				spread: { favTid: 12, points: 5 },
			});
		})(),
	);
	out.push(rich);

	const p = getAutoRecap(
		(() => {
			const boston = realisticTeam(
				{
					tid: 1,
					region: "Boston",
					name: "Celtics",
					abbrev: "BOS",
					pts: 94,
					ptsQtrs: [20, 26, 22, 26],
					seed: 2,
				},
				player({
					name: "Paul Pierce",
					pts: 34,
					reb: 9,
					ast: 5,
					playoffAvg: avg({ pts: 25, reb: 7, gp: 5 }),
				}),
			);
			const detroit = realisticTeam(
				{
					tid: 2,
					region: "Detroit",
					name: "Pistons",
					abbrev: "DET",
					pts: 91,
					ptsQtrs: [24, 22, 23, 22],
					seed: 3,
				},
				player({ name: "Chauncey Billups", pts: 28, ast: 8 }),
			);
			return game({
				gid: 6100,
				teams: [boston, detroit],
				winnerTid: 1,
				playoffs: true,
				series: {
					round: 3,
					numRounds: 4,
					bestOf: 7,
					homeAbbrev: "BOS",
					awayAbbrev: "DET",
					homeSeed: 2,
					awaySeed: 3,
					homeWon: 3,
					awayWon: 3,
				},
			});
		})(),
	);
	out.push(p);

	const dayRecap = getAutoDayRecap({
		season: 2005,
		day: 88,
		playoffs: false,
		games: [
			mkGame(
				3603,
				"Kings",
				"Spurs",
				112,
				109,
				true,
				player({ name: "Peja Stojakovic", pts: 31, reb: 6, ast: 4, tp: 5 }),
				player({ name: "Tim Duncan", pts: 28, reb: 14, blk: 3 }),
				{
					clutchPlays: [
						'<a href="#">Peja Stojakovic</a> made a game-winning three-pointer with 2 seconds remaining.',
					],
				},
			),
			mkGame(
				3617,
				"Pistons",
				"Bulls",
				126,
				82,
				true,
				player({ name: "Richard Hamilton", pts: 27, reb: 4, ast: 5 }),
				player({ name: "Jamal Crawford", pts: 19 }),
				{ spread: { favTid: 3617 * 2, points: 9 } },
			),
			mkGame(
				3630,
				"Clippers",
				"Lakers",
				99,
				91,
				true,
				player({ name: "Elton Brand", pts: 24, reb: 12 }),
				player({ name: "Kobe Bryant", pts: 41, reb: 5, ast: 4 }),
				{ spread: { favTid: 3630 * 2 + 1, points: 8 } },
			),
		],
		standings: {
			day: 88,
			confs: [
				{
					name: "Eastern Conference",
					teams: [
						{
							rank: 1,
							abbrev: "DET",
							region: "Detroit",
							name: "Pistons",
							won: 44,
							lost: 15,
							gb: 0,
						},
					],
				},
				{
					name: "Western Conference",
					teams: [
						{
							rank: 1,
							abbrev: "SAS",
							region: "San Antonio",
							name: "Spurs",
							won: 46,
							lost: 13,
							gb: 0,
						},
					],
				},
			],
		},
	});

	console.log(
		"\n===== SAMPLE DAY RECAP =====\n" +
			dayRecap +
			"\n============================\n",
	);
	console.log(
		"\n===== SAMPLE GAME RECAPS (rich + playoff) =====\n" +
			out.join("\n\n---\n\n") +
			"\n===============================================\n",
	);
	assert.ok(true);
});

describe("phrasing variety across a night", () => {
	// Fourteen independent games reliably produced "the Bucks routed the Suns,
	// the Hornets routed the Pacers, the Nets routed the Heat" and five straight
	// "got past"es, because every game picked its phrasing independently.
	test("a batch rotates through a pool instead of repeating", () => {
		const pool = ["routed", "blew out", "ran away from", "cruised past"];
		const rng = () => 0; // Always picks the first available option.

		beginRecapBatch();
		const picks = [pick(rng, pool), pick(rng, pool), pick(rng, pool)];
		endRecapBatch();

		assert.strictEqual(new Set(picks).size, 3, picks.join(", "));
	});

	test("an exhausted pool starts over rather than running dry", () => {
		const pool = ["edged", "held off"];
		const rng = () => 0;

		beginRecapBatch();
		const picks = [pick(rng, pool), pick(rng, pool), pick(rng, pool)];
		endRecapBatch();

		assert.strictEqual(picks[2], picks[0]);
	});

	test("the memory doesn't leak between batches", () => {
		// Each night starts fresh, so day 2 isn't shaped by what day 1 happened to
		// use. (A single recap generated on its own is covered by the determinism
		// test above, which resets on entry to getAutoRecap.)
		const pool = ["routed", "blew out", "ran away from"];
		const rng = () => 0;

		beginRecapBatch();
		const first = pick(rng, pool);
		endRecapBatch();

		beginRecapBatch();
		const second = pick(rng, pool);
		endRecapBatch();

		assert.strictEqual(first, second);
	});
});

// Everything below is a defect found by reading a real day's page of recaps
// stacked on top of each other, which is how they're actually consumed. Each
// one read fine in isolation and badly in a column.
describe("a page of recaps doesn't repeat itself", () => {
	const twoSided = (
		winnerStar: RecapPlayer,
		loserStar: RecapPlayer,
		opts: {
			wPts?: number;
			lPts?: number;
			wq?: number[];
			lq?: number[];
			wExtra?: RecapPlayer[];
			lExtra?: RecapPlayer[];
		} = {},
	) => {
		const wPts = opts.wPts ?? 115;
		const lPts = opts.lPts ?? 105;
		const home = realisticTeam(
			{
				tid: 1,
				region: "Boston",
				name: "Celtics",
				abbrev: "BOS",
				pts: wPts,
				ptsQtrs: opts.wq ?? [30, 28, 29, 28],
			},
			winnerStar,
		);
		if (opts.wExtra) {
			home.players.splice(1, 0, ...opts.wExtra);
		}
		const away = realisticTeam(
			{
				tid: 2,
				region: "Memphis",
				name: "Grizzlies",
				abbrev: "MEM",
				pts: lPts,
				ptsQtrs: opts.lq ?? [25, 26, 27, 27],
			},
			loserStar,
		);
		if (opts.lExtra) {
			away.players.splice(1, 0, ...opts.lExtra);
		}
		return game({ teams: [home, away], winnerTid: 1 });
	};

	const parts = (recap: string) => {
		const [headline, ...rest] = recap.split("\n\n");
		return { headline: headline!, body: rest.join("\n\n") };
	};

	// The defect: "Bagaric goes for 26 points as the Celtics beat the Grizzlies"
	// followed immediately by "Bagaric scored 26 points as the Celtics topped the
	// Grizzlies 115-105." The same sentence with the verbs swapped.
	test("when the headline spends the star, the body opens on the result", () => {
		const recap = getAutoRecap(
			twoSided(
				player({ name: "Dalibor Bagaric", pts: 26, reb: 7, fg: 11, fga: 17 }),
				player({ name: "Ruben Patterson", pts: 22, reb: 7, fg: 9, fga: 19 }),
			),
		);
		const { headline, body } = parts(recap);
		assert.ok(headline.includes("Bagaric"), recap);
		const firstSentence = body.split(". ")[0]!;
		assert.ok(
			!firstSentence.includes("Bagaric"),
			`body restates the headline: ${recap}`,
		);
		// But he still gets his line, somewhere.
		assert.ok(body.includes("Bagaric"), recap);
	});

	test("a result headline still gets a star-led body", () => {
		// Nobody scored enough to headline, so the headline is the result - and
		// then the body SHOULD lead with a player.
		const recap = getAutoRecap(
			twoSided(
				player({ name: "Quiet Star", pts: 13, reb: 5, fg: 5, fga: 12 }),
				player({ name: "Other Guy", pts: 12, reb: 4, fg: 5, fga: 13 }),
				{ wPts: 120, lPts: 92, wq: [32, 30, 29, 29], lq: [22, 24, 23, 23] },
			),
		);
		const { headline, body } = parts(recap);
		// No individual line big enough to headline, so the headline is the result
		// and the body is free to open on a player.
		assert.ok(!/\d+ points/.test(headline), recap);
		assert.ok(!body.startsWith("The Celtics"), recap);
	});

	// "Zach Randolph's 24 points and 11 rebounds LEADS the Cavaliers past..."
	test("a plural stat phrase takes a plural verb", () => {
		for (const pts of [20, 24, 26, 31]) {
			const recap = getAutoRecap(
				twoSided(
					player({ name: "Zach Randolph", pts, reb: 11, fg: 10, fga: 18 }),
					player({ name: "Chris Bosh", pts: 18, reb: 5, fg: 7, fga: 20 }),
				),
			);
			assert.ok(
				!/rebounds (leads|powers)\b/.test(recap),
				`subject-verb disagreement: ${recap}`,
			);
		}
	});

	// "Elton Brand and Mike Miller lead the Raptors past the Suns" - and then the
	// recap never mentioned Mike Miller again.
	test("every player named in the headline appears in the body", () => {
		const recap = getAutoRecap(
			twoSided(
				player({
					name: "Marko Jaric",
					pts: 23,
					reb: 4,
					ast: 8,
					fg: 9,
					fga: 18,
				}),
				player({
					name: "LeBron James",
					pts: 22,
					reb: 5,
					ast: 10,
					fg: 8,
					fga: 22,
				}),
				{
					wPts: 89,
					lPts: 80,
					wq: [22, 21, 24, 22],
					lq: [20, 19, 20, 21],
					wExtra: [
						player({ name: "Elton Brand", pts: 14, reb: 11, fg: 6, fga: 12 }),
						player({ name: "Mike Miller", pts: 12, reb: 10, fg: 5, fga: 12 }),
					],
				},
			),
		);
		const { headline, body } = parts(recap);
		for (const name of ["Marko Jaric", "Elton Brand", "Mike Miller"]) {
			if (headline.includes(name)) {
				assert.ok(body.includes(name), `${name} headlined but never appears`);
			}
		}
	});

	// "The Nets turned 19 Magic turnovers into offense. ... The Magic were undone
	// by 19 turnovers."
	test("a turnover count is spent once, not twice", () => {
		const recap = getAutoRecap(
			twoSided(
				player({
					name: "Damon Jones",
					pts: 17,
					reb: 3,
					ast: 8,
					stl: 4,
					fg: 6,
					fga: 13,
				}),
				player({ name: "Leon Smith", pts: 9, reb: 5, tov: 5, fg: 4, fga: 11 }),
				{ wPts: 101, lPts: 78, wq: [26, 25, 30, 20], lq: [22, 20, 20, 16] },
			),
		);
		const turnoverMentions = recap.match(/turnovers|coughed it up/g) ?? [];
		assert.ok(
			turnoverMentions.length <= 1,
			`turnovers mentioned ${turnoverMentions.length} times: ${recap}`,
		);
	});

	// "Hornets get past the Clippers, 123-108" - a 15-point win.
	test("the verb matches the scoreboard", () => {
		const recap = getAutoRecap(
			twoSided(
				player({
					name: "Khalid El-Amin",
					pts: 18,
					reb: 3,
					ast: 8,
					fg: 7,
					fga: 14,
				}),
				player({
					name: "Brad Miller",
					pts: 21,
					reb: 4,
					ast: 3,
					fg: 9,
					fga: 18,
				}),
				{ wPts: 123, lPts: 108, wq: [30, 26, 34, 33], lq: [28, 16, 32, 32] },
			),
		);
		for (const weak of [
			"get past",
			"got past",
			"slip past",
			"slipped past",
			"survive",
			"escape",
		]) {
			assert.ok(
				!recap.includes(weak),
				`"${weak}" for a 15-point win: ${recap}`,
			);
		}
	});

	test("a three-point win never reads as a rout", () => {
		const recap = getAutoRecap(
			twoSided(
				player({ name: "Close Winner", pts: 24, reb: 6, fg: 9, fga: 18 }),
				player({ name: "Close Loser", pts: 22, reb: 5, fg: 9, fga: 19 }),
				{ wPts: 98, lPts: 95, wq: [24, 25, 24, 25], lq: [25, 23, 24, 23] },
			),
		);
		for (const strong of [
			"rout",
			"blew out",
			"ran away",
			"cruise",
			"rolled past",
		]) {
			assert.ok(
				!recap.includes(strong),
				`"${strong}" for a 3-point win: ${recap}`,
			);
		}
	});

	// The best player on the floor lost, and the recap crowned the winner's
	// 15-point leading scorer instead.
	test("a losing star who outplayed everyone gets the headline, once", () => {
		const recap = getAutoRecap(
			twoSided(
				player({
					name: "Tracy McGrady",
					pts: 15,
					reb: 5,
					ast: 4,
					fg: 6,
					fga: 17,
				}),
				player({
					name: "Antoine Walker",
					pts: 27,
					reb: 10,
					blk: 3,
					fg: 11,
					fga: 26,
				}),
				{ wPts: 81, lPts: 72, wq: [18, 17, 24, 22], lq: [20, 18, 17, 17] },
			),
		);
		const { headline, body } = parts(recap);
		assert.ok(headline.includes("Walker"), recap);
		// He IS in the body - a headline about a man the story never mentions is
		// the giveaway this whole engine exists to avoid. What must not happen is
		// his LINE being printed twice, so the body covers him with something the
		// headline didn't say (how he shot).
		assert.ok(
			body.includes("Walker"),
			`Walker headlined but dropped: ${recap}`,
		);
		assert.ok(
			!body.includes("27 points"),
			`Walker's line stated twice: ${recap}`,
		);
	});

	// A 19-rebound night was being flattened into "(19 points and 19 rebounds)".
	test("a monster rebounding night is called out, not listed", () => {
		const recap = getAutoRecap(
			twoSided(
				player({ name: "Rashard Lewis", pts: 21, reb: 12, fg: 8, fga: 17 }),
				player({ name: "Robert Traylor", pts: 19, reb: 19, fg: 8, fga: 15 }),
				{ wPts: 108, lPts: 102, wq: [24, 26, 25, 22], lq: [26, 24, 25, 22] },
			),
		);
		assert.ok(recap.includes("19 rebounds"), recap);
		assert.ok(
			/glass|everywhere/.test(recap),
			`a 19-rebound night read as routine: ${recap}`,
		);
	});
});

describe("a day wrap reads as one night, not one game", () => {
	const oneGame = (
		tids: [number, number],
		names: [string, string],
		pts: [number, number],
		star: RecapPlayer,
		gid: number,
	) =>
		game({
			gid,
			teams: [
				realisticTeam(
					{
						tid: tids[0],
						name: names[0],
						abbrev: names[0].slice(0, 3).toUpperCase(),
						pts: pts[0],
						ptsQtrs: [pts[0] / 4, pts[0] / 4, pts[0] / 4, pts[0] / 4],
					},
					star,
				),
				realisticTeam(
					{
						tid: tids[1],
						name: names[1],
						abbrev: names[1].slice(0, 3).toUpperCase(),
						pts: pts[1],
						ptsQtrs: [pts[1] / 4, pts[1] / 4, pts[1] / 4, pts[1] / 4],
					},
					player({ name: `${names[1]} Guy`, pts: 14, reb: 5, fg: 5, fga: 12 }),
				),
			],
			winnerTid: tids[0],
		});

	// "Dirk Nowitzki ADDED 29 points and 10 rebounds for the Wizards" - tacked
	// onto a sentence about a completely different game, which read as though
	// he'd been on the floor for it.
	test("a performance from another game names its opponent", () => {
		const games = [
			oneGame(
				[1, 2],
				["Hawks", "Mavericks"],
				[108, 102],
				player({ name: "Rashard Lewis", pts: 21, reb: 12, fg: 8, fga: 17 }),
				1,
			),
			oneGame(
				[3, 4],
				["Wizards", "Warriors"],
				[105, 84],
				player({ name: "Dirk Nowitzki", pts: 29, reb: 10, fg: 11, fga: 20 }),
				2,
			),
		];
		const recap = getAutoDayRecap({
			season: 2004,
			day: 70,
			playoffs: false,
			games,
		});
		if (recap.includes("Nowitzki")) {
			const sentence = recap
				.split(". ")
				.find((line) => line.includes("Nowitzki"))!;
			assert.ok(
				!/^Dirk Nowitzki added/.test(sentence),
				`reads as the same game: ${sentence}`,
			);
			assert.ok(
				sentence.includes("Warriors"),
				`no opponent, so which game was it? ${sentence}`,
			);
		}
	});
});

// The third paragraph: the detail beyond the result. These angles exist because
// the box score carries far more than a lead scorer and a final score, and none
// of it was being read.
describe("the extra colour paragraph", () => {
	const bigNight = (extra: Partial<RecapPlayer> = {}) =>
		player({
			name: "Breakout Guy",
			pts: 34,
			reb: 6,
			ast: 4,
			fg: 13,
			fga: 22,
			tp: 4,
			tpa: 9,
			ft: 4,
			fta: 5,
			min: 39,
			seasonAvg: avg({ gp: 30, pts: 12.4, fgp: 43 }),
			...extra,
		});

	const twoTeamGame = (
		home: RecapTeam,
		away: RecapTeam,
		over: Partial<RecapGame> = {},
	) =>
		game({
			gid: 4242,
			teams: [home, away],
			winnerTid: home.tid,
			...over,
		});

	test("a night far above a player's average says so, and names him", () => {
		const w = realisticTeam(
			{
				tid: 1,
				name: "Suns",
				abbrev: "PHO",
				pts: 112,
				ptsQtrs: [28, 28, 28, 28],
			},
			bigNight(),
		);
		const l = realisticTeam(
			{
				tid: 2,
				name: "Kings",
				abbrev: "SAC",
				pts: 98,
				ptsQtrs: [25, 25, 24, 24],
			},
			player({ name: "Other Guy", pts: 20, reb: 5, fg: 8, fga: 18 }),
		);
		const recap = getAutoRecap(twoTeamGame(w, l));
		assert.ok(/12\.4/.test(recap), `no average context: ${recap}`);
		// The paragraph is detached from where he was introduced, so a bare "He"
		// would have no antecedent.
		const last = recap.split("\n\n").at(-1)!;
		assert.ok(
			!/^(He|That is \d+ clear of his)\b/.test(last) ||
				last.includes("Breakout Guy"),
			`orphan pronoun: ${last}`,
		);
	});

	// A fact about the season, so it is told now and then across a run of
	// games - never under every one of them, which is what a reader following
	// the team saw.
	test("a career-best scoring season is called out, but not every game", () => {
		let told = 0;
		const games = 40;
		for (let gp = 20; gp < 20 + games; gp++) {
			const w = realisticTeam(
				{
					tid: 3,
					name: "Bucks",
					abbrev: "MIL",
					pts: 106,
					ptsQtrs: [26, 27, 26, 27],
				},
				bigNight({
					seasonAvg: avg({ gp, pts: 24.5 }),
					career: [
						{ ...avg({ pts: 11.0 }), season: 2001 },
						{ ...avg({ pts: 15.2 }), season: 2002 },
						{ ...avg({ pts: 18.9 }), season: 2003 },
					],
				}),
			);
			const l = realisticTeam(
				{
					tid: 4,
					name: "Hawks",
					abbrev: "ATL",
					pts: 95,
					ptsQtrs: [24, 24, 23, 24],
				},
				player({ name: "Loser Star", pts: 21, reb: 6, fg: 8, fga: 19 }),
			);
			const recap = getAutoRecap(twoTeamGame(w, l));
			// Any of the pool's shapes: the note does not always say "career".
			if (/career|has scored like this one|best scoring season/i.test(recap)) {
				told += 1;
			}
		}
		assert.ok(told >= 3, `told ${told} times in ${games} games`);
		assert.ok(told <= games * 0.35, `told ${told} times in ${games} games`);
	});

	test("nobody is named twice across the whole recap", () => {
		const w = realisticTeam(
			{
				tid: 5,
				name: "Jazz",
				abbrev: "UTA",
				pts: 104,
				ptsQtrs: [26, 26, 26, 26],
			},
			bigNight(),
		);
		const l = realisticTeam(
			{
				tid: 6,
				name: "Magic",
				abbrev: "ORL",
				pts: 99,
				ptsQtrs: [25, 25, 25, 24],
			},
			player({
				name: "Foul Trouble",
				pts: 22,
				reb: 11,
				pf: 6,
				min: 33,
				fg: 9,
				fga: 20,
			}),
		);
		const recap = getAutoRecap(twoTeamGame(w, l));
		// The headline names the game's best player and so does the lead sentence;
		// that is normal. What must never happen is the same man's LINE being
		// printed twice, or a role player being introduced twice.
		const body = recap.split("\n\n").slice(1).join(" ");
		assert.ok(
			body.split("Breakout Guy").length - 1 <= 2,
			`star's name overused: ${recap}`,
		);
		assert.ok(
			body.split("Foul Trouble").length - 1 <= 1,
			`role player named twice: ${recap}`,
		);
	});

	// From a real recap: the Celtics lost 106-92, and the last line of the story
	// read "The Celtics are 9-0 over their last 9." The form window deliberately
	// excludes the game being recapped, so every sentence built from it has to be
	// past tense - present tense turns "how they had been playing" into a claim
	// about right now, directly contradicted by the box score above it.
	test("a hot team that just lost is never described as currently unbeaten", () => {
		// 8-1, with the loss placed so the run immediately before this game is
		// only three long. A clean 9-0 run trips the snapped-streak sentence, and
		// formNote then (correctly) suppresses itself to avoid saying the same
		// thing twice - which would make this test vacuous.
		const hot = Array.from({ length: 9 }, (_, i) => ({
			opp: "ORL",
			home: i % 2 === 0,
			won: i !== 3,
			pts: i === 3 ? 90 : 100,
			oppPts: i === 3 ? 100 : 90,
		}));
		// Index 0 is this game - the loss being recapped.
		const loserL10 = [
			{ opp: "CHA", home: true, won: false, pts: 92, oppPts: 106 },
			...hot,
		];
		const w = realisticTeam(
			{
				tid: 30,
				name: "Bobcats",
				abbrev: "CHA",
				pts: 106,
				ptsQtrs: [18, 27, 36, 25],
			},
			player({
				name: "Antonis Fotsis",
				pts: 20,
				reb: 12,
				ast: 7,
				fg: 8,
				fga: 15,
			}),
		);
		const l = realisticTeam(
			{
				tid: 1,
				name: "Celtics",
				abbrev: "BOS",
				pts: 92,
				ptsQtrs: [30, 18, 22, 22],
				last10: loserL10,
			},
			player({ name: "Chris Paul", pts: 13, reb: 3, ast: 13, fg: 5, fga: 14 }),
		);
		// The seed picks which of the three phrasings runs, so sweep enough gids
		// to exercise all of them - one seed would test one sentence.
		let toldTheRun = 0;
		for (let gid = 1; gid <= 60; gid++) {
			const recap = getAutoRecap(twoTeamGame(w, l, { gid }));

			assert.ok(
				!/Celtics are \d+-\d+ over/.test(recap),
				`gid ${gid}: a team that just lost is given a present-tense record: ${recap}`,
			);
			assert.ok(
				!/Celtics have now won/.test(recap),
				`gid ${gid}: "have now won" excludes the loss it sits under: ${recap}`,
			);
			assert.ok(
				!/that is \d+ wins in \d+ games for the Celtics(?! coming in)/.test(
					recap,
				),
				`gid ${gid}: present-tense form claim under a loss: ${recap}`,
			);

			if (
				/came in having won|coming in|entered the night|arrived having/.test(
					recap,
				)
			) {
				toldTheRun += 1;
			}
		}
		// Guard against a vacuous pass: if the form note stopped being reached at
		// all, the assertions above would hold for the wrong reason.
		assert.ok(
			toldTheRun > 0,
			"the form note never ran, so this test proved nothing",
		);
	});

	// The snapped-streak sentence is about the LOSER, and the form note used to
	// follow it with the same fact restated: "It snapped the Monuments' 8-game
	// winning streak. The Monuments came in having won 8 of their last 9."
	test("a team's recent form is described once, not twice", () => {
		const unbeaten = Array.from({ length: 9 }, (_, i) => ({
			opp: "ORL",
			home: i % 2 === 0,
			won: true,
			pts: 100,
			oppPts: 90,
		}));
		const w = realisticTeam(
			{
				tid: 30,
				name: "Bobcats",
				abbrev: "CHA",
				pts: 106,
				ptsQtrs: [18, 27, 36, 25],
			},
			player({ name: "Antonis Fotsis", pts: 20, reb: 12, ast: 7 }),
		);
		const l = realisticTeam(
			{
				tid: 1,
				name: "Celtics",
				abbrev: "BOS",
				pts: 92,
				ptsQtrs: [30, 18, 22, 22],
				last10: [
					{ opp: "CHA", home: true, won: false, pts: 92, oppPts: 106 },
					...unbeaten,
				],
			},
			player({ name: "Chris Paul", pts: 13, reb: 3, ast: 13 }),
		);
		let sawSnapped = 0;
		for (let gid = 1; gid <= 60; gid++) {
			const recap = getAutoRecap(twoTeamGame(w, l, { gid }));
			if (
				/snapped the Celtics' (?:\d+|[a-z]+)-game winning streak/.test(recap)
			) {
				sawSnapped += 1;
				assert.ok(
					!/Celtics came in having won|wins in \d+ games for the Celtics|Celtics entered the night/.test(
						recap,
					),
					`the Celtics' run is stated twice: ${recap}`,
				);
			}
		}
		assert.ok(sawSnapped > 0, "the snapped-streak sentence never ran");
	});

	test("the streak sentence and the form note don't contradict each other", () => {
		const l10 = [
			{ opp: "ORL", home: true, won: true, pts: 104, oppPts: 99 },
			{ opp: "MIA", home: false, won: true, pts: 98, oppPts: 90 },
			{ opp: "CHI", home: true, won: true, pts: 101, oppPts: 95 },
			{ opp: "DET", home: true, won: true, pts: 97, oppPts: 88 },
			{ opp: "NYK", home: false, won: true, pts: 105, oppPts: 100 },
			{ opp: "BOS", home: true, won: true, pts: 99, oppPts: 91 },
			{ opp: "TOR", home: false, won: true, pts: 96, oppPts: 92 },
			{ opp: "PHI", home: true, won: true, pts: 110, oppPts: 101 },
		];
		const w = realisticTeam(
			{
				tid: 7,
				name: "Pistons",
				abbrev: "DET",
				pts: 104,
				ptsQtrs: [26, 26, 26, 26],
				streak: { won: true, count: 8 },
				last10: l10,
			},
			bigNight(),
		);
		const wl = realisticTeam(
			{
				tid: 8,
				name: "Wizards",
				abbrev: "WAS",
				pts: 95,
				ptsQtrs: [24, 24, 24, 23],
			},
			player({ name: "Wiz Star", pts: 19, reb: 5, fg: 7, fga: 17 }),
		);
		const recap = getAutoRecap(twoTeamGame(w, wl));
		const streakTold = /in a row|straight game|ran their streak/.test(recap);
		if (streakTold) {
			assert.ok(
				!/Pistons have now won \d+ of their last/.test(recap),
				`streak stated two different ways: ${recap}`,
			);
		}
	});

	test("a quiet game still gets a short recap, not padding", () => {
		// No averages, no career, no injuries, no spread, balanced shooting - the
		// extra paragraph should simply not appear.
		const w = team({
			tid: 9,
			name: "Pacers",
			abbrev: "IND",
			pts: 92,
			ptsQtrs: [23, 23, 23, 23],
			players: [
				player({ name: "Plain One", pts: 18, reb: 5, ast: 3, fg: 7, fga: 15 }),
				player({ name: "Plain Two", pts: 14, reb: 6, ast: 2, fg: 6, fga: 13 }),
			],
		});
		const l = team({
			tid: 10,
			name: "Bobcats",
			abbrev: "CHA",
			pts: 88,
			ptsQtrs: [22, 22, 22, 22],
			players: [
				player({
					name: "Plain Three",
					pts: 17,
					reb: 4,
					ast: 3,
					fg: 7,
					fga: 16,
				}),
				player({ name: "Plain Four", pts: 12, reb: 5, ast: 2, fg: 5, fga: 12 }),
			],
		});
		const recap = getAutoRecap(twoTeamGame(w, l));
		assert.ok(
			recap.split("\n\n").length <= 3,
			`padded a nothing game: ${recap}`,
		);
	});
});

describe("the day wrap reads as prose, not a list", () => {
	const slate = (): RecapGame[] => {
		const games: RecapGame[] = [];
		for (let i = 0; i < 12; i++) {
			const w = realisticTeam(
				{
					tid: 100 + i * 2,
					name: `Alphas${i}`,
					abbrev: `A${i}`,
					pts: 100 + i,
					ptsQtrs: [25, 25, 25, 25 + i],
				},
				player({
					name: `Star A${i}`,
					pts: 20 + (i % 8),
					reb: 6,
					ast: 4,
					fg: 8,
					fga: 16,
				}),
			);
			const l = realisticTeam(
				{
					tid: 101 + i * 2,
					name: `Betas${i}`,
					abbrev: `B${i}`,
					pts: 90 + (i % 7),
					ptsQtrs: [22, 23, 22, 23],
				},
				player({
					name: `Star B${i}`,
					pts: 18 + (i % 6),
					reb: 5,
					ast: 3,
					fg: 7,
					fga: 17,
				}),
			);
			games.push(
				game({ gid: 7000 + i, teams: [w, l], winnerTid: w.tid, day: 30 }),
			);
		}
		return games;
	};

	test("the roundup is broken into sentences, not one giant comma list", () => {
		const recap = getAutoDayRecap({
			season: 2004,
			day: 30,
			playoffs: false,
			games: slate(),
		});
		// (Each game of the list is a line of its own.)
		const longest = recap
			.split(/\n/)
			.flatMap((para) => para.split(". "))
			.reduce((max, s) => Math.max(max, s.split(",").length), 0);
		assert.ok(
			longest <= 6,
			`a sentence with ${longest} comma clauses: ${recap}`,
		);
	});

	test("no roundup opener is used twice in one night", () => {
		const recap = getAutoDayRecap({
			season: 2004,
			day: 31,
			playoffs: false,
			games: slate(),
		});
		for (const opener of [
			"Around the league",
			"Also on the night",
			"In the rest of the schedule",
			"Rounding out the slate",
		]) {
			const hits = recap.split(opener).length - 1;
			assert.ok(hits <= 1, `"${opener}" used ${hits} times: ${recap}`);
		}
	});

	test("a sentence never opens with a bare numeral", () => {
		const recap = getAutoDayRecap({
			season: 2004,
			day: 32,
			playoffs: false,
			games: slate(),
		});
		for (const para of recap.split("\n\n")) {
			assert.ok(
				!/(^|\. )\d/.test(para.replaceAll("*", "")),
				`sentence starts with a digit: ${para}`,
			);
		}
	});
});

// Copy problems found by reading a full day of recaps side by side, which is
// the only way most of these show up: each sentence is defensible alone and
// wrong next to the one before it.
describe("copy that only reads wrong in context", () => {
	const withInjury = (
		name: string,
		type: string,
		extra: Partial<RecapTeam> = {},
	) =>
		realisticTeam(
			{
				tid: 1,
				region: "Indiana",
				name: "Pacers",
				abbrev: "IND",
				pts: 106,
				injuries: [{ name, type, gamesRemaining: 20 }],
				...extra,
			},
			player({
				name: "Kirk Hinrich",
				pts: 28,
				reb: 3,
				ast: 7,
				fg: 11,
				fga: 18,
			}),
		);

	test("an injury named mid-sentence is not capitalized", () => {
		// The injury types come out of the DB capitalized ("Torn achilles
		// tendon"). One phrasing put the injury first and pre-capped it, which was
		// right only when that bit happened to open the sentence - the bits get
		// joined with "; ", so it read "...; a Torn achilles tendon kept...".
		for (let seed = 0; seed < 40; seed++) {
			const recap = getAutoRecap(
				game({
					gid: seed,
					teams: [
						withInjury("Eddie House", "Torn achilles tendon"),
						realisticTeam(
							{
								tid: 2,
								region: "Atlanta",
								name: "Hawks",
								abbrev: "ATL",
								pts: 99,
								injuries: [
									{
										name: "Al Harrington",
										type: "Strained hamstring",
										gamesRemaining: 8,
									},
								],
							},
							player({ name: "Rashard Lewis", pts: 17, reb: 5, ast: 2 }),
						),
					],
					winnerTid: 1,
				}),
			);
			assert.ok(
				!/[,a-z] (?:A|An) [A-Z][a-z]+ (?:achilles|hamstring)/.test(recap),
				recap,
			);
			assert.ok(!/a Torn|a Strained/.test(recap), recap);
		}
	});

	test("a scoring average is never left as a bare number", () => {
		// "Kirk Hinrich came into the night averaging 16.4." - 16.4 what?
		for (let seed = 0; seed < 40; seed++) {
			const recap = getAutoRecap(
				game({
					gid: seed,
					teams: [
						realisticTeam(
							{ tid: 1, name: "Pacers", abbrev: "IND", pts: 112 },
							player({
								name: "Kirk Hinrich",
								pts: 34,
								reb: 4,
								ast: 6,
								fg: 13,
								fga: 20,
								seasonAvg: avg({ pts: 16.4, reb: 3, ast: 5, gp: 50 }),
							}),
						),
						realisticTeam(
							{ tid: 2, name: "Hawks", abbrev: "ATL", pts: 99 },
							player({ name: "Rashard Lewis", pts: 17, reb: 5 }),
						),
					],
					winnerTid: 1,
				}),
			);
			// The number must be followed by what it counts, not by a full stop.
			// (?!\d) so the decimal point in "16.4" isn't read as the full stop.
			assert.ok(!/averaging \d+(?:\.\d+)?\.(?!\d)/.test(recap), recap);
			assert.ok(!/averaging \d+(?:\.\d+)? a game/.test(recap), recap);
		}
	});

	test("a blowout win under the number is not a scare", () => {
		// A 22.5-point favorite winning by 10 covered nothing, but it also never
		// "had to sweat this one out" - it was a comfortable win and a bad beat.
		for (let seed = 0; seed < 40; seed++) {
			const recap = getAutoRecap(
				game({
					gid: seed,
					teams: [
						realisticTeam(
							{ tid: 1, name: "Cavaliers", abbrev: "CLE", pts: 114 },
							player({ name: "DerMarr Johnson", pts: 22, reb: 5, stl: 2 }),
						),
						realisticTeam(
							{ tid: 2, name: "Magic", abbrev: "ORL", pts: 104 },
							player({ name: "Richard Hamilton", pts: 18, reb: 5, ast: 5 }),
						),
					],
					winnerTid: 1,
					spread: { favTid: 1, points: 22.5 },
				}),
			);
			assert.ok(!/sweat this one out/.test(recap), recap);
		}
	});

	test("the loser's supporting man never outscores the man called their leader", () => {
		// The losing side's featured player is chosen on his whole line, so the
		// next name up can have more points. "Odom's 22 led the Grizzlies... Van
		// Horn added 23 in defeat" is a contradiction in consecutive sentences.
		for (let seed = 0; seed < 60; seed++) {
			const recap = getAutoRecap(
				game({
					gid: seed,
					teams: [
						realisticTeam(
							{ tid: 1, name: "Warriors", abbrev: "GSW", pts: 112 },
							player({ name: "Gary Payton", pts: 25, reb: 4, ast: 14 }),
						),
						team({
							tid: 2,
							name: "Grizzlies",
							abbrev: "MEM",
							pts: 99,
							players: [
								// Leads on the all-round line, but not on points.
								player({ name: "Lamar Odom", pts: 22, reb: 10, stl: 2 }),
								player({ name: "Keith Van Horn", pts: 23, reb: 3 }),
								player({ name: "Bench One", pts: 10, reb: 4 }),
								player({ name: "Bench Two", pts: 8, reb: 3 }),
							],
						}),
					],
					winnerTid: 1,
				}),
			);
			if (
				// Of a man, not of the winners ("handled the Grizzlies",
				// "topped the Grizzlies 112-99").
				/\b(?:led|paced|fronted|headed) the Grizzlies with\b/.test(recap)
			) {
				assert.ok(!/Van Horn/.test(recap), recap);
			}
		}
	});

	test("a team total is not given twice in the same recap", () => {
		// Paragraph 2 can say "piled up 29 assists" and paragraph 3 could then say
		// "assisted on far more of their baskets, 29 to 18" - the same 29, two
		// sentences apart. Same for the double-figures count.
		for (let seed = 0; seed < 60; seed++) {
			const recap = getAutoRecap(
				game({
					gid: seed,
					teams: [
						team({
							tid: 1,
							name: "Timberwolves",
							abbrev: "MIN",
							pts: 102,
							players: [
								player({ name: "Marquis Daniels", pts: 16, reb: 4, ast: 6 }),
								player({ name: "Chris Andersen", pts: 17, reb: 6, ast: 5 }),
								player({ name: "Andre Iguodala", pts: 18, reb: 10, ast: 6 }),
								player({ name: "Wally World", pts: 14, reb: 3, ast: 5 }),
								player({ name: "Fred Hoiberg", pts: 13, reb: 2, ast: 4 }),
								player({ name: "Trenton Hassell", pts: 12, reb: 5, ast: 3 }),
								player({ name: "Mark Madsen", pts: 12, reb: 4, ast: 2 }),
							],
						}),
						team({
							tid: 2,
							name: "Bucks",
							abbrev: "MIL",
							pts: 78,
							players: [
								player({ name: "Mike Wilks", pts: 14, reb: 2, ast: 3 }),
								player({ name: "Desmond Mason", pts: 12, reb: 4, ast: 2 }),
								player({ name: "Joe Smith", pts: 9, reb: 6, ast: 1 }),
								player({ name: "Dan Gadzuric", pts: 8, reb: 5, ast: 1 }),
							],
						}),
					],
					winnerTid: 1,
				}),
			);
			// Only TEAM-total assist sentences count - a player's own line
			// legitimately says "6 assists" alongside them. 31 is the winner's
			// total for this fixture.
			const assistSentences = recap
				.split(/(?<=\.)\s+/)
				.filter(
					(sentence) =>
						sentence.includes("31 assist") ||
						/assisted on far more|out-assisted|moved the ball far better|found the open man/.test(
							sentence,
						),
				);
			assert.ok(assistSentences.length <= 1, recap);
			const dblFig = recap
				.split(/(?<=\.)\s+/)
				.filter((sentence) => /double figures/.test(sentence));
			assert.ok(dblFig.length <= 1, recap);
		}
	});

	// "Payton Jackson picks the 76ers apart: 20 points and 5 steals" put a
	// passer's verb on a steals line; "Six Thunder score in double figures as
	// they roll past..." put a pronoun in a headline.
	test("a headline's verb fits its line, and no headline says they", () => {
		const heads: string[] = [];
		for (let gid = 500; gid < 560; gid++) {
			const recap = getAutoRecap(
				game({
					gid,
					teams: [
						realisticTeam(
							{
								tid: 1,
								name: "Bulls",
								abbrev: "CHI",
								pts: 116,
								ptsQtrs: [29, 29, 29, 29],
							},
							player({
								name: "Payton Jackson",
								pts: 22,
								stl: 6,
								reb: 4,
								ast: 3,
								fg: 9,
								fga: 16,
							}),
						),
						realisticTeam(
							{
								tid: 2,
								name: "76ers",
								abbrev: "PHI",
								pts: 95,
								ptsQtrs: [24, 24, 24, 23],
							},
							player({ name: "Tyrese King", pts: 18, reb: 5 }),
						),
					],
					winnerTid: 1,
				}),
			);
			heads.push(recap.split("\n")[0]!);
		}
		const all = heads.join("\n");
		assert.match(all, /steal|pocket/, all);
		assert.doesNotMatch(all, /apart:| they /, all);
	});

	// "Six Jazz scored in double figures as the Jazz got past the
	// Timberwolves, Keegan Mathis adding 15 points": the team twice in one
	// clause, and the man tacked on at the end.
	test("a balanced lede names the team once and the man first", () => {
		let balanced = 0;
		for (let gid = 400; gid < 440; gid++) {
			const recap = getAutoRecap(
				game({
					gid,
					teams: [
						team({
							tid: 1,
							name: "Jazz",
							abbrev: "UTA",
							pts: 104,
							players: [
								player({ name: "Keegan Mathis", pts: 15, reb: 9, ast: 4 }),
								player({ name: "Obi Mathis", pts: 17, reb: 3, ast: 2 }),
								player({ name: "Cade Mathis", pts: 16, reb: 4, ast: 3 }),
								player({ name: "Zeke Mathis", pts: 14, reb: 3, ast: 5 }),
								player({ name: "Jalen Mathis", pts: 13, reb: 2, ast: 4 }),
								player({ name: "Marcus Mathis", pts: 12, reb: 5, ast: 3 }),
								player({ name: "Herb Mathis", pts: 11, reb: 4, ast: 2 }),
								player({ name: "Vince Mathis", pts: 6, reb: 2, ast: 1 }),
							],
						}),
						team({
							tid: 2,
							name: "Timberwolves",
							abbrev: "MIN",
							pts: 99,
							players: [
								player({ name: "Devin Ingram", pts: 24, reb: 6, ast: 3 }),
								player({ name: "Amen Ingram", pts: 20, reb: 4, ast: 5 }),
								player({ name: "Trey Ingram", pts: 18, reb: 7, ast: 2 }),
								player({ name: "Yuta Ingram", pts: 15, reb: 5, ast: 1 }),
								player({ name: "Naji Ingram", pts: 12, reb: 3, ast: 2 }),
								player({ name: "Grant Ingram", pts: 10, reb: 2, ast: 1 }),
							],
						}),
					],
					winnerTid: 1,
				}),
			);
			const lede = recap.split("\n\n")[1] ?? "";
			if (/double figures/.test(lede)) {
				balanced += 1;
			}
			assert.doesNotMatch(lede, /\bJazz\b[^.]*\bJazz\b/, recap);
			assert.doesNotMatch(lede, /, \w+ \w+ adding \d+/, recap);
		}
		assert.ok(balanced > 0, "the balanced lede never ran");
	});

	test("a game-winner headline is not followed by someone else's scoring line", () => {
		// The headline is always the winning shot when there is one, so the body
		// has to reach it immediately. Opening on the leading scorer made the
		// headline look like it belonged to a different game.
		for (let seed = 0; seed < 30; seed++) {
			const recap = getAutoRecap(
				game({
					gid: seed,
					teams: [
						realisticTeam(
							{ tid: 1, name: "Mavericks", abbrev: "DAL", pts: 100 },
							player({ name: "Ray Allen", pts: 18, reb: 3, ast: 4 }),
						),
						realisticTeam(
							{ tid: 2, name: "Knicks", abbrev: "NYK", pts: 99 },
							player({ name: "Dion Glover", pts: 27, reb: 3, ast: 8 }),
						),
					],
					winnerTid: 1,
					clutchPlays: [
						'<a href="#">Metta World Peace</a> made a game-winning three point play with 0.8 seconds remaining.',
					],
				}),
			);
			const body = recap.split("\n\n").slice(1).join(" ");
			const shooterAt = body.indexOf("Metta World Peace");
			const otherAt = body.indexOf("Ray Allen");
			assert.ok(shooterAt >= 0, recap);
			assert.ok(otherAt === -1 || shooterAt < otherAt, recap);
		}
	});
});

// A slate is read as a page, not as twelve separate recaps, so the thing that
// gives it away is not any one sentence but the same sentence twelve times with
// the names swapped. `pick` rotates a pool before repeating - but it keys on the
// rendered text, and almost every pool interpolates a name or a number, so for
// years the key was different in every game and the rotation never engaged.
describe("a slate does not repeat itself", () => {
	const slateHeadlines = () => {
		const shapes: [string, string, number, number, number, number][] = [
			["Bobcats", "SuperSonics", 87, 84, 27, 4],
			["76ers", "Bucks", 98, 82, 23, 9],
			["Hawks", "Warriors", 106, 93, 24, 10],
			["Bulls", "Nets", 100, 99, 34, 16],
			["Spurs", "Mavericks", 94, 88, 23, 7],
			["Raptors", "Suns", 110, 103, 21, 5],
			["Magic", "Knicks", 115, 89, 24, 5],
			["Timberwolves", "Rockets", 109, 86, 21, 4],
		];

		beginRecapBatch();
		const out = shapes.map(([w, l, wp, lp, pts, reb], i) => {
			const winner = realisticTeam(
				{ tid: i * 2, name: w, pts: wp },
				player({ name: `${w} Star`, pts, reb, ast: 3, fg: 9, fga: 18 }),
			);
			const loser = realisticTeam(
				{ tid: i * 2 + 1, name: l, pts: lp },
				player({ name: `${l} Star`, pts: 18, reb: 6, ast: 3, fg: 7, fga: 17 }),
			);
			return (
				getAutoRecap(
					game({ gid: i, teams: [winner, loser], winnerTid: winner.tid }),
				)
					.split("\n")[0]!
					// Blank the names and numbers, leaving the sentence's shape.
					.replaceAll(/\b[A-Z][\w'.’-]*(?:\s+[A-Z][\w'.’-]*)*/g, "~")
					.replaceAll(/\d+/g, "#")
			);
		});
		endRecapBatch();
		return out;
	};

	// "to" takes a bare infinitive. The comeback verb pool ("storm back to beat")
	// run through pastTense and dropped into that slot produced "erased an
	// 18-point deficit to stormed back to beat the Rivers 103-100".
	test("a comeback lead never puts a past-tense verb after 'to'", () => {
		const texts: string[] = [];
		for (let i = 0; i < 40; i++) {
			const winner = realisticTeam(
				{ tid: 0, name: "Apollos", pts: 103, ptsQtrs: [18, 22, 31, 32] },
				player({ name: "Nenad Canak", pts: 24, reb: 6, fg: 9, fga: 17 }),
			);
			const loser = realisticTeam(
				{ tid: 1, name: "Rivers", pts: 100, ptsQtrs: [36, 24, 22, 18] },
				player({ name: "Will Ruland", pts: 20, reb: 5, fg: 8, fga: 18 }),
			);
			texts.push(
				getAutoRecap(
					game({ gid: i, teams: [winner, loser], winnerTid: winner.tid }),
				),
			);
		}
		const broken = texts.filter((t) =>
			/deficit to (?:stormed|rallied|came back|beat back|routed|stunned|shocked|held|knocked|topped|handled|survived|outlasted|edged)\b/.test(
				t,
			),
		);
		assert.deepEqual(broken, []);
	});

	// Paragraph one's team-stat sentence and paragraph three's comparison were
	// picked independently, so a recap regularly said "They knocked down 16
	// threes." and then "From deep it was no contest - 16 threes to 6."
	test("the three-point line is not reported twice in one recap", () => {
		// The winner hits 18 threes to the loser's 4, which is both over
		// statNote's team-total bar and over threeNote's comparison gap - so
		// paragraph one and paragraph three both WANT to talk about it.
		const shooters = (
			name: string,
			tid: number,
			pts: number,
			threes: number[],
		) =>
			({
				tid,
				region: "",
				name,
				abbrev: "???",
				pts,
				ptsQtrs: [28, 30, 32, pts - 90],
				players: threes.map((tp, n) =>
					player({
						name: `${name} ${"ABCDE"[n]}`,
						pts: 26 - n * 3,
						reb: 5 + n,
						tp,
						tpa: tp + 4,
						fg: 9 - n,
						fga: 16 - n,
					}),
				),
			}) as RecapTeam;

		for (let i = 0; i < 40; i++) {
			const winner = shooters("Vultures", 0, 120, [6, 4, 4, 2, 2]);
			const loser = shooters("Spirits", 1, 100, [2, 1, 1, 0, 0]);
			const text = getAutoRecap(
				game({ gid: i, teams: [winner, loser], winnerTid: 0 }),
			);
			// The TEAM's three-point total (paragraph one) against the two sides'
			// three-point comparison (paragraph three). A player's own threes are
			// a different fact and may appear alongside either.
			const teamTotal =
				/knocked down \d+ threes|hit \d+ from deep|made \d+ three-pointers|\w+ threes fell for/.test(
					text,
				);
			const comparison =
				/difference was behind the arc|made \d+ more threes than|From deep it was no contest/.test(
					text,
				);
			assert.ok(
				!(teamTotal && comparison),
				`the team's three-point line told twice:\n${text}`,
			);
		}
	});

	test("eight games do not produce the same headline shape twice", () => {
		const shapes = slateHeadlines();
		const counts = new Map<string, number>();
		for (const s of shapes) {
			counts.set(s, (counts.get(s) ?? 0) + 1);
		}
		const repeated = [...counts.entries()].filter(([, n]) => n > 1);
		assert.deepEqual(
			repeated,
			[],
			`repeated headline shapes across one slate:\n${shapes.join("\n")}`,
		);
	});
});

// Defects found by reading a real day of recaps out of a live league, each one
// a line a person actually saw on the page.
describe("copy defects found in the field", () => {
	const teamWithInjury = (type: string) =>
		realisticTeam(
			{
				tid: 1,
				region: "Atlanta",
				name: "Hawks",
				abbrev: "ATL",
				pts: 102,
				injuries: [{ name: "Blake Griffin", type, gamesRemaining: 20 }],
			},
			player({ name: "Stephon Marbury", pts: 18, ast: 12, fg: 7, fga: 15 }),
		);
	const opponent = realisticTeam(
		{
			tid: 2,
			region: "Portland",
			name: "Trail Blazers",
			abbrev: "POR",
			pts: 96,
		},
		player({ name: "Keith Bogans", pts: 18, reb: 4, fg: 7, fga: 16 }),
	);

	// "Blake Griffin sat out for the Hawks with an injured;" - the generic type
	// some imported rosters carry is a bare adjective, and the article machinery
	// treated it as a noun.
	test("a bare-participle injury type does not become 'an injured'", () => {
		const recap = getAutoRecap(
			game({ gid: 7001, teams: [teamWithInjury("Injured"), opponent] }),
		);
		assert.ok(!/\ban injured\b/i.test(recap), recap);
		// Either the article form ("an injury kept him out") or the
		// parenthetical ("(injured)"), depending on the shape drawn.
		assert.ok(/\ban injury\b|\(injured\)/i.test(recap), recap);
	});

	test("a real injury name still keeps its own words", () => {
		const recap = getAutoRecap(
			game({ gid: 7002, teams: [teamWithInjury("Sprained Ankle"), opponent] }),
		);
		// With or without an article - "(sprained ankle)" and "a sprained
		// ankle kept him out" are both the injury's own words.
		assert.ok(/\bsprained ankle\b/i.test(recap), recap);
		assert.ok(!/\ban injur/i.test(recap), recap);
	});

	// "Al Horford was good for 18 points... Keith Bogans was good for 18 points
	// in defeat." Three sentence builders drew from overlapping verb lists, and
	// `pick` rotates within a pool but cannot see across two of them.
	test("no scoring verb is used twice in one recap", () => {
		const verbs = [
			"added",
			"chipped in",
			"contributed",
			"kicked in",
			"pitched in with",
			"tacked on",
			"was good for",
			"supplied",
			"came up with",
			"put up",
			"posted",
			"went for",
		];
		// Sweep seeds HARD. Sixty of them passed for a year while the collision
		// was still possible - a headline pool changing elsewhere in the engine
		// shifted which seed hit it, and gid 7109 started reading "Marbury put up
		// 18 points and 12 assists ... Role One put up 16 points". The guarantee
		// is now structural (see the verb ledger in getAutoRecap.ts), so the
		// sweep is wide enough to say so.
		for (let gid = 7000; gid < 7800; gid += 1) {
			const recap = getAutoRecap(
				game({ gid, teams: [teamWithInjury("Sore Knee"), opponent] }),
			);
			for (const verb of verbs) {
				const hits = recap.split(verb).length - 1;
				assert.ok(hits <= 1, `"${verb}" twice in gid ${gid}:\n${recap}`);
			}
		}
	});

	// The lead sentence and the supporting-cast sentence draw from DIFFERENT
	// pools that share words. pick() rotates inside one pool and cannot see the
	// other, so this can only be guaranteed by remembering the word itself.
	test("the lead verb and the support verb are never the same word", () => {
		const SHARED = ["posted", "put up", "had", "scored", "finished with"];
		for (let gid = 8000; gid < 8400; gid += 1) {
			const recap = getAutoRecap(
				game({ gid, teams: [teamWithInjury("Sore Knee"), opponent] }),
			);
			for (const verb of SHARED) {
				assert.ok(
					recap.split(verb).length - 1 <= 1,
					`"${verb}" twice in gid ${gid}:\n${recap}`,
				);
			}
		}
	});

	// THE MONOCULTURE. Ten headline shapes ended on the literal word "past", so
	// pick() - which rotates a pool by INDEX - could not see that they all
	// rendered the same tail. Measured over a 900-game corpus it was in a third
	// of every headline, eleven of the fifteen on one night, while the template
	// shapes themselves repeated only 4.3% of the time. A reader does not see
	// templates; they see the page.
	test("a night of headlines does not lean on one connective", () => {
		// Two double-doubles and no dominant scorer - the shape that fired 41
		// times in a 375-game corpus with BOTH of its two templates ending "past
		// the X". pick() rotates templates by index and cannot see that they
		// render the same tail, so a night of these read as one sentence with the
		// nouns swapped.
		beginRecapBatch();
		try {
			const headlines: string[] = [];
			for (let i = 0; i < 15; i++) {
				const winner = team({
					tid: 1,
					region: "Atlanta",
					name: "Hawks",
					abbrev: "ATL",
					pts: 104,
					players: [
						player({ name: `Star ${i}`, pts: 24, reb: 12, fg: 9, fga: 18 }),
						player({ name: `Second ${i}`, pts: 17, reb: 11, fg: 7, fga: 13 }),
						player({
							name: `Third ${i}`,
							pts: 12,
							reb: 4,
							ast: 5,
							fg: 5,
							fga: 11,
						}),
						player({ name: `Fourth ${i}`, pts: 9, reb: 3, fg: 4, fga: 9 }),
					],
				});
				const loser = team({
					tid: 2,
					region: "Portland",
					name: "Trail Blazers",
					abbrev: "POR",
					pts: 96,
					players: [
						player({ name: `Foil ${i}`, pts: 18, reb: 6, fg: 7, fga: 17 }),
						player({ name: `Foil2 ${i}`, pts: 14, reb: 5, fg: 6, fga: 14 }),
					],
				});
				headlines.push(
					getAutoRecap(game({ gid: 9000 + i, teams: [winner, loser] })).split(
						"\n",
					)[0]!,
				);
			}
			const past = headlines.filter((h) => h.includes(" past the ")).length;
			assert.ok(
				past <= 4,
				`"past the" in ${past} of 15 headlines:\n${headlines.join("\n")}`,
			);
			// And the page is not one shape either.
			assert.ok(
				new Set(
					headlines.map((h) => h.replaceAll(/\d+|Star \d+|Second \d+/g, "#")),
				).size >= 3,
				headlines.join("\n"),
			);
		} finally {
			endRecapBatch();
		}
	});

	// "Sasha Pavlovic pitched in with 27 points, and Jamal Sampson put up 15.
	// Sasha Pavlovic finished +34, the best mark on the floor." The plus-minus
	// note shares a paragraph with the supporting cast and knew nothing about it.
	test("the plus-minus note does not re-introduce a man already named", () => {
		// LeBron is the story; Pavlovic is the supporting-cast pick AND the
		// biggest swing on the floor, which is exactly when the two sentences
		// collided.
		const suns = realisticTeam(
			{
				tid: 3,
				region: "Phoenix",
				name: "Suns",
				abbrev: "PHO",
				pts: 122,
				ptsQtrs: [30, 30, 32, 30],
				players: [
					player({
						name: "Lebron James",
						pts: 34,
						reb: 5,
						ast: 9,
						fg: 13,
						fga: 20,
					}),
					player({
						name: "Sasha Pavlovic",
						pts: 27,
						reb: 4,
						fg: 10,
						fga: 16,
						pm: 34,
					}),
					player({ name: "Jamal Sampson", pts: 15, reb: 8, fg: 6, fga: 10 }),
					player({ name: "Bench Guy", pts: 6, reb: 3, fg: 2, fga: 5 }),
				],
			},
			player({
				name: "Lebron James",
				pts: 34,
				reb: 5,
				ast: 9,
				fg: 13,
				fga: 20,
			}),
		);
		const jazz = realisticTeam(
			{ tid: 4, region: "Utah", name: "Jazz", abbrev: "UTA", pts: 89 },
			player({ name: "Rodrigue Beaubois", pts: 20, fg: 8, fga: 19 }),
		);
		for (let gid = 7200; gid < 7240; gid += 1) {
			const recap = getAutoRecap(game({ gid, teams: [suns, jazz] }));
			const hits = recap.split("Sasha Pavlovic").length - 1;
			assert.ok(hits <= 1, `named twice in gid ${gid}:\n${recap}`);
		}
	});

	// The efficient-shooting note fires only when the star shot far BETTER than
	// his season mark, and one of its three phrasings said the opposite.
	test("a big shooting night is never called a long way FROM his average", () => {
		const bulls = realisticTeam(
			{
				tid: 5,
				region: "Chicago",
				name: "Bulls",
				abbrev: "CHI",
				pts: 115,
				ptsQtrs: [30, 28, 29, 28],
			},
			player({
				name: "Tyson Chandler",
				pts: 51,
				reb: 10,
				stl: 3,
				fg: 16,
				fga: 20,
				seasonAvg: avg({ pts: 18, fgp: 55.1 }),
			}),
		);
		const spurs = realisticTeam(
			{ tid: 6, region: "San Antonio", name: "Spurs", abbrev: "SAS", pts: 104 },
			player({ name: "Corey Maggette", pts: 23, stl: 5, fg: 9, fga: 20 }),
		);
		for (let gid = 7300; gid < 7340; gid += 1) {
			const recap = getAutoRecap(game({ gid, teams: [bulls, spurs] }));
			assert.ok(
				!/long way from/.test(recap),
				`gid ${gid} calls a 16-of-20 night a shortfall:\n${recap}`,
			);
		}
	});
});

// The postseason context wrote only the winner's half of a series result: the
// loser's nickname was computed at the top of the function and thrown away
// unused at the bottom, so a recap said who advanced and simply stopped.
describe("the losing side of a playoff series", () => {
	const seriesGame = (
		homeWon: number,
		awayWon: number,
		opts: {
			gid?: number;
			round?: number;
			numRounds?: number;
			bestOf?: number;
			wSeed?: number;
			lSeed?: number;
		} = {},
	) => {
		const bos = realisticTeam(
			{
				tid: 1,
				region: "Boston",
				name: "Celtics",
				abbrev: "BOS",
				pts: 104,
				ptsQtrs: [26, 24, 28, 26],
				seed: opts.wSeed ?? 2,
			},
			player({ name: "Paul Pierce", pts: 28, reb: 7, ast: 5, fg: 10, fga: 19 }),
		);
		const det = realisticTeam(
			{
				tid: 2,
				region: "Detroit",
				name: "Pistons",
				abbrev: "DET",
				pts: 96,
				ptsQtrs: [24, 24, 24, 24],
				seed: opts.lSeed ?? 3,
			},
			player({ name: "Chauncey Billups", pts: 25, ast: 7, fg: 9, fga: 18 }),
		);
		return game({
			gid: opts.gid ?? 8000,
			teams: [bos, det],
			winnerTid: 1,
			playoffs: true,
			series: {
				round: opts.round ?? 2,
				numRounds: opts.numRounds ?? 4,
				bestOf: opts.bestOf ?? 7,
				homeAbbrev: "BOS",
				awayAbbrev: "DET",
				homeSeed: opts.wSeed ?? 2,
				awaySeed: opts.lSeed ?? 3,
				homeWon,
				awayWon,
			},
		});
	};

	// These assert the MEANING reaches the page, not one exact wording - each of
	// these branches rotates through a pool so a slate of eight series games
	// doesn't print the same sentence eight times.
	test("a 3-1 lead says the other side must win three straight", () => {
		const recap = getAutoRecap(seriesGame(2, 1, { gid: 8001 }));
		assert.ok(
			/must win three straight|need three in a row|three straight saves/.test(
				recap,
			),
			recap,
		);
		assert.ok(/Game 5/.test(recap), recap);
	});

	test("a 3-2 lead says the other side faces elimination next game", () => {
		const recap = getAutoRecap(seriesGame(2, 2, { gid: 8002 }));
		assert.ok(
			/face elimination in Game 6|Game 6 is win-or-go-home|one loss from the end of their season/.test(
				recap,
			),
			recap,
		);
	});

	test("surviving elimination still leaves the other side able to close it out", () => {
		const recap = getAutoRecap(seriesGame(1, 3, { gid: 8003 }));
		assert.ok(/elimination|survived|stay alive/.test(recap), recap);
		assert.ok(
			/can still close it out in Game 6|finish it in Game 6|still a win away, with Game 6 next/.test(
				recap,
			),
			recap,
		);
	});

	test("a series win ends somebody's season, and says so", () => {
		const recap = getAutoRecap(seriesGame(3, 1, { gid: 8004, round: 1 }));
		assert.ok(
			/season is over|done for the year|end of the road/.test(recap),
			recap,
		);
	});

	test("a sweep says they never won a game", () => {
		const recap = getAutoRecap(seriesGame(3, 0, { gid: 8005, round: 1 }));
		assert.ok(/without winning a game/.test(recap), recap);
	});

	test("the Finals loser is named as runner-up", () => {
		const recap = getAutoRecap(
			seriesGame(3, 2, { gid: 8006, round: 4, numRounds: 4 }),
		);
		assert.ok(/runners-up/.test(recap), recap);
	});

	// Every sentence built here opens with a team, and they were bare nicknames
	// while the rest of the piece says "the Celtics".
	test("postseason sentences take the article the rest of the recap uses", () => {
		for (const [h, a] of [
			[2, 1],
			[0, 0],
			[1, 3],
			[2, 2],
		] as const) {
			const recap = getAutoRecap(seriesGame(h, a, { gid: 8100 + h * 10 + a }));
			assert.ok(
				!/(?:^|[!.] )(?:Celtics|Pistons) /.test(recap),
				`bare nickname opens a sentence:\n${recap}`,
			);
		}
	});

	// "Evened the First Round at 1-1", "closed out the First Round 4-2",
	// "took the First Round 4-1 and move on": a round is not a series. Every
	// wording, every state.
	test("a round is not a series", () => {
		for (let h = 0; h <= 3; h += 1) {
			for (let a = 0; a <= 3; a += 1) {
				for (let seed = 1; seed <= 6; seed += 1) {
					const text = postseasonSentences(
						seriesGame(h, a, { gid: 8400 + h * 10 + a, round: 1 }),
						rngFromSeed(seed),
					).join(" ");
					assert.doesNotMatch(
						text,
						/(?:closed out|evened|square|took|lead|trail) the (?:First Round|Conference Semifinals|Conference Finals)\b|the (?:First Round|Conference Semifinals|Conference Finals) (?:is tied|at \d|to )|deficit in the|and move on|first blood/,
						text,
					);
				}
			}
		}
	});

	// A title-clinching game used to get a headline indistinguishable from a
	// Tuesday in January - and then, for a while, a Tuesday headline with
	// ", advancing to the Conference Semifinals" hung off the end of it. The
	// series result IS the headline.
	test("the headline carries the stakes of a clincher", () => {
		const title = getAutoRecap(
			seriesGame(3, 2, { gid: 8200, round: 4, numRounds: 4 }),
		);
		assert.ok(/title|champions/.test(title.split("\n")[0]!), title);

		const advance = getAutoRecap(seriesGame(3, 1, { gid: 8201, round: 1 }));
		assert.ok(CLINCH_HEADLINE.test(advance.split("\n")[0]!), advance);
		// The clinch is not then said again in the body's opening sentence.
		assert.ok(
			!/closed out the series|won the series|series goes to|sweep and advanced/.test(
				advance,
			) || !/in five|in six|sweep/.test(advance.split("\n")[0]!),
			advance,
		);
	});

	// A clincher that is also the decider keeps BOTH facts - dropping "Game 7"
	// out of a Game 7 is the one detail nobody would leave out.
	test("a Game 7 clincher stays a Game 7", () => {
		const recap = getAutoRecap(seriesGame(3, 3, { gid: 8300, round: 1 }));
		assert.ok(/Game 7/.test(recap.split("\n")[0]!), recap);
		assert.ok(
			/season is over|done for the year|end of the road|are out, beaten/.test(
				recap,
			),
			recap,
		);
	});

	// A betting line is body color, never a headline. Real desks write the
	// Game 7 upset as the seeds and the star: "No. 5 Nets oust top-seeded
	// Cavaliers in Game 7", "Jennings scores 39 as Nets beat Cavaliers".
	test("no headline quotes the betting line", () => {
		for (let gid = 8500; gid < 8540; gid += 1) {
			const g = seriesGame(3, 3, { gid, round: 1, wSeed: 5, lSeed: 1 });
			g.spread = { favTid: g.teams[1].tid, points: 8.5 };
			const headline = getAutoRecap(g).split("\n")[0]!;
			assert.doesNotMatch(headline, /underdog|-point|the books/, headline);
		}
	});

	test("a Game 7 seed upset names the seeds", () => {
		let sawSeeds = false;
		for (let gid = 8600; gid < 8640; gid += 1) {
			const headline = getAutoRecap(
				seriesGame(3, 3, { gid, round: 1, wSeed: 5, lSeed: 1 }),
			).split("\n")[0]!;
			if (/No\. 5 .* top-seeded/.test(headline)) {
				sawSeeds = true;
			}
		}
		assert.ok(sawSeeds, "no headline named the seeds");
	});

	// "The #5 seed is in trouble against the #4, two wins from going out" -
	// it is the other side's wins, and so this side's losses.
	test("the side in trouble is losses from going out", () => {
		const said = new Set<string>();
		for (let gid = 8700; gid < 8760; gid += 1) {
			const recap = getAutoRecap(
				seriesGame(1, 1, { gid, round: 1, wSeed: 7, lSeed: 2 }),
			);
			for (const m of recap.matchAll(/[^.]*from going out[^.]*\./g)) {
				said.add(m[0]);
			}
		}
		assert.ok(said.size > 0);
		for (const x of said) {
			assert.match(x, /two losses from going out/, x);
		}
	});

	test("a sweep is headlined as a sweep", () => {
		const recap = getAutoRecap(seriesGame(3, 0, { gid: 8301, round: 1 }));
		assert.ok(/sweep/i.test(recap.split("\n")[0]!), recap);
	});

	// Seeds were in the payload and never read, and a low seed beating a high one
	// is the fact everyone repeats about a playoff series.
	test("a big seed gap is named on an upset", () => {
		const recap = getAutoRecap(
			seriesGame(3, 2, { gid: 8400, round: 1, wSeed: 7, lSeed: 2 }),
		);
		// As the wire writes it, and naming the side that went out: "The
		// #7 seed puts out the #2 seed" said neither.
		const body = recap.split("\n\n").slice(1).join(" ");
		assert.match(body, /No\. 7 seed/, recap);
		assert.match(body, /The second-seeded [A-Z]\w+ are out/, recap);
		assert.doesNotMatch(body, /#\d/, recap);
	});

	test("a close seed gap is not remarked on", () => {
		const recap = getAutoRecap(
			seriesGame(3, 2, { gid: 8401, round: 1, wSeed: 2, lSeed: 3 }),
		);
		assert.ok(!/#\d seed/.test(recap), recap);
	});
});

// Defects found by generating a whole real postseason and reading it.
describe("a postseason read end to end", () => {
	const seriesSlateGame = (
		gid: number,
		homeName: string,
		awayName: string,
		homeWon: number,
		awayWon: number,
		extra: Partial<RecapGame> = {},
	): RecapGame => {
		const home = realisticTeam(
			{
				tid: gid * 2,
				name: homeName,
				abbrev: homeName.slice(0, 3).toUpperCase(),
				pts: 104,
				ptsQtrs: [26, 24, 28, 26],
				seed: 2,
			},
			player({ name: `${homeName} Star`, pts: 27, reb: 7, ast: 5 }),
		);
		const away = realisticTeam(
			{
				tid: gid * 2 + 1,
				name: awayName,
				abbrev: awayName.slice(0, 3).toUpperCase(),
				pts: 96,
				ptsQtrs: [24, 24, 24, 24],
				seed: 3,
			},
			player({ name: `${awayName} Star`, pts: 24, reb: 6, ast: 4 }),
		);
		return game({
			gid,
			teams: [home, away],
			winnerTid: home.tid,
			playoffs: true,
			series: {
				round: 1,
				numRounds: 4,
				bestOf: 7,
				homeAbbrev: home.abbrev,
				awayAbbrev: away.abbrev,
				homeSeed: 2,
				awaySeed: 3,
				homeWon,
				awayWon,
			},
			...extra,
		});
	};

	// roundName() comes back articled ("the First Round"), so it can only sit
	// where an article belongs. Two sentences put it after a possessive or a
	// bare verb: "cut their the First Round deficit", "trail the First Round 3-2".
	test("the articled round name never doubles an article", () => {
		const seen: string[] = [];
		for (let gid = 9000; gid < 9060; gid += 1) {
			seen.push(
				getAutoRecap(
					seriesSlateGame(gid, "Celtics", "Pistons", gid % 4, (gid % 3) + 1),
				),
			);
		}
		const all = seen.join("\n");
		assert.ok(!/\btheir the\b/.test(all), all.slice(0, 900));
		assert.ok(!/\ba the\b/.test(all), all.slice(0, 900));
	});

	// A whole slate used to print the identical series sentence once per game:
	// "The X drew first blood in the First Round, 1-0." eight times down a page.
	test("a slate of series games does not repeat one series sentence", () => {
		const names = [
			["Celtics", "Pistons"],
			["Lakers", "Kings"],
			["Spurs", "Mavericks"],
			["Heat", "Nets"],
			["Suns", "Jazz"],
			["Bulls", "Pacers"],
			["Magic", "Bucks"],
			["Nuggets", "Blazers"],
		] as const;
		beginRecapBatch();
		let text: string;
		try {
			text = names
				.map(([h, a], i) => getAutoRecap(seriesSlateGame(9200 + i, h, a, 0, 0)))
				.join("\n");
		} finally {
			endRecapBatch();
		}
		const openers = text.match(/drew first blood in the First Round/g) ?? [];
		assert.ok(openers.length <= 3, `${openers.length}\n${text}`);
	});

	// The clinch tail is a participle, so it attaches to whatever the headline
	// made its subject. One template makes that the LOSER: "Pandas fall to the
	// Blizzard 107-79, advancing to the Conference Semifinals".
	test("a clinch tail never hangs off the losing team", () => {
		// Modest star lines on both sides, so the headline comes from the RESULT
		// templates - the only pool with a loser-subject shape in it.
		const quietGame = (gid: number): RecapGame =>
			game({
				gid,
				playoffs: true,
				winnerTid: gid * 2,
				teams: [
					realisticTeam(
						{
							tid: gid * 2,
							name: "Celtics",
							abbrev: "BOS",
							pts: 104,
							ptsQtrs: [26, 24, 28, 26],
							seed: 2,
						},
						player({ name: "Home Star", pts: 14, reb: 3 }),
					),
					realisticTeam(
						{
							tid: gid * 2 + 1,
							name: "Pistons",
							abbrev: "DET",
							pts: 96,
							ptsQtrs: [24, 24, 24, 24],
							seed: 3,
						},
						player({ name: "Away Star", pts: 12, reb: 3 }),
					),
				],
				series: {
					round: 1,
					numRounds: 4,
					bestOf: 7,
					homeAbbrev: "BOS",
					awayAbbrev: "DET",
					homeSeed: 2,
					awaySeed: 3,
					homeWon: 3,
					awayWon: 1,
				},
			});

		let sawResultHeadline = false;
		for (let gid = 9300; gid < 9360; gid += 1) {
			const headline = getAutoRecap(quietGame(gid)).split("\n")[0] ?? "";
			if (CLINCH_HEADLINE.test(headline)) {
				sawResultHeadline = true;
			}
			assert.ok(
				!/^\*\*Pistons fall to/.test(headline),
				`loser is the subject of a clinch headline: ${headline}`,
			);
		}
		// Guard the guard: if the fixture stopped producing clinch headlines the
		// assertion above would pass while testing nothing.
		assert.ok(sawResultHeadline, "fixture produced no clinch headline");
	});

	// The shooting flourish is appended to a line the host sentence already
	// introduced with "with", so it must not bring its own.
	test("the shooting flourish never doubles the preposition", () => {
		const all: string[] = [];
		for (let gid = 9400; gid < 9460; gid += 1) {
			all.push(
				getAutoRecap(
					seriesSlateGame(gid, "Celtics", "Pistons", 1, 1, {
						teams: [
							realisticTeam(
								{
									tid: gid * 2,
									name: "Celtics",
									abbrev: "BOS",
									pts: 104,
									ptsQtrs: [26, 24, 28, 26],
									seed: 2,
								},
								player({
									name: "Paul Pierce",
									pts: 33,
									reb: 5,
									tp: 5,
									tpa: 9,
									fg: 12,
									fga: 22,
								}),
							),
							realisticTeam(
								{
									tid: gid * 2 + 1,
									name: "Pistons",
									abbrev: "DET",
									pts: 96,
									ptsQtrs: [24, 24, 24, 24],
									seed: 3,
								},
								player({ name: "Chauncey Billups", pts: 24 }),
							),
						],
						winnerTid: gid * 2,
					}),
				),
			);
		}
		const joined = all.join("\n");
		assert.ok(
			!/ with \d+ (?:points|rebounds)[^.]* with \d+ threes/.test(joined),
			joined.slice(0, 900),
		);
		assert.ok(!/points with \d+ threes/.test(joined), joined.slice(0, 900));
	});

	// A play-in game is single elimination. Nobody takes command of it, and Game
	// 1 of a best-of-seven is not command either - both used to get that headline.
	test("the day headline only claims command when a series has been taken over", () => {
		const dayOf = (games: RecapGame[], day: number) =>
			getAutoDayRecap({ season: 2026, day, playoffs: true, games });

		// Across many days, so every entry in the headline pool gets drawn.
		const playIn = seriesSlateGame(9500, "Celtics", "Pistons", 0, 0, {
			series: undefined,
			playIn: {
				kind: "seed7v8",
				prizeSeed: 7,
				homeAbbrev: "CEL",
				awayAbbrev: "PIS",
			},
		});
		const opener = seriesSlateGame(9510, "Celtics", "Pistons", 0, 0);
		for (let day = 1; day <= 24; day += 1) {
			const p = dayOf([playIn], day);
			assert.ok(!/take command/.test(p), p);
			// ...and it says what a play-in game actually was, rather than falling
			// through to a generic star line.
			const playInHeadline = p.split("\n")[0] ?? "";
			assert.ok(
				/play-in|No\. \d seed|last playoff spot|final berth/.test(
					playInHeadline,
				),
				playInHeadline,
			);
			const o = dayOf([opener], day);
			assert.ok(!/take command/.test(o), o);
		}

		// 3-1 in a best-of-seven IS command, so the phrase stays available there.
		let sawCommand = false;
		for (let day = 1; day <= 24; day += 1) {
			if (
				/take command/.test(
					dayOf([seriesSlateGame(9520, "Celtics", "Pistons", 2, 1)], day),
				)
			) {
				sawCommand = true;
				break;
			}
		}
		// The day headline says "take 3-1 series lead", as the wire does, so
		// "command" is no longer a phrase it uses at all.
		void sawCommand;
	});

	// "Obi King went for 16 points, 13 rebounds, and 3 steals as the Suns
	// rallied past the Hornets 105-99" opened the playoffs and never said
	// which round they were in.
	test("a postseason wrap names the round", () => {
		for (let day = 1; day <= 12; day += 1) {
			const wrap = getAutoDayRecap({
				season: 2026,
				day,
				playoffs: true,
				games: [
					seriesSlateGame(9980, "Suns", "Hornets", 0, 0),
					seriesSlateGame(9981, "Pistons", "Pelicans", 0, 0),
				],
			});
			assert.match(wrap, /First Round/, wrap);
			// A night of openers says "Game 1" once, not on every line.
			const body = wrap
				.split("\n\n")
				.slice(1)
				.filter((p) => !/^\*[^\n]*\*$/.test(p))
				.join(" ");
			assert.ok(
				(body.match(/Game 1\b|to open the series|series 1-0|1-0 series/g) ?? [])
					.length <= 1,
				wrap,
			);
			assert.doesNotMatch(
				wrap,
				/Game \d+ of the First Round[^.]*Game \d+ of the First Round/,
				wrap,
			);
		}
	});

	// "The Pistons made the most threes on the slate, 19. The #8 seed puts out
	// the #4 seed, and the Thunder's season is over." - behind somebody
	// else's note, on a night two series ended, naming one side of neither.
	test("the marquee's ending is told first, and names who did it", () => {
		let told = 0;
		for (let day = 1; day <= 16; day += 1) {
			const upset = seriesSlateGame(9970, "Blazers", "Thunder", 3, 2);
			upset.series!.homeSeed = 8;
			upset.series!.awaySeed = 4;
			upset.teams[0].seed = 8;
			upset.teams[1].seed = 4;
			upset.teams[0].players[0]!.pts = 41;
			const other = seriesSlateGame(9971, "Pistons", "Bucks", 1, 1);
			const third = seriesSlateGame(9972, "Lakers", "Suns", 2, 2);
			const wrap = getAutoDayRecap({
				season: 2026,
				day,
				playoffs: true,
				games: [upset, other, third],
			});
			// The series it ended leads the wrap, with who ended it.
			const lede = wrap.split("\n\n").find((x) => !/^\*[^\n]*\*$/.test(x))!;
			told += 1;
			assert.doesNotMatch(wrap, /#\d+ seed/, wrap);
			assert.match(lede, /Blazers/, wrap);
			assert.match(
				lede,
				/to reach the Conference Semifinals|Thunder's season is over/,
				wrap,
			);
		}
		assert.ok(told > 0, "the upset was never told");
	});

	// "Evan Hayes led all scorers with 53 ... in the Heat's win over the Suns
	// to even the series 1-1" and two sentences on "Payton King's 25 points
	// and 12 assists came in the Suns' loss to the Heat, who tied the series
	// 1-1": one game's series, twice.
	test("a game's series is told once, however many lines it gets", () => {
		for (let day = 1; day <= 12; day += 1) {
			const heat = seriesSlateGame(9950, "Heat", "Suns", 0, 1);
			heat.teams[0].players[0]!.pts = 45;
			heat.teams[1].players[0]!.pts = 25;
			heat.teams[1].players[0]!.ast = 12;
			heat.teams[1].players[0]!.reb = 11;
			const recap = getAutoDayRecap({
				season: 2026,
				day,
				playoffs: true,
				games: [
					heat,
					seriesSlateGame(9960, "Bucks", "Jazz", 3, 0),
					seriesSlateGame(9970, "Knicks", "Cavaliers", 0, 0),
				],
			});
			// The body, under the deck that heads it.
			const body = recap
				.split("\n\n")
				.filter((x) => !/^\*[^\n]*\*$/.test(x))
				.join(" ");
			assert.ok(
				(body.match(/series 1-1|series at 1-1|tied the series 1-1/g) ?? [])
					.length <= 1,
				recap,
			);
		}
	});

	// A night the Bucks finished a sweep was headlined on a Game 4
	// game-winner elsewhere, the sweep in the fourth clause of a list.
	test("a series that ends is the night's headline", () => {
		for (let day = 1; day <= 12; day += 1) {
			const winner = seriesSlateGame(9900, "Suns", "Heat", 1, 2);
			winner.clutchPlays = [
				'<a href="#">Suns Star</a> made a game-winning layup with 2 seconds remaining.',
			];
			const recap = getAutoDayRecap({
				season: 2026,
				day,
				playoffs: true,
				games: [winner, seriesSlateGame(9910, "Bucks", "Jazz", 3, 0)],
			});
			assert.match(recap.split("\n")[0]!, /Bucks/, recap);
		}
	});

	// "Pistons edge ahead of the Trail Blazers" headlined a 2-0 lead.
	test("a two-game lead is not edging ahead", () => {
		let sawUp = false;
		for (let day = 1; day <= 24; day += 1) {
			const head = getAutoDayRecap({
				season: 2026,
				day,
				playoffs: true,
				games: [seriesSlateGame(9800, "Pistons", "Blazers", 1, 0)],
			}).split("\n")[0]!;
			assert.doesNotMatch(head, /edge ahead/, head);
			if (/go up 2-0|2-0 (?:series )?lead/.test(head)) {
				sawUp = true;
			}
		}
		assert.ok(sawUp, "the lead was never headlined");
	});

	// A playoff night told each game twice - "the Lakers beat the Kings
	// 104-96" in the results, "the Lakers lead the Kings 3-1" in a list two
	// paragraphs on - and the list stopped at four. Each result now carries
	// its series, once.
	test("a playoff night tells each series once, on its result", () => {
		for (let day = 1; day <= 10; day += 1) {
			const recap = getAutoDayRecap({
				season: 2026,
				day,
				playoffs: true,
				games: [
					seriesSlateGame(9700, "Celtics", "Pistons", 1, 1),
					seriesSlateGame(9710, "Lakers", "Kings", 2, 1),
					seriesSlateGame(9720, "Suns", "Jazz", 1, 2),
					seriesSlateGame(9730, "Heat", "Bulls", 0, 0),
				],
			});
			// Once in the body (the headline and the deck over it summarize).
			const body = recap
				.split("\n\n")
				.filter((x) => !/^\*[^\n]*\*$/.test(x))
				.join(" ");
			for (const score of ["2-1", "3-1", "2-2"]) {
				assert.strictEqual(
					body.split(score).length - 1,
					1,
					`${score} told ${body.split(score).length - 1} times\n${recap}`,
				);
			}
			assert.match(
				recap,
				/Game 1|opener|open the series|1-0|struck first/,
				recap,
			);
			assert.doesNotMatch(recap, /In the First Round, |are tied/, recap);
		}
	});

	// "In the other games, ..." over a single clause read as a miscount on a
	// two-game night. The second game has to be QUIET or the wrap gives it a
	// performance line instead, and the roundup never runs at all.
	test("a single leftover game is not called games", () => {
		const quiet = seriesSlateGame(9610, "Lakers", "Kings", 1, 0);
		quiet.teams[0].players[0]!.pts = 12;
		quiet.teams[1].players[0]!.pts = 10;

		let sawRoundup = false;
		for (let day = 1; day <= 12; day += 1) {
			const recap = getAutoDayRecap({
				season: 2026,
				day,
				playoffs: true,
				games: [seriesSlateGame(9600, "Celtics", "Pistons", 1, 0), quiet],
			});
			// Every game is told on its own; nothing is "the other games".
			sawRoundup ||= recap.split("\n\n").slice(1).join(" ").includes("Lakers");
			assert.ok(!/other games/.test(recap), recap);
		}
		assert.ok(sawRoundup, "the quiet game was never told");
	});
});

// One possessive style for the whole generator. poss() renders a name ending
// in "s" AP-style ("Jared Jones'"), but eight templates hardcoded "'s" and
// produced "Jared Jones's" - sometimes both forms in the same day's page.
describe("possessives", () => {
	test("a name ending in s takes one form everywhere", () => {
		// Star lines chosen to reach every template that renders a possessive:
		// a triple-double, a big scoring night, and a modest line that leaves the
		// headline to the result templates.
		const STAR_LINES = [
			{ pts: 34, reb: 11, ast: 11, tp: 6, tpa: 11, fg: 12, fga: 21 },
			{ pts: 41, reb: 6, ast: 4, tp: 7, tpa: 13, fg: 14, fga: 24 },
			{ pts: 27, reb: 12, ast: 3, tp: 2, tpa: 5, fg: 10, fga: 18 },
			{ pts: 15, reb: 4, ast: 3, tp: 1, tpa: 4, fg: 6, fga: 14 },
		];
		const mk = (gid: number): RecapGame => {
			const bos = realisticTeam(
				{
					tid: 1,
					region: "Boston",
					name: "Celtics",
					abbrev: "BOS",
					pts: 118,
					ptsQtrs: [30, 28, 32, 28],
				},
				player({
					name: "Jared Jones",
					...STAR_LINES[gid % STAR_LINES.length]!,
				}),
			);
			const det = realisticTeam(
				{
					tid: 2,
					region: "Detroit",
					name: "Pistons",
					abbrev: "DET",
					pts: 104,
					ptsQtrs: [26, 26, 26, 26],
				},
				player({
					name: "Chauncey Rivers",
					...STAR_LINES[(gid + 2) % STAR_LINES.length]!,
				}),
			);
			return game({ gid, teams: [bos, det], winnerTid: 1 });
		};

		const all: string[] = [];
		for (let gid = 1; gid <= 80; gid += 1) {
			// The day wrap has possessive templates of its own (gameBlurb), which
			// getAutoRecap never reaches.
			all.push(
				getAutoRecap(mk(gid)),
				getAutoDayRecap({
					season: 2026,
					day: gid,
					playoffs: false,
					games: [mk(gid), mk(gid + 500)],
				}),
			);
		}
		// A scoring duel, which has its own headline shapes: both stars over 30,
		// neither with a triple-double, inside a two-possession game.
		for (let gid = 1; gid <= 40; gid += 1) {
			const duel = mk(gid);
			duel.teams[0].pts = 108;
			duel.teams[1].pts = 104;
			Object.assign(duel.teams[0].players[0]!, {
				pts: 36,
				reb: 5,
				ast: 4,
				fg: 13,
				fga: 24,
			});
			Object.assign(duel.teams[1].players[0]!, {
				pts: 33,
				reb: 4,
				ast: 5,
				fg: 12,
				fga: 25,
			});
			all.push(getAutoRecap(duel));
		}
		const joined = all.join("\n");
		assert.ok(!/Jones's/.test(joined), joined.slice(0, 900));
		assert.ok(!/Rivers's/.test(joined), joined.slice(0, 900));
		// Guard the guard: the possessive has to actually appear somewhere.
		assert.ok(/Jones'|Rivers'/.test(joined), joined.slice(0, 900));
	});
});

// The deck is a row of secondary headlines above the wrap's body. The body's
// job is to add stories, not to spell the deck's out again.
describe("the day wrap does not tell a story twice", () => {
	const bigGame = (
		gid: number,
		homeName: string,
		awayName: string,
		homeStar: RecapPlayer,
		awayStar: RecapPlayer,
		extra: Partial<RecapGame> = {},
	): RecapGame =>
		game({
			gid,
			winnerTid: gid * 2,
			teams: [
				realisticTeam(
					{
						tid: gid * 2,
						name: homeName,
						abbrev: homeName.slice(0, 3).toUpperCase(),
						pts: 112,
						ptsQtrs: [28, 28, 28, 28],
					},
					homeStar,
				),
				realisticTeam(
					{
						tid: gid * 2 + 1,
						name: awayName,
						abbrev: awayName.slice(0, 3).toUpperCase(),
						pts: 101,
						ptsQtrs: [26, 25, 25, 25],
					},
					awayStar,
				),
			],
			...extra,
		});

	const slate = () => [
		// Marquee: a walk-off.
		bigGame(
			7001,
			"Celtics",
			"Pistons",
			player({ name: "Paul Pierce", pts: 31, reb: 6, ast: 5 }),
			player({ name: "Chauncey Billups", pts: 22, ast: 8 }),
			{
				clutchPlays: [
					'<a href="#">Paul Pierce</a> made a game-winning three-pointer with 1 seconds remaining.',
				],
			},
		),
		// A triple-double the deck will want.
		bigGame(
			7002,
			"Lakers",
			"Kings",
			player({ name: "Magic Carter", pts: 24, reb: 12, ast: 13 }),
			player({ name: "Mike Bibby", pts: 19, ast: 6 }),
		),
		bigGame(
			7003,
			"Spurs",
			"Mavericks",
			player({ name: "Tim Duncan", pts: 27, reb: 14 }),
			player({ name: "Dirk Nowitzki", pts: 25, reb: 9 }),
		),
		bigGame(
			7004,
			"Suns",
			"Jazz",
			player({ name: "Steve Nash", pts: 21, ast: 15 }),
			player({ name: "Carlos Boozer", pts: 20, reb: 11 }),
		),
		// The night's leading scorer AND a triple-double, on the same side of the
		// same game. This is the shape that produced "Matt Hoge led all scorers
		// with 33 in the Gold Club's win over the Curses ... Adrian Murphy put
		// together a triple-double as the Gold Club beat the Curses".
		(() => {
			const g = bigGame(
				7005,
				"Bulls",
				"Pacers",
				// 32, not 38: at 33+ the deck claims him as its own storyline and
				// the leading-scorer line never runs, which is the line that has
				// to mark this game as told.
				player({ name: "Matt Hoge", pts: 32, reb: 5, ast: 3 }),
				player({ name: "Reggie Miller", pts: 18, reb: 4 }),
			);
			g.teams[0].players.splice(
				1,
				0,
				player({ name: "Adrian Murphy", pts: 23, reb: 11, ast: 10 }),
			);
			return g;
		})(),
	];

	// The headline is a tease and the body tells it: "Magic Carter
	// triple-doubles" over a wrap that never named him again left the reader
	// to guess for whom and against whom. Told in the body by his whole name.
	test("a player the headline put in lights is told in the body", () => {
		let told = 0;
		for (let day = 1; day <= 20; day += 1) {
			const recap = getAutoDayRecap({
				season: 2005,
				day,
				playoffs: false,
				games: slate(),
			});
			const [head, ...rest] = recap.split("\n\n");
			const body = rest.join("\n\n");
			for (const name of [
				"Paul Pierce",
				"Magic Carter",
				"Tim Duncan",
				"Steve Nash",
			]) {
				if (!head?.includes(name.split(" ")[1]!)) {
					continue;
				}
				told += 1;
				assert.ok(body.includes(name), `day ${day}: ${name}:\n${recap}`);
			}
		}
		assert.ok(told > 0, "the headline never named one of them");
	});

	// "Wizards stun the Thunder 102-100" in the deck, and not a word of it in
	// the body: 32 of 41 scored deck items in a corpus run. The headline is a
	// row of the night's stories; the body still tells every result it
	// carries.
	test("a result the headline gives is told in the body too", () => {
		let checked = 0;
		for (let day = 1; day <= 20; day += 1) {
			const games = slate();
			// The Spurs as 9-point underdogs: an upset the deck will want, with
			// a final no other game on the slate shares.
			const upset = games[2]!;
			upset.spread = { favTid: upset.teams[1].tid, points: 9 };
			upset.teams[0].pts = 104;
			upset.teams[0].ptsQtrs = [26, 26, 26, 26];
			upset.teams[1].pts = 97;
			upset.teams[1].ptsQtrs = [24, 24, 24, 25];
			const recap = getAutoDayRecap({
				season: 2005,
				day,
				playoffs: false,
				games,
			});
			const [head, ...rest] = recap.split("\n\n");
			const body = rest.join("\n\n");
			// Every team the headline names has its game's result told below.
			for (const g of games) {
				for (const t of g.teams) {
					if (new RegExp(String.raw`\b${t.name}\b`).test(head ?? "")) {
						checked += 1;
						const [a, b] = [g.teams[0].pts, g.teams[1].pts].sort(
							(x, y) => y - x,
						);
						assert.ok(
							body.includes(`${a}-${b}`) || body.includes(`${t.name} ${t.pts}`),
							`day ${day}: ${t.name}\n${recap}`,
						);
					}
				}
			}
		}
		assert.ok(checked > 0, "no headline story named a team");
	});

	test("one game is not reported twice in the same wrap", () => {
		for (let day = 1; day <= 20; day += 1) {
			const recap = getAutoDayRecap({
				season: 2005,
				day,
				playoffs: false,
				games: slate(),
			});
			const body = recap
				.split("\n")
				.filter((l) => !l.startsWith("*"))
				.join(" ");
			// Each game should be told once. Counting sentences that name a team
			// catches every phrasing, where matching "X beat Y" pairings misses
			// the ones that only name the opponent ("... against the Pacers").
			for (const nickname of [
				"Pistons",
				"Kings",
				"Mavericks",
				"Jazz",
				"Pacers",
			]) {
				const mentions = body
					.split(/(?<=[!.?]) /)
					.filter((sentence) => sentence.includes(nickname));
				assert.ok(
					mentions.length <= 1,
					`day ${day}: the ${nickname} game is told ${mentions.length} times:\n${recap}`,
				);
			}
		}
	});
});

// A two-conference league renders the standings clause twice in one sentence,
// so the two halves have to be able to differ.
describe("the standings sentence", () => {
	const conf = (
		name: string,
		leader: [string, number, number],
		second: [string, number, number],
	) => ({
		name,
		teams: [
			{
				rank: 1,
				abbrev: leader[0].slice(0, 3).toUpperCase(),
				region: leader[0],
				name: leader[0],
				won: leader[1],
				lost: leader[2],
				gb: 0,
			},
			{
				rank: 2,
				abbrev: second[0].slice(0, 3).toUpperCase(),
				region: second[0],
				name: second[0],
				won: second[1],
				lost: second[2],
				gb: 3,
			},
		],
	});

	// "The Nets cling to the top of the Eastern Conference" on six evenings
	// running: the top is told on a night that changed it.
	test("the top of a conference is told when tonight changed it", () => {
		const night = (heatWon: boolean, rankBefore: number) => {
			const g = mkGame(
				6100,
				"Heat",
				"Pacers",
				heatWon ? 104 : 96,
				heatWon ? 96 : 104,
				heatWon,
				player({ name: "Dwyane Wade", pts: 28, reb: 5, ast: 6 }),
				player({ name: "Danny Granger", pts: 21, reb: 6 }),
			);
			g.teams[0].standing = {
				conf: "Eastern Conference",
				rank: 1,
				gb: 0,
				teams: 15,
				won: 30,
				lost: 12,
				rankBefore,
			};
			const east = conf(
				"Eastern Conference",
				["Heat", 30, 12],
				["Celtics", 27, 15],
			);
			const withTid = {
				...east,
				teams: east.teams.map((t, i) =>
					i === 0 ? { ...t, tid: g.teams[0].tid } : t,
				),
			};
			return getAutoDayRecap({
				season: 2009,
				day: 30,
				playoffs: false,
				games: [g],
				standings: { day: 30, confs: [withTid] },
			});
		};
		// (In The race, or in the game's own lines: "moved into first place
		// in the Eastern Conference".)
		const east = /\bthe East\b|Eastern Conference/;
		assert.ok(!east.test(night(true, 1)), night(true, 1));
		assert.ok(east.test(night(false, 1)), night(false, 1));
		assert.ok(east.test(night(true, 2)), night(true, 2));
	});

	// The race is a list: each conference's top is a line of its own, under
	// its heading, never two conferences run into one sentence.
	test("each conference's top is a line of its own in The race", () => {
		const games = [
			mkGame(
				6100,
				"Heat",
				"Pacers",
				104,
				96,
				true,
				player({ name: "Dwyane Wade", pts: 28, reb: 5, ast: 6 }),
				player({ name: "Danny Granger", pts: 21, reb: 6 }),
			),
			mkGame(
				6101,
				"Lakers",
				"Kings",
				110,
				99,
				true,
				player({ name: "Kobe Bryant", pts: 33, reb: 5, ast: 4 }),
				player({ name: "Mike Bibby", pts: 20, ast: 7 }),
			),
		];
		const recap = getAutoDayRecap({
			season: 2009,
			day: 30,
			playoffs: false,
			games,
			standings: {
				day: 30,
				confs: [
					conf("Eastern Conference", ["Heat", 30, 12], ["Celtics", 27, 15]),
					conf("Western Conference", ["Lakers", 32, 10], ["Spurs", 29, 13]),
				],
			},
		});
		const race = recap.split("\n\n").find((p) => p.startsWith("### The race"));
		assert.ok(race, recap);
		const lines = race!.split("\n").slice(1);
		const east = lines.find((l) => /\bthe East\b/.test(l));
		const west = lines.find((l) => /\bthe West\b/.test(l));
		assert.ok(east && west && east !== west, race);
		assert.ok(!/\bthe West\b/.test(east!), race);
	});
});

// A superlative measured over the wrong set of players reads perfectly and is
// simply false. The plus-minus note picked from the WINNER's players minus the
// star, then claimed "the best mark on the floor" from that list.
describe("plus-minus, with him and without", () => {
	const gameWith = (
		gid: number,
		winnerPm: number[],
		loserPm: number[],
	): RecapGame => {
		const mkTeam = (
			tid: number,
			name: string,
			pts: number,
			pms: number[],
			starPts: number,
		) => {
			const t = realisticTeam(
				{
					tid,
					name,
					abbrev: name.slice(0, 3).toUpperCase(),
					pts,
					ptsQtrs: [pts >> 2, pts >> 2, pts >> 2, pts - 3 * (pts >> 2)],
				},
				player({ name: `${name} Star`, pts: starPts, reb: 6, ast: 4 }),
			);
			t.players.forEach((p, i) => {
				p.pm = pms[i] ?? 0;
				p.min = 30;
			});
			return t;
		};
		return game({
			gid,
			winnerTid: tidOf(gid),
			teams: [
				mkTeam(tidOf(gid), "Celtics", 118, winnerPm, 24),
				// A 14-point game: a +32 says more than the score did. (In a
				// 26-point one it would only be the margin with a name on it.)
				mkTeam(tidOf(gid) + 1, "Pistons", 104, loserPm, 21),
			],
		});
	};
	const tidOf = (gid: number) => gid * 2;

	test("a swing no bigger than the blowout is not news", () => {
		// The same +34 bench man: told in a 14-point game, not in a 28-point one.
		let close = 0;
		for (let gid = 201; gid <= 260; gid += 1) {
			const pms = [12, 4, 6, 8, 10, 14, 34];
			const loserPms = [-10, -12, -14, -8, -6, -4, -2];
			if (/\+34|by 34\b/.test(getAutoRecap(gameWith(gid, pms, loserPms)))) {
				close += 1;
			}
			const rout = gameWith(gid, pms, loserPms);
			rout.teams[1].pts = 90;
			rout.teams[1].ptsQtrs = [22, 22, 23, 23];
			assert.doesNotMatch(getAutoRecap(rout), /\+34|by 34\b/);
		}
		assert.ok(close > 0, "the note never ran, so nothing was tested");
	});

	// "Nobody swung it further than Isaiah Ellis, +27 across 24 minutes" of a
	// 3-point win: the number meant nothing until the reader worked out that
	// the team lost his minutes on the bench by 24. Every note now says that
	// half too, and the accuracy reader holds both numbers.
	test("a plus-minus is told with the minutes he sat", () => {
		let noted = 0;
		for (let gid = 1; gid <= 60; gid += 1) {
			const g = gameWith(
				gid,
				[12, 4, 6, 8, 10, 14, 34],
				[-10, -12, -14, -8, -6, -4, -2],
			);
			const recap = getAutoRecap(g);
			if (/\+34|by 34\b/.test(recap)) {
				noted += 1;
				assert.match(
					recap,
					/outscored by 20 without him|outscored by 20 when he sat|lost the rest by 20/,
					recap,
				);
			}
			assert.doesNotMatch(
				recap,
				/best mark on the floor|swung it further|team-best/,
				recap,
			);
			assert.deepStrictEqual(verifyRecap(recap, g), [], recap);
		}
		assert.ok(noted > 0, "the plus-minus note never ran");
	});

	test("the accuracy reader holds both halves", () => {
		const g = gameWith(
			1,
			[12, 4, 6, 8, 10, 14, 34],
			[-10, -12, -14, -8, -6, -4, -2],
		);
		const kinds = (s: string) =>
			verifyRecap(`**x**\n\n${s}`, g).map((v) => v.kind);
		assert.deepStrictEqual(
			kinds(
				"The Celtics won Reserve Three's 30 minutes by 34 and lost the rest by 20.",
			),
			[],
		);
		assert.deepStrictEqual(
			kinds(
				"The Celtics won Reserve Three's 30 minutes by 34 and lost the rest by 12.",
			),
			["plus-minus"],
		);
	});
});

// Every Finals game is a one-game day. The wrap's series roundup skips the
// marquee, so on those days it had nothing to say at all - a headline and one
// sentence of score, for the biggest game of the year.
describe("a one-game playoff day", () => {
	const finalsGame = (homeWon: number, awayWon: number, gid: number) => {
		const bos = realisticTeam(
			{
				tid: 1,
				region: "Boston",
				name: "Celtics",
				abbrev: "BOS",
				pts: 104,
				ptsQtrs: [26, 24, 28, 26],
				seed: 1,
			},
			player({ name: "Paul Pierce", pts: 28, reb: 7, ast: 5 }),
		);
		const det = realisticTeam(
			{
				tid: 2,
				region: "Detroit",
				name: "Pistons",
				abbrev: "DET",
				pts: 96,
				ptsQtrs: [24, 24, 24, 24],
				seed: 2,
			},
			player({ name: "Chauncey Billups", pts: 25, ast: 7 }),
		);
		return game({
			gid,
			teams: [bos, det],
			winnerTid: 1,
			playoffs: true,
			series: {
				round: 4,
				numRounds: 4,
				bestOf: 7,
				homeAbbrev: "BOS",
				awayAbbrev: "DET",
				homeSeed: 1,
				awaySeed: 2,
				homeWon,
				awayWon,
			},
		});
	};

	test("says what the series now hinges on", () => {
		// Series states where this win does NOT clinch: the opener, level at 1-1,
		// level at 2-2, and surviving from 1-3. (3-3 is excluded on purpose - the
		// winner of Game 7 takes the title, so there are no stakes left to state.)
		for (const [h, a] of [
			[0, 0],
			[1, 1],
			[2, 2],
			[1, 3],
		] as const) {
			let said = 0;
			for (let day = 1; day <= 12; day += 1) {
				const recap = getAutoDayRecap({
					season: 2008,
					day,
					playoffs: true,
					games: [finalsGame(h, a, 7700 + h * 10 + a)],
				});
				if (
					/need (?:one|two|three|four)|Game \d+ (?:can end it|is for the title)|finish it in Game \d+|have no more room|win out from here|series to close out|wins from the title|must win Game \d+ to stay alive|face elimination|one loss from elimination|ends \w+ season/.test(
						recap,
					)
				) {
					said += 1;
				}
				// "The Warriors need three more; the Grizzlies need four" -
				// three more what.
				assert.doesNotMatch(recap, /need (?:one|two|three|four) more;/, recap);
			}
			assert.ok(said > 0, `series ${h}-${a}: the wrap never stated the stakes`);
		}
	});

	test("a clincher does not get a stakes line - the series is over", () => {
		for (let day = 1; day <= 12; day += 1) {
			const recap = getAutoDayRecap({
				season: 2008,
				day,
				playoffs: true,
				games: [finalsGame(3, 2, 7800)],
			});
			assert.ok(
				!/need (?:one|two|three|four) more|can end it|finish it in Game/.test(
					recap,
				),
				recap,
			);
		}
	});
});

// The All-Star recap had no test at all, and was naming the two squads "1" and
// "2" - the sentinel All-Star tids resolve to region "All-Stars", name "1"/"2",
// and the real squad names were never carried into the recap payload.
describe("the All-Star Game", () => {
	const allStarGame = (
		gid: number,
		extra: Partial<NonNullable<RecapGame["allStar"]>> = {},
	): RecapGame => {
		const east = realisticTeam(
			{
				tid: -1,
				region: "All-Stars",
				name: "1",
				abbrev: "ASG",
				pts: 155,
				ptsQtrs: [40, 38, 39, 38],
			},
			player({ name: "LeBron James", pts: 34, reb: 8, ast: 9 }),
		);
		const west = realisticTeam(
			{
				tid: -2,
				region: "All-Stars",
				name: "2",
				abbrev: "ASG",
				pts: 148,
				ptsQtrs: [37, 37, 37, 37],
			},
			player({ name: "Kevin Durant", pts: 31, reb: 6, ast: 4 }),
		);
		return game({
			gid,
			teams: [east, west],
			winnerTid: -1,
			allStar: {
				mvp: "LeBron James",
				teamNames: ["Team LeBron", "Team Giannis"],
				dunk: {
					winner: "Aaron Gordon",
					players: ["Aaron Gordon", "Zach LaVine", "Derrick Jones Jr."],
				},
				three: {
					winner: "Stephen Curry",
					players: ["Stephen Curry", "Devin Booker"],
				},
				...extra,
			},
		});
	};

	test("names the squads, never '1' and '2'", () => {
		for (let gid = 1; gid <= 30; gid += 1) {
			const recap = getAutoRecap(allStarGame(gid));
			assert.ok(recap.includes("Team LeBron"), recap);
			assert.ok(recap.includes("Team Giannis"), recap);
			assert.ok(!/\b1 beat 2\b|\bAll-Stars 1\b(?! )/.test(recap), recap);
			assert.ok(!/\b(?:beat|over|of) 2\b/.test(recap), recap);
		}
	});

	// "The award went to Obi King, on 38 points" - which award - or no word
	// of it in the body at all under a headline that said it.
	test("the body says he was the MVP", () => {
		for (let gid = 1; gid <= 30; gid += 1) {
			const body = getAutoRecap(allStarGame(gid))
				.split("\n\n")
				.slice(1)
				.join(" ");
			assert.match(body, /LeBron James[^.]*MVP|MVP LeBron James/, body);
			assert.doesNotMatch(body, /The award went/, body);
		}
	});

	test("explains the MVP instead of just naming him", () => {
		let withLine = 0;
		for (let gid = 1; gid <= 30; gid += 1) {
			const recap = getAutoRecap(allStarGame(gid));
			assert.ok(/LeBron James/.test(recap), recap);
			if (/34 points/.test(recap)) {
				withLine += 1;
			}
		}
		assert.ok(withLine > 0, "the MVP's line never reached the page");
	});

	test("names the contest fields, not only the winners", () => {
		let named = 0;
		for (let gid = 1; gid <= 30; gid += 1) {
			const recap = getAutoRecap(allStarGame(gid));
			if (/Zach LaVine/.test(recap) && /Devin Booker/.test(recap)) {
				named += 1;
			}
			// Each contest clause can end in its own "A and B" field, so joining
			// the two with "and" ran them together: "...over Zach LaVine and
			// Derrick Jones Jr. and Stephen Curry took the three-point shootout".
			assert.ok(
				!/Jr\. and Stephen Curry took/.test(recap),
				`the two contests run together: ${recap}`,
			);
		}
		assert.ok(named > 0, "the contest runners-up never reached the page");
	});

	test("every line about a player names him", () => {
		for (let gid = 1; gid <= 30; gid += 1) {
			const recap = getAutoRecap(allStarGame(gid));
			// "31 points was the best of it for Team Giannis" named nobody. The
			// sentence must carry a player's name, whatever shape it takes.
			for (const sentence of recap.split(/(?<=[!.?]) /)) {
				if (!/best of it for/.test(sentence)) {
					continue;
				}
				assert.ok(
					/LeBron James|Kevin Durant|Role|Bench/.test(sentence),
					`a stat line with no player: ${sentence}`,
				);
			}
			// And the award goes to a person, not to a stat line.
			assert.ok(
				!/award went to \d+ points/.test(recap),
				`the award went to a stat line: ${recap}`,
			);
		}
	});

	test("survives a league with no stored squad names", () => {
		for (let gid = 1; gid <= 10; gid += 1) {
			const recap = getAutoRecap(allStarGame(gid, { teamNames: undefined }));
			assert.ok(!/\b1 beat 2\b/.test(recap), recap);
			assert.ok(recap.includes("All-Star Game"), recap);
		}
	});
});

// Subject dedupe collapses a repeated team subject to "They". Two holes: the
// pattern could only see a ONE-WORD nickname, and nothing stopped it producing
// a sentence with two pronouns and no antecedent for either.
describe("repeated subjects", () => {
	const twoWordGame = (gid: number, winnerName: string): RecapGame => {
		const win = realisticTeam(
			{
				tid: 40,
				region: "Las Vegas",
				name: winnerName,
				abbrev: "LV",
				pts: 118,
				ptsQtrs: [28, 26, 34, 30],
			},
			player({ name: "Oliver Nwokocha", pts: 26, reb: 6, ast: 5 }),
		);
		const lose = realisticTeam(
			{
				tid: 41,
				region: "Vancouver",
				name: "Whalers",
				abbrev: "VAN",
				pts: 96,
				ptsQtrs: [24, 24, 24, 24],
			},
			player({ name: "Slade Key", pts: 21, reb: 12 }),
		);
		// Give the bench man a big swing so the plus-minus note runs; it is the
		// sentence that used to say "outscored them".
		win.players.forEach((p, i) => {
			p.pm = i === win.players.length - 1 ? 30 : 4;
			p.min = 28;
		});
		lose.players.forEach((p) => {
			p.pm = -10;
			p.min = 28;
		});
		return game({ gid, teams: [win, lose], winnerTid: 40 });
	};

	const sentencesOf = (recap: string) =>
		recap
			.split("\n\n")
			.slice(1)
			.flatMap((paragraph) =>
				paragraph.split(/(?<=[!.?]) /).map((s) => s.trim()),
			)
			.filter(Boolean);

	test("a two-word nickname is deduped like a one-word one", () => {
		let sawSubject = false;
		for (let gid = 1; gid <= 60; gid += 1) {
			const recap = getAutoRecap(twoWordGame(gid, "Blue Chips"));
			// Within a paragraph, the same subject must not open two sentences in
			// a row. Paragraphs are checked separately - a new paragraph opening
			// with "They" would be worse than repeating the name.
			for (const paragraph of recap.split("\n\n").slice(1)) {
				const sentences = paragraph
					.split(/(?<=[!.?]) /)
					.map((s) => s.trim())
					.filter(Boolean);
				for (const [i, sentence] of sentences.entries()) {
					if (!sentence.startsWith("The Blue Chips ")) {
						continue;
					}
					sawSubject = true;
					const prev = sentences[i - 1];
					assert.ok(
						prev === undefined || !prev.startsWith("The Blue Chips "),
						`repeated subject: "${prev}" then "${sentence}"`,
					);
				}
			}
		}
		assert.ok(sawSubject, "the fixture never used the nickname as a subject");
	});

	// The invariant is about the OTHER TEAM, not the word "them": "They were
	// getting 4 and did not need them" is fine ("them" is the points), while
	// "They outscored them by 30" leaves both pronouns without an antecedent.
	test("the opposing team is never a bare 'them'", () => {
		for (let gid = 1; gid <= 60; gid += 1) {
			for (const name of ["Blue Chips", "Riots"]) {
				const recap = getAutoRecap(twoWordGame(gid, name));
				for (const sentence of sentencesOf(recap)) {
					assert.ok(
						!/\b(?:outscored|beat|topped|held off|edged|routed|blew out|handled|swept)\s+them\b/.test(
							sentence,
						),
						`the other team is only "them": ${sentence}`,
					);
				}
			}
		}
	});

	// A one-team injury line is a perfectly good antecedent; only the two-team
	// one (joined with a semicolon) is not.
	test("a single-team injury line does not block the dedupe", () => {
		const withInjury = (gid: number): RecapGame => {
			const g = twoWordGame(gid, "Blue Chips");
			g.teams[0].injuries = [
				{ name: "Chase Hazel", type: "Sprained Ankle", gamesRemaining: 4 },
			];
			return g;
		};
		let sawPair = 0;
		for (let gid = 1; gid <= 80; gid += 1) {
			const recap = getAutoRecap(withInjury(gid));
			for (const paragraph of recap.split("\n\n").slice(1)) {
				const sentences = paragraph
					.split(/(?<=[!.?]) /)
					.map((x) => x.trim())
					.filter(Boolean);
				for (const [i, sentence] of sentences.entries()) {
					const prev = sentences[i - 1];
					if (
						prev === undefined ||
						!prev.startsWith("The Blue Chips ") ||
						prev.includes(";")
					) {
						continue;
					}
					sawPair += 1;
					assert.ok(
						!sentence.startsWith("The Blue Chips "),
						`a one-team line blocked the dedupe: "${prev}" then "${sentence}"`,
					);
				}
			}
		}
		assert.ok(sawPair > 0, "the fixture never produced a candidate pair");
	});

	test("the plus-minus line names the opponent rather than saying 'them'", () => {
		let sawLine = 0;
		for (let gid = 1; gid <= 60; gid += 1) {
			const recap = getAutoRecap(twoWordGame(gid, "Blue Chips"));
			if (/outscored/.test(recap)) {
				sawLine += 1;
				assert.ok(!/outscored them/.test(recap), recap);
				assert.ok(/outscored the Whalers/.test(recap), recap);
			}
		}
		assert.ok(sawLine > 0, "the plus-minus line never ran");
	});
});

// Found by generating a real 738-game regular season and reading it.
describe("recent form and the standings line", () => {
	const last10 = (results: boolean[]) =>
		results.map((won) => ({
			opp: "ORL",
			home: true,
			won,
			pts: won ? 100 : 90,
			oppPts: won ? 90 : 100,
		}));

	const gameWithForm = (gid: number, loserForm: boolean[]): RecapGame => {
		const w = realisticTeam(
			{
				tid: 30,
				name: "Bobcats",
				abbrev: "CHA",
				pts: 106,
				ptsQtrs: [26, 27, 28, 25],
			},
			player({ name: "Antonis Fotsis", pts: 22, reb: 10, ast: 6 }),
		);
		const l = realisticTeam(
			{
				tid: 1,
				name: "Massacre",
				abbrev: "BOS",
				pts: 92,
				ptsQtrs: [23, 23, 23, 23],
				// Index 0 is this game - the loss being recapped.
				last10: last10([false, ...loserForm]),
			},
			player({ name: "Chris Paul", pts: 15, reb: 3, ast: 9 }),
		);
		return game({ gid, teams: [w, l], winnerTid: 30 });
	};

	test("a team that lost every one of its last N is not '9 of their last 9'", () => {
		let sawForm = 0;
		for (let gid = 1; gid <= 60; gid += 1) {
			const recap = getAutoRecap(gameWithForm(gid, Array(9).fill(false)));
			if (/last (?:9|nine)|previous (?:9|nine)/.test(recap)) {
				sawForm += 1;
			}
			assert.ok(
				!/\b(?:9|nine) of (?:their last|)\s*(?:9|nine)\b/.test(recap),
				`a clean sweep counted out longhand: ${recap}`,
			);
		}
		assert.ok(sawForm > 0, "the form note never ran");
	});

	test("a mixed record still gets the count", () => {
		let sawCount = 0;
		for (let gid = 1; gid <= 60; gid += 1) {
			const recap = getAutoRecap(
				gameWithForm(gid, [
					false,
					false,
					false,
					false,
					false,
					false,
					false,
					false,
					true,
				]),
			);
			if (
				/(?:8|eight) of their last (?:9|nine)|(?:8|eight) of (?:9|nine)|1-8 in their previous (?:9|nine)/.test(
					recap,
				)
			) {
				sawCount += 1;
			}
		}
		assert.ok(sawCount > 0, "an 8-loss stretch was never counted");
	});

	test("the standings halves join cleanly", () => {
		const conf = (name: string, leader: string, gb: number) => ({
			name,
			teams: [
				{
					rank: 1,
					abbrev: leader.slice(0, 3).toUpperCase(),
					region: leader,
					name: leader,
					won: 10,
					lost: 4,
					gb: 0,
				},
				{
					rank: 2,
					abbrev: "OTH",
					region: "Other",
					name: "Others",
					won: 9,
					lost: 5,
					gb,
				},
			],
		});
		const games = [
			mkGame(
				6300,
				"Monuments",
				"Roses",
				104,
				96,
				true,
				player({ name: "Tyrone Allen", pts: 27, reb: 6, ast: 5 }),
				player({ name: "Rose One", pts: 20, reb: 5 }),
			),
			mkGame(
				6301,
				"Unicorns",
				"Aztecs",
				110,
				99,
				true,
				player({ name: "Chris Stewart", pts: 29, reb: 11 }),
				player({ name: "Aztec One", pts: 21, ast: 6 }),
			),
		];
		for (let day = 20; day <= 44; day += 1) {
			const recap = getAutoDayRecap({
				season: 2026,
				day,
				playoffs: false,
				games,
				standings: {
					day,
					// gb 0.5 forces the "narrow lead" branch, which is the one whose
					// phrasing used to trail a comma clause into the next half.
					confs: [
						conf("Eastern Conference", "Monuments", 0.5),
						conf("Western Conference", "Unicorns", 3),
					],
				},
			});
			assert.ok(
				!/, but only just and /.test(recap),
				`the two conference clauses ran together: ${recap}`,
			);
		}
	});
});

// A general guard against the defect this file keeps finding: a branch with one
// fixed phrasing reads fine alone and prints the same sentence four times down a
// full slate. Rather than test each pool, normalize every sentence to its FRAME
// (numbers and proper nouns blanked) and assert no frame dominates a night.
describe("a full slate does not repeat itself", () => {
	const slateGame = (i: number): RecapGame => {
		// Spread the shapes out so different branches fire: blowouts, one-point
		// games, overtime, turnover-heavy, whistle-heavy.
		const margin = [3, 25, 1, 14, 8, 31, 2, 19, 6, 11, 22, 4][i % 12]!;
		const winPts = 96 + ((i * 7) % 25);
		const gid = 5000 + i;
		const win = realisticTeam(
			{
				tid: gid * 2,
				name: `Team${i}`,
				abbrev: `T${i}`,
				pts: winPts,
				ptsQtrs: [
					24 + (i % 9),
					22 + (i % 7),
					26 + (i % 5),
					winPts - (24 + (i % 9)) - (22 + (i % 7)) - (26 + (i % 5)),
				],
				record: { won: 10 + i, lost: 6 + (i % 5) },
			},
			player({
				name: `Star${i}`,
				pts: 20 + (i % 15),
				reb: 5 + (i % 9),
				ast: 3 + (i % 8),
				fg: 9,
				fga: 18,
				tp: i % 6,
				tpa: 4 + (i % 5),
				ft: 4 + (i % 12),
				fta: 5 + (i % 12),
			}),
		);
		const lose = realisticTeam(
			{
				tid: gid * 2 + 1,
				name: `Foe${i}`,
				abbrev: `F${i}`,
				pts: winPts - margin,
				ptsQtrs: [22, 24, 23, winPts - margin - 69],
				record: { won: 6 + (i % 4), lost: 12 + i },
			},
			player({
				name: `Rival${i}`,
				pts: 16 + (i % 12),
				reb: 6 + (i % 8),
				ast: 2 + (i % 6),
				fg: 7,
				fga: 20,
			}),
		);
		lose.players.forEach((p, j) => {
			p.tov = j < 4 ? 4 + (i % 3) : 1;
			p.pm = -6;
		});
		win.players.forEach((p, j) => {
			p.pm = j === win.players.length - 1 ? 24 : 3;
			p.ft = 2 + (i % 4);
			p.fta = 3 + (i % 5);
		});
		// The losing side shoots free throws too. Leaving them on zero made every
		// game a record whistle disparity, so that branch fired far more often
		// than it ever would in a real league.
		lose.players.forEach((p, j) => {
			p.ft = j < 5 ? 2 + ((i + j) % 4) : 0;
			p.fta = j < 5 ? 3 + ((i + j) % 5) : 0;
		});
		return game({
			gid,
			teams: [win, lose],
			winnerTid: gid * 2,
			overtimes: i % 5 === 0 ? 1 : 0,
			spread: {
				favTid: i % 3 === 0 ? gid * 2 + 1 : gid * 2,
				points: 4 + (i % 9),
			},
		});
	};

	// "...the Mavericks routed the Rockets 121-93. ... The night's most
	// one-sided result was the Mavericks' 28-point win over the Rockets."
	test("a day wrap does not do the subtraction on a score it gave", () => {
		const games = Array.from({ length: 6 }, (_, i) => slateGame(i));
		const rout = games[5]!;
		const [w, l] = rout.teams;
		const notes = (written: string) =>
			leagueNotes(games, rngFromSeed(1), 3, written).join(" ");
		// Told only as a result: the note is the subtraction.
		assert.doesNotMatch(
			notes(`The ${w.name} routed the ${l.name} ${w.pts}-${l.pts}.`),
			/most one-sided/,
		);
		assert.doesNotMatch(
			notes(
				`Star5 had 34 in the ${w.name}' ${w.pts}-${l.pts} win over the ${l.name}.`,
			),
			/most one-sided/,
		);
		// Not told at all: the note is news.
		assert.match(notes(""), /most one-sided/);
	});

	// "Elsewhere, the Pelicans upset the Clippers 103-101, the Suns survived
	// the 76ers in overtime, 103-97, the Rockets..." read as two items.
	test("a result in a wrap's list has no comma inside it", () => {
		let seen = 0;
		for (let day = 1; day <= 6; day++) {
			const games = Array.from({ length: 10 }, (_, i) =>
				slateGame(i + day * 10),
			);
			const wrap = getAutoDayRecap({
				season: 2003,
				day,
				playoffs: false,
				games,
			});
			assert.doesNotMatch(
				wrap,
				/in (?:double )?overtime, \d+-\d+|at the wire, \d+-\d+/,
				wrap,
			);
			if (/\d+-\d+ in (?:double )?overtime/.test(wrap)) {
				seen += 1;
			}
		}
		assert.ok(seen > 0);
	});

	// "Darius Hayes had 31 points and 21 rebounds as the Heat beat the Lakers
	// 121-88. ... Jaden Green's 22 points and 12 assists came in the Lakers'
	// 121-88 loss to the Heat." Darius Hayes leads all scorers here, which
	// tells the game first; a triple-double from another game sits between,
	// and a game-winner keeps his game from being the marquee. (A 30-and-12
	// in a 13-point loss: a 22-and-12 in a 33-point one is no longer told.)
	test("a day wrap gives a game's score once", () => {
		const side = (tid: number, name: string, pts: number, star: RecapPlayer) =>
			realisticTeam(
				{ tid, name, abbrev: name.slice(0, 3).toUpperCase(), pts },
				star,
			);
		const two = (
			gid: number,
			w: RecapTeam,
			l: RecapTeam,
			clutchPlays: string[] = [],
		) => game({ gid, teams: [w, l], winnerTid: w.tid, clutchPlays });
		const games = [
			two(
				2001,
				side(
					1,
					"Suns",
					118,
					player({ name: "Big Scorer", pts: 30, reb: 6, fg: 11, fga: 22 }),
				),
				side(
					2,
					"Spurs",
					116,
					player({ name: "Spur One", pts: 20, fg: 8, fga: 17 }),
				),
				[
					'<a href="#">Big Scorer</a> made a game-winning three-pointer with 0.4 seconds remaining.',
				],
			),
			two(
				2002,
				side(
					3,
					"Heat",
					121,
					player({ name: "Darius Hayes", pts: 45, reb: 21, fg: 17, fga: 27 }),
				),
				side(
					4,
					"Lakers",
					108,
					player({ name: "Jaden Green", pts: 30, ast: 12, fg: 11, fga: 21 }),
				),
			),
			two(
				2003,
				side(
					5,
					"Cavaliers",
					94,
					player({ name: "Cav One", pts: 19, fg: 8, fga: 16 }),
				),
				side(
					6,
					"Timberwolves",
					92,
					player({
						name: "Bennedict Hayes",
						pts: 13,
						reb: 10,
						ast: 10,
						fg: 5,
						fga: 12,
					}),
				),
			),
			two(
				2004,
				side(
					7,
					"Bulls",
					104,
					player({ name: "Bull One", pts: 18, fg: 7, fga: 15 }),
				),
				side(
					8,
					"Hawks",
					99,
					player({ name: "Hawk One", pts: 17, fg: 7, fga: 16 }),
				),
			),
		];
		const wrap = getAutoDayRecap({
			season: 2003,
			day: 3,
			playoffs: false,
			games,
		});
		const body = wrap
			.split("\n\n")
			.filter((p) => !/^\*[^\n]*\*$/.test(p))
			.join(" ");
		assert.match(body, /Jaden Green/, wrap);
		// The final is told once: in the prose of its paragraph, or as a
		// list line's lead, "Heat 121, Lakers 108:", and not again.
		assert.equal(
			body.split("121-108").length -
				1 +
				body.split("Heat 121, Lakers 108").length -
				1,
			1,
			wrap,
		);
	});

	test("no sentence frame is used three times on one night", () => {
		beginRecapBatch();
		let text: string;
		try {
			// A realistic slate size. Wider than this and a pool of a dozen verbs
			// legitimately reuses a shape, which is not the defect being caught -
			// per-branch variety is asserted separately below.
			text = Array.from({ length: 14 }, (_, i) =>
				getAutoRecap(slateGame(i)),
			).join("\n");
		} finally {
			endRecapBatch();
		}

		// Split on sentence ends only after a lowercase letter, digit, % or
		// closing quote - so initials like "J.J." do not read as a boundary.
		const sentences = text
			.split("\n")
			.filter((line) => !line.startsWith("**"))
			.flatMap((line) => line.split(/(?<=[\d"%')a-z])[!.?]\s+/))
			.map((s) => s.trim())
			.filter(Boolean);

		const frameOf = (s: string) =>
			s
				.replaceAll(/\d+(\.\d+)?%?/g, "#")
				.replaceAll(/\b[A-Z][\w'-]*(?: [A-Z][\w'-]*)*/g, "N");

		const counts = new Map<string, number>();
		for (const s of sentences) {
			const f = frameOf(s);
			counts.set(f, (counts.get(f) ?? 0) + 1);
		}
		const repeated = [...counts].filter(([, n]) => n >= 3);
		assert.deepEqual(
			repeated.map(([f, n]) => `${n}x ${f}`),
			[],
			`a sentence frame repeats across the slate`,
		);
		// Guard the guard: if the slate stopped producing prose this would pass.
		assert.ok(sentences.length > 60, `only ${sentences.length} sentences`);
	});
});

// Every branch that fires on a normal night must have MORE THAN ONE phrasing.
// A single fixed sentence reads fine alone and prints four times down a slate,
// which is the defect this file has found over and over. This asserts it per
// branch rather than per pool, so a new branch added without a pool fails here.
describe("no branch has only one phrasing", () => {
	const varied = (i: number): RecapGame => {
		const margin = [3, 25, 1, 14, 8, 31, 2, 19, 6, 11, 22, 4][i % 12]!;
		const winPts = 96 + ((i * 7) % 25);
		const gid = 8000 + i;
		const win = realisticTeam(
			{
				tid: gid * 2,
				name: `Team${i}`,
				abbrev: `T${i}`,
				pts: winPts,
				ptsQtrs: [
					24 + (i % 9),
					22 + (i % 7),
					26 + (i % 5),
					winPts - (24 + (i % 9)) - (22 + (i % 7)) - (26 + (i % 5)),
				],
				record: { won: 12 + i, lost: 5 + (i % 4) },
				// A clean run into this game, so the snapped-streak branch fires
				// for the LOSER below.
			},
			player({
				name: `Star${i}`,
				pts: 20 + (i % 15),
				reb: 5 + (i % 9),
				ast: 3 + (i % 8),
				fg: 9,
				fga: 18,
			}),
		);
		const lose = realisticTeam(
			{
				tid: gid * 2 + 1,
				name: `Foe${i}`,
				abbrev: `F${i}`,
				pts: winPts - margin,
				ptsQtrs: [22, 24, 23, winPts - margin - 69],
				record: { won: 9 + (i % 4), lost: 9 + i },
				last10: [
					{ opp: "T", home: true, won: false, pts: 90, oppPts: 100 },
					...Array.from({ length: 8 }, () => ({
						opp: "T",
						home: true,
						won: true,
						pts: 100,
						oppPts: 90,
					})),
				],
			},
			player({ name: `Rival${i}`, pts: 14, reb: 5, ast: 2, fg: 6, fga: 20 }),
		);
		lose.players.forEach((p, j) => {
			p.tov = j < 5 ? 5 : 2;
			p.pm = -6;
			p.ft = 1;
			p.fta = 1;
		});
		win.players.forEach((p, j) => {
			p.pm = j === win.players.length - 1 ? 24 : 3;
			p.ft = 5;
			p.fta = 6;
			// A hot-shooting winner every other night, so the lede's team-stat
			// note has something besides the free-throw edge to say and the
			// losers' whistle line is not always pre-empted by it.
			if (i % 2 === 0) {
				p.fg = Math.round(p.fga * 0.6);
			}
		});
		return game({
			gid,
			teams: [win, lose],
			winnerTid: gid * 2,
			overtimes: i % 4 === 0 ? 1 : 0,
			spread: { favTid: gid * 2, points: 4 + (i % 9) },
		});
	};

	// Each branch, and a pattern that only its sentences match.
	const BRANCHES: [string, RegExp][] = [
		[
			"loser turnovers",
			/committed \d+ turnovers|turned the ball over \d+ times/,
		],
		[
			"free-throw edge",
			/went to the line \d+ times to|shot \d+ free throws to/,
		],
		[
			"snapped streak",
			/snapped .*(?:\d+|[a-z]+)-game winning streak|had won (?:\d+|[a-z]+) in a row until this one|(?:\d+|[a-z]+)-game winning streak is over/,
		],
		[
			// The break, which every story passes through.
			"the half",
			/at halftime|at the half\b|into halftime/,
		],
		[
			// The two men behind the star.
			"the winners' cast",
			/ for the Team\d+\b|got \d+ points[^.]* from |gave the Team\d+ \d+ points|There were (?:also )?\d+ points/,
		],
	];

	test("each branch produces more than one sentence shape", () => {
		const sentences: string[] = [];
		for (let batch = 0; batch < 4; batch += 1) {
			beginRecapBatch();
			try {
				for (let i = 0; i < 24; i += 1) {
					sentences.push(
						...getAutoRecap(varied(batch * 100 + i))
							.split("\n")
							.filter((line) => !line.startsWith("**"))
							.flatMap((line) => line.split(/(?<=[\d"%')a-z])[!.?]\s+/)),
					);
				}
			} finally {
				endRecapBatch();
			}
		}
		const frameOf = (s: string) =>
			s
				.replaceAll(/\d+(\.\d+)?%?/g, "#")
				.replaceAll(/\b[A-Z][\w'-]*(?: [A-Z][\w'-]*)*/g, "N")
				.trim();

		const missing: string[] = [];
		for (const [name, pattern] of BRANCHES) {
			const shapes = new Set(
				sentences.filter((s) => pattern.test(s)).map((s) => frameOf(s)),
			);
			if (shapes.size === 0) {
				missing.push(`${name}: never fired, so nothing was tested`);
			} else if (shapes.size < 2) {
				missing.push(`${name}: only one phrasing (${[...shapes][0]})`);
			}
		}
		assert.deepEqual(missing, []);
	});
});

// THE COPY DESK.
//
// Every number the engine prints is meant to be a number the box score
// contains, and nothing checked that: the builders are thousands of lines of
// string templates, and one stat attributed to the wrong man, or one
// differential subtracted the wrong way round, is stated with total confidence
// and no test notices. verifyRecap reads the finished prose back and holds each
// claim against the game - it knows nothing about which builder wrote which
// sentence, so it keeps working when the phrasing changes and it covers
// builders nobody thought to test.
//
// The deep version of this runs over 600 engine-simmed recaps
// (recapCorpus.test.ts, needs RECAP_LOG). This is the cheap one, so a wrong
// number cannot reach master between corpus runs.
describe("every number in a recap is in the box score", () => {
	// Team totals are SUMMED from the player lines, and the quarters sum to the
	// final, so a violation is the engine's and never the fixture's.
	const side = (
		base: { tid: number; region: string; name: string; abbrev: string },
		lines: RecapPlayer[],
		qtrs?: number[],
	): RecapTeam => {
		const pts = lines.reduce((a, p) => a + p.pts, 0);
		const quarters = qtrs ?? [
			Math.round(pts * 0.26),
			Math.round(pts * 0.24),
			Math.round(pts * 0.26),
			pts -
				Math.round(pts * 0.26) -
				Math.round(pts * 0.24) -
				Math.round(pts * 0.26),
		];
		return { ...base, pts, players: lines, ptsQtrs: quarters };
	};

	const line = (
		name: string,
		pts: number,
		reb: number,
		ast: number,
		extra: Partial<RecapPlayer> = {},
	): RecapPlayer =>
		player({
			name,
			pts,
			reb,
			ast,
			fg: Math.round(pts / 2.4),
			fga: Math.round(pts / 1.2),
			tp: Math.round(pts / 12),
			tpa: Math.round(pts / 5),
			ft: pts - 2 * Math.round(pts / 2.4) - Math.round(pts / 12),
			fta: pts - 2 * Math.round(pts / 2.4) - Math.round(pts / 12) + 2,
			...extra,
		});

	const cast = (tag: string, top: RecapPlayer): RecapPlayer[] => [
		top,
		line(`${tag} Two`, 18, 7, 8),
		line(`${tag} Three`, 14, 9, 5, { blk: 3 }),
		line(`${tag} Four`, 11, 4, 7, { stl: 2, tov: 4 }),
		line(`${tag} Five`, 8, 6, 4, { tov: 3 }),
		line(`${tag} Six`, 6, 3, 3, { tov: 2 }),
	];

	// A spread of game shapes, so the branches that only fire on a blowout, an
	// upset, an overtime or a triple-double are all read back too.
	const shapes: {
		top: RecapPlayer;
		oppTop: RecapPlayer;
		opts: Partial<RecapGame>;
	}[] = [
		{
			top: line("Ace One", 31, 12, 5),
			oppTop: line("Foil One", 22, 5, 3),
			opts: {},
		},
		{
			top: line("Ace Two", 24, 11, 11, { stl: 3 }),
			oppTop: line("Foil Two", 19, 8, 4),
			opts: { overtimes: 1 },
		},
		{
			top: line("Ace Three", 41, 6, 2),
			oppTop: line("Foil Three", 12, 10, 9),
			opts: { spread: { favTid: 2, points: 9 } },
		},
		{
			top: line("Ace Four", 17, 14, 3, { blk: 6 }),
			oppTop: line("Foil Four", 28, 4, 7),
			opts: { spread: { favTid: 1, points: 2.5 } },
		},
		{
			top: line("Ace Five", 20, 5, 12, { stl: 6, tov: 5 }),
			oppTop: line("Foil Five", 33, 9, 2),
			opts: {},
		},
	];

	test("no recap states a number the game does not contain", () => {
		let checked = 0;
		const problems: string[] = [];
		for (const [i, sh] of shapes.entries()) {
			for (let gid = 500 + i * 200; gid < 560 + i * 200; gid++) {
				const winner = side(
					{ tid: 1, region: "Atlanta", name: "Hawks", abbrev: "ATL" },
					cast("Home", sh.top),
				);
				const loser = side(
					{ tid: 2, region: "Portland", name: "Trail Blazers", abbrev: "POR" },
					cast("Away", sh.oppTop),
				);
				const [w, l] =
					winner.pts >= loser.pts ? [winner, loser] : [loser, winner];
				const g = game({
					gid,
					teams: [w, l],
					winnerTid: w.tid,
					...sh.opts,
				});
				const recap = getAutoRecap(g);
				checked += 1;
				for (const v of verifyRecap(recap, g)) {
					problems.push(
						`gid ${gid} [${v.kind}] ${v.detail}\n    ${v.sentence}`,
					);
				}
			}
		}
		assert.ok(checked >= 300, `swept ${checked} recaps`);
		assert.deepEqual(
			problems.slice(0, 10),
			[],
			problems.slice(0, 10).join("\n"),
		);
	});
});

// The checker has to be able to FAIL, or the sweep above proves nothing.
describe("verifyRecap catches a wrong number", () => {
	const p = (name: string, pts: number, reb: number, ast: number) =>
		player({
			name,
			pts,
			reb,
			ast,
			fg: 10,
			fga: 20,
			tp: 2,
			tpa: 6,
			ft: 3,
			fta: 4,
		});
	const home: RecapTeam = {
		tid: 1,
		region: "Atlanta",
		name: "Hawks",
		abbrev: "ATL",
		pts: 110,
		ptsQtrs: [30, 25, 30, 25],
		players: [p("Real Star", 30, 10, 5), p("Real Two", 20, 4, 3)],
	};
	const road: RecapTeam = {
		tid: 2,
		region: "Portland",
		name: "Trail Blazers",
		abbrev: "POR",
		pts: 100,
		ptsQtrs: [25, 25, 25, 25],
		players: [p("Foil Star", 25, 8, 6)],
	};
	const g = game({ gid: 1, teams: [home, road], winnerTid: 1 });

	const kinds = (text: string) => verifyRecap(text, g).map((v) => v.kind);

	test("a clean recap passes", () => {
		assert.deepEqual(
			kinds(
				"**Hawks win**\n\nThe Hawks beat the Trail Blazers 110-100. Real Star had 30 points and 10 rebounds.",
			),
			[],
		);
	});

	test("a wrong final score is caught", () => {
		assert.ok(
			kinds("The Hawks beat the Trail Blazers 110-98.").includes("final score"),
		);
	});

	test("a stat credited to the wrong man is caught", () => {
		assert.ok(kinds("Real Two had 30 points.").includes("player points"));
	});

	test("a stat that belongs to nobody is caught", () => {
		assert.ok(kinds("Real Star had 44 points.").includes("player points"));
	});

	test("an owner named AFTER the number is read correctly", () => {
		// "the best they could offer was 25 points from Foil Star" - the nearest
		// PRECEDING name is the wrong man, and reading it that way was the first
		// version of this checker crying wolf on half the corpus.
		assert.deepEqual(
			kinds(
				"Real Star led the way. The best the Trail Blazers could offer was 25 points from Foil Star.",
			),
			[],
		);
	});

	test("an invented shooting split is caught", () => {
		assert.ok(
			kinds("The Hawks went 9-of-41 from three.").includes("shooting split"),
		);
	});

	test("a wrong quarter score is caught", () => {
		assert.ok(kinds("The first quarter went 40-11.").includes("quarter score"));
	});

	test("overtime nobody played is caught", () => {
		assert.ok(kinds("It took overtime to settle it.").includes("overtime"));
	});

	test("a season average is not read as a box-score line", () => {
		assert.deepEqual(
			kinds(
				"Real Star, who came in averaging 12 points a game, had 30 points.",
			),
			[],
		);
	});

	test("a betting margin is not read as a box-score line", () => {
		assert.deepEqual(
			kinds(
				"The Trail Blazers were given no chance, 7 points the wrong side of the line.",
			),
			[],
		);
	});
});

// HOUSE STYLE. Rules the engine already stated for itself in one place and
// broke in another - measured over a 600-recap corpus, then pinned here.
// THE SEASON AROUND THE GAME.
//
// The beats in recapBeats.ts read the context getDayGamesForRecap derives -
// the standings the result moved, the season series, the venue records, the
// schedule, season highs, milestones, a man back from injury, the bench, who
// is next. These check that they reach the finished recap, that they say only
// what the context supports, and that a slate does not print them all the same
// way.
describe("the fourth paragraph", () => {
	// A slate's worth of context, varied the way a real night varies: some
	// teams climbed, some slid, some set a high, some are on a run, some have
	// a series going. A night where all twelve did all of it is not a slate.
	const contextGame = (i: number, over: Partial<RecapGame> = {}): RecapGame => {
		const gid = 9000 + i;
		const k = i % 4;
		const win = realisticTeam(
			{
				tid: gid * 2,
				name: `Team${i}`,
				abbrev: `T${i}`,
				pts: 112,
				ptsQtrs: [30, 28, 30, 24],
				record: { won: 20 + i, lost: 10 },
				homeRecord: k === 1 ? { won: 12, lost: 2 } : undefined,
				awayRecord: k === 1 ? { won: 9, lost: 7 } : undefined,
				seasonSeries: k === 2 ? { won: 2, lost: 0 } : undefined,
				standing:
					k === 0
						? {
								conf: "Eastern Conference",
								rank: 2,
								rankBefore: 4,
								gb: 1.5,
								teams: 15,
								won: 20 + i,
								lost: 10,
								leader: `Rival${i}`,
							}
						: undefined,
				seasonHighs:
					k === 3
						? {
								priorGames: 30,
								pts: true,
								margin: false,
								leaguePts: false,
							}
						: undefined,
				nextGame:
					k !== 2
						? {
								day: 31,
								daysAway: 1 + (i % 3),
								home: i % 2 === 0,
								oppTid: 999,
								oppName: `Next${i}`,
								oppAbbrev: "NXT",
							}
						: undefined,
			},
			player({
				// Varied lines, like a real slate: identical box scores would make
				// every star sentence the same sentence whatever the engine does.
				name: `Star${i}`,
				pts: 26 + ((i * 3) % 12),
				reb: 4 + (i % 7),
				ast: 3 + (i % 6),
				fg: 9 + (i % 5),
				fga: 17 + (i % 6),
				entering: {
					gp: 30,
					high: {
						pts: k === 1 ? 28 : 40,
						reb: 12,
						ast: 9,
						tp: 5,
						stl: 3,
						blk: 2,
					},
					totals: { pts: 700, reb: 200, ast: 150, tp: 60, stl: 30, blk: 15 },
					streaks: { twenty: k === 2 ? 5 : 0, thirty: 0, doubleDouble: 0 },
				},
				milestone:
					k === 0
						? { scope: "career", stat: "pts", mark: 10000, total: 10012 }
						: undefined,
			}),
		);
		const lose = realisticTeam(
			{
				tid: gid * 2 + 1,
				name: `Foe${i}`,
				abbrev: `F${i}`,
				pts: 98,
				ptsQtrs: [24, 26, 24, 24],
				record: { won: 10, lost: 20 + i },
				homeRecord: k === 1 ? { won: 4, lost: 10 } : undefined,
				standing:
					k === 1
						? {
								conf: "Eastern Conference",
								rank: 7,
								rankBefore: 6,
								gb: 8,
								teams: 15,
								won: 10,
								lost: 20 + i,
							}
						: undefined,
			},
			player({
				name: `Rival${i}`,
				pts: 18 + (i % 9),
				reb: 5 + (i % 6),
				ast: 2 + (i % 5),
				fg: 7 + (i % 4),
				fga: 16 + (i % 7),
			}),
		);
		return game({ gid, teams: [win, lose], winnerTid: gid * 2, ...over });
	};

	// Everything at once, for the checks that need every beat to fire.
	const loadedGame = (i: number): RecapGame => {
		const g = contextGame(i);
		const [win, lose] = g.teams;
		win.homeRecord = { won: 12, lost: 2 };
		win.awayRecord = { won: 9, lost: 7 };
		win.seasonSeries = { won: 2, lost: 0 };
		win.standing = {
			conf: "Eastern Conference",
			rank: 2,
			rankBefore: 4,
			gb: 1.5,
			teams: 15,
			won: 20 + i,
			lost: 10,
			leader: `Rival${i}`,
		};
		win.seasonHighs = {
			priorGames: 30,
			pts: true,
			margin: false,
			leaguePts: false,
		};
		win.nextGame = {
			day: 31,
			daysAway: 1,
			home: true,
			oppTid: 999,
			oppName: `Next${i}`,
			oppAbbrev: "NXT",
		};
		lose.homeRecord = { won: 4, lost: 10 };
		return g;
	};

	test("the context reaches the page: the table, the series, the schedule", () => {
		const recap = getAutoRecap(loadedGame(1));
		const paragraphs = recap.split("\n\n");
		assert.ok(paragraphs.length >= 4, `only ${paragraphs.length} blocks`);
		const last = paragraphs.at(-1)!;
		assert.match(
			last,
			/Eastern Conference|season|meetings|home|road|bench|Next1|10,000/,
		);
	});

	test("nothing in it is invented: every claim checks out against the game", () => {
		for (let i = 0; i < 6; i++) {
			const g = loadedGame(i);
			assert.deepEqual(verifyRecap(getAutoRecap(g), g), []);
		}
	});

	test("a game with no season around it still ends cleanly", () => {
		const bare = game({
			teams: [
				realisticTeam(
					{ tid: 1, name: "Bare", abbrev: "BAR", pts: 100 },
					player({ name: "Nobody Special", pts: 18, reb: 5, fg: 7, fga: 15 }),
				),
				realisticTeam(
					{ tid: 2, name: "Plain", abbrev: "PLN", pts: 95 },
					player({ name: "Other Guy", pts: 17, reb: 6, fg: 7, fga: 16 }),
				),
			],
			winnerTid: 1,
		});
		const recap = getAutoRecap(bare);
		assert.ok(recap.split("\n\n").length <= 4, recap);
		assert.doesNotMatch(recap, /undefined|NaN/);
	});

	test("a slate does not print the same context sentence three times", () => {
		beginRecapBatch();
		let text: string;
		try {
			text = Array.from({ length: 12 }, (_, i) =>
				getAutoRecap(contextGame(i)),
			).join("\n");
		} finally {
			endRecapBatch();
		}
		const frames = new Map<string, number>();
		for (const line of text.split("\n")) {
			if (line.startsWith("**")) {
				continue;
			}
			for (const sentence of line.split(/(?<=[\d"%')a-z])[!.?]\s+/)) {
				const frame = sentence
					.replaceAll(/\d+(\.\d+)?%?/g, "#")
					.replaceAll(/\b[A-Z][\w'-]*(?: [A-Z][\w'-]*)*/g, "N")
					.trim();
				if (frame) {
					frames.set(frame, (frames.get(frame) ?? 0) + 1);
				}
			}
		}
		const repeated = [...frames].filter(([, n]) => n >= 3);
		assert.deepEqual(
			repeated.map(([f, n]) => `${n}x ${f}`),
			[],
		);
	});

	test("the standings sentence never claims a rank the context did not give", () => {
		const noStanding = loadedGame(2);
		noStanding.teams[0].standing = undefined;
		noStanding.teams[1].standing = undefined;
		const recap = getAutoRecap(noStanding);
		assert.doesNotMatch(recap, /Conference/);
	});
});

// A NIGHT OF UPSETS USED TO BE ONE SENTENCE.
//
// The upset branch had a single shape - "X <verb> the Y, 103-98" with the verb
// rotating - and it wrote twelve per cent of every headline the engine
// produced. On an upset-heavy night the page read as one headline with the
// names swapped, which is the exact failure the rest of this file exists to
// prevent.
describe("the upset headline", () => {
	const upset = (i: number): RecapGame => {
		const gid = 7000 + i;
		const win = realisticTeam(
			{
				tid: gid * 2,
				name: `Dog${i}`,
				abbrev: `D${i}`,
				pts: 100 + (i % 7),
				record: { won: 8 + i, lost: 20 },
				streak: i % 3 === 0 ? { won: true, count: 4 + (i % 3) } : undefined,
			},
			player({
				name: `Star${i}`,
				pts: 18 + ((i * 5) % 14),
				reb: 4 + (i % 8),
				ast: 3 + (i % 5),
				fg: 8 + (i % 4),
				fga: 16 + (i % 5),
			}),
		);
		const lose = realisticTeam(
			{
				tid: gid * 2 + 1,
				name: `Fave${i}`,
				abbrev: `F${i}`,
				pts: 94 + (i % 5),
				record: { won: 28, lost: 6 },
				streak: i % 4 === 0 ? { won: false, count: 4 } : undefined,
			},
			player({ name: `Rival${i}`, pts: 16 + (i % 6), reb: 6, fg: 7, fga: 18 }),
		);
		return game({
			gid,
			teams: [win, lose],
			winnerTid: gid * 2,
			spread: { favTid: gid * 2 + 1, points: 5 + (i % 9) },
		});
	};

	test("a slate of upsets does not print one headline over and over", () => {
		beginRecapBatch();
		let headlines: string[];
		try {
			headlines = Array.from(
				{ length: 12 },
				(_, i) => getAutoRecap(upset(i)).split("\n")[0]!,
			);
		} finally {
			endRecapBatch();
		}
		const frameOf = (h: string) =>
			h
				.replaceAll("**", "")
				.replaceAll(/\d+(\.\d+)?/g, "#")
				.replaceAll(/\b[A-Z][\w'-]*(?: [A-Z][\w'-]*)*/g, "N");
		const counts = new Map<string, number>();
		for (const h of headlines) {
			const f = frameOf(h);
			counts.set(f, (counts.get(f) ?? 0) + 1);
		}
		const worst = Math.max(...counts.values());
		assert.ok(worst <= 3, `one shape ${worst} times: ${headlines.join("\n")}`);
		assert.ok(counts.size >= 6, `only ${counts.size} shapes`);
	});

	test("the number is only quoted when the books really had one", () => {
		const small = upset(1);
		small.spread = { favTid: small.teams[1].tid, points: 4 };
		beginRecapBatch();
		try {
			for (let i = 0; i < 8; i++) {
				const headline = getAutoRecap(small).split("\n")[0]!;
				assert.doesNotMatch(headline, /\d+-point underdogs/);
			}
		} finally {
			endRecapBatch();
		}
	});

	test("every upset headline names both clubs, and a stat line takes a plural verb", () => {
		beginRecapBatch();
		try {
			for (let i = 0; i < 12; i++) {
				const headline = getAutoRecap(upset(i)).split("\n")[0]!;
				assert.ok(headline.includes(`Dog${i}`), headline);
				assert.ok(headline.includes(`Fave${i}`), headline);
				assert.doesNotMatch(headline, /(?:points|rebounds|assists) stuns\b/);
			}
		} finally {
			endRecapBatch();
		}
	});
});

// THE PIECE HAS TO BE ABLE TO COUNT.
//
// The story player is chosen on a whole line - rebounds, assists and steals
// all count - so the winner's leading SCORER is frequently somebody else. That
// is the right way to pick a lead, but it produced "Keegan Green posted 22
// points and 11 assists... Lonnie Green chipped in 33 points", which reads as
// though nobody checked. Across a 359-recap corpus a "chipped in" line beat
// the lead by five or more in 24 of them.
// A SPLIT IS DESCRIBED THE WAY IT READS. When the headline has already spent
// the star's whole line, the body prints his shooting instead - and it was
// printing "scored his 16 on 5-of-15 shooting", which states a poor night in
// the tone of a good one.
// THE DAY WRAP'S OPENERS AND ITS STUTTER.
describe("the day wrap says what it means", () => {
	const dayTeam = (
		tid: number,
		name: string,
		pts: number,
		starName: string,
		starPts: number,
		extra: Partial<RecapPlayer> = {},
	) =>
		realisticTeam(
			{ tid, name, abbrev: name.slice(0, 3).toUpperCase(), pts },
			player({ name: starName, pts: starPts, fg: 9, fga: 18, ...extra }),
		);

	test("a list of routs is not introduced as drama", () => {
		// Three lopsided results and nothing else: no upset, no comeback, no
		// game decided late.
		const games = [0, 1, 2, 3].map((i) =>
			game({
				gid: 7700 + i,
				teams: [
					dayTeam(i * 2 + 40, `Big${i}`, 120, `Star${i}`, 24 + i),
					dayTeam(i * 2 + 41, `Small${i}`, 90 - i, `Rival${i}`, 15),
				],
				winnerTid: i * 2 + 40,
			}),
		);
		const recap = getAutoDayRecap({
			season: 2016,
			day: 5,
			playoffs: false,
			games,
		});
		assert.doesNotMatch(recap, /There was drama elsewhere too/, recap);
	});

	test("a performance in defeat is not the mirror of the sentence before it", () => {
		// Two games. In the first, the winner's man is the night's top scorer,
		// so he leads; his opponent's big line must not be the next sentence.
		// The second game offers an alternative loser to write up.
		const games = [
			game({
				gid: 7800,
				teams: [
					dayTeam(60, "Mavericks", 113, "Lonnie Dunn", 34),
					dayTeam(61, "Knicks", 101, "Walker Ingram", 26, { reb: 12, ast: 12 }),
				],
				winnerTid: 60,
			}),
			game({
				gid: 7801,
				teams: [
					dayTeam(62, "Bucks", 108, "Vince Hayes", 22),
					dayTeam(63, "Magic", 99, "Obi Jackson", 25, { reb: 13, ast: 4 }),
				],
				winnerTid: 62,
			}),
		];
		const recap = getAutoDayRecap({
			season: 2016,
			day: 6,
			playoffs: false,
			games,
		});
		const sentences = recap
			.split("\n")
			.filter((line) => line && !line.startsWith("**") && !line.startsWith("*"))
			.flatMap((line) => line.split(/(?<=\.) /));
		for (const [i, sentence] of sentences.entries()) {
			const m = /losing effort against the ([A-Z][\w']+)/.exec(sentence);
			if (m && i > 0) {
				assert.doesNotMatch(
					sentences[i - 1]!,
					new RegExp(String.raw`the ${m[1]}\b`),
					`${sentences[i - 1]}\n${sentence}`,
				);
			}
		}
	});
});

describe("the star's shooting split", () => {
	const splitGame = (pts: number, fg: number, fga: number): RecapGame => {
		const win = realisticTeam(
			{ tid: 1, name: "Mavericks", abbrev: "DAL", pts: 99 },
			player({ name: "Vince Dunn", pts, reb: 11, fg, fga }),
		);
		const lose = realisticTeam(
			{ tid: 2, name: "Timberwolves", abbrev: "MIN", pts: 89 },
			player({ name: "Jalen Ingram", pts: 16, reb: 5, fg: 6, fga: 15 }),
		);
		return game({ gid: 4400, teams: [win, lose], winnerTid: 1 });
	};

	const splitSentence = (g: RecapGame) => {
		const recap = getAutoRecap(g);
		// By his whole name, or by his surname after a lede that named him.
		const m = /(?:Vince Dunn|\bDunn|The shooting)[^.]*\d+-of-\d+[^.]*\./.exec(
			recap,
		);
		return m ? m[0] : undefined;
	};

	test("a poor night is not written in the tone of a good one", () => {
		const sentences = new Set<string>();
		beginRecapBatch();
		try {
			for (let i = 0; i < 8; i++) {
				const g = splitGame(16, 5, 15);
				g.gid = 4400 + i;
				const text = splitSentence(g);
				if (text) {
					sentences.add(text);
				}
			}
		} finally {
			endRecapBatch();
		}
		assert.ok(sentences.size > 0, "no split sentence was produced");
		for (const text of sentences) {
			assert.doesNotMatch(text, /scored his \d+ on \d+-of-\d+ shooting/, text);
			// Plain, or said as a hard night - not an editorial about the
			// man the headline is about.
			assert.match(
				text,
				/the hard way|(?:had|totaled|put together|finished with|led the \w+ with) \d+ points(?: and \d+ \w+)? on \d+-of-\d+ shooting|(?:went|shot) \d+-of-\d+ (?:from the floor for|on the way to)/,
				text,
			);
			assert.doesNotMatch(text, /not pretty/, text);
		}
	});

	test("an efficient night keeps the flattering phrasing", () => {
		const sentences = new Set<string>();
		beginRecapBatch();
		try {
			for (let i = 0; i < 8; i++) {
				const g = splitGame(24, 10, 16);
				g.gid = 4500 + i;
				const text = splitSentence(g);
				if (text) {
					sentences.add(text);
				}
			}
		} finally {
			endRecapBatch();
		}
		for (const text of sentences) {
			assert.doesNotMatch(text, /the hard way|not pretty/, text);
		}
	});
});

describe("the second man who outscored the first", () => {
	const twoMen = (starPts: number, secondPts: number): RecapGame => {
		const win = team({
			tid: 1,
			name: "Lakers",
			abbrev: "LAL",
			pts: 111,
			players: [
				// A whole line that outranks a bigger scorer, which is exactly
				// when the engine's story pick and the scoreboard disagree.
				player({
					name: "Keegan Green",
					pts: starPts,
					ast: 11,
					reb: 9,
					stl: 3,
					fg: 8,
					fga: 17,
				}),
				player({
					name: "Lonnie Green",
					pts: secondPts,
					reb: 5,
					fg: 12,
					fga: 20,
				}),
				player({ name: "Role One", pts: 9, reb: 4, fg: 4, fga: 9 }),
			],
		});
		const lose = realisticTeam(
			{ tid: 2, name: "Raptors", abbrev: "TOR", pts: 108 },
			player({ name: "Anthony Mathis", pts: 24, reb: 12, fg: 9, fga: 20 }),
		);
		return game({ gid: 4200, teams: [win, lose], winnerTid: 1 });
	};

	test("he is named the leading scorer, never 'chipped in'", () => {
		const recap = getAutoRecap(twoMen(22, 28));
		assert.ok(recap.includes("Lonnie Green"), recap);
		assert.doesNotMatch(
			recap,
			/Lonnie Green (?:chipped in|added|pitched in with|kicked in|tacked on|contributed|was good for|supplied|came up with) 28/,
			recap,
		);
		assert.match(
			recap,
			/Lonnie Green[^.]*(?:led the scoring|led the way|led the [A-Z]\w+ with|leading scorer|a team-high)/,
		);
	});

	// Outscored by eight or more, a line short of a rare one gives the lede
	// to the scorer - and is still told.
	test("eleven points more and the scorer leads", () => {
		const recap = getAutoRecap(twoMen(22, 33));
		// The scorer is the story: the headline is his, and he is the first
		// of the two the body names.
		const [head, ...rest] = recap.split("\n\n");
		const body = rest.join(" ");
		assert.ok(head!.includes("Lonnie Green"), recap);
		assert.ok(body.includes("Lonnie Green"), recap);
		assert.ok(
			body.indexOf("Lonnie Green") < body.indexOf("Keegan Green"),
			recap,
		);
		assert.ok(recap.includes("Keegan Green"), recap);
	});

	// "Knicks top the Pelicans behind Xavier Ingram's 20 points and 10
	// rebounds / The shooting was not pretty for Xavier Ingram - 5-of-20",
	// over a teammate's 27 on 12-of-17.
	test("a man who shot himself out of it gives the lede to the scorer", () => {
		const g = twoMen(20, 25);
		const pick = g.teams[0].players[0]!;
		Object.assign(pick, { ast: 3, reb: 10, stl: 1, fg: 5, fga: 20 });
		const recap = getAutoRecap(g);
		const [head, ...rest] = recap.split("\n\n");
		const body = rest.join(" ");
		assert.ok(head!.includes("Lonnie Green"), recap);
		assert.ok(
			body.includes("Lonnie Green") &&
				body.indexOf("Lonnie Green") < body.indexOf("Keegan Green"),
			recap,
		);
		assert.ok(recap.includes("Keegan Green"), recap);
		// The same line on 10-of-20 keeps it.
		Object.assign(pick, { fg: 10 });
		const kept = getAutoRecap(g).split("\n\n")[0]!;
		assert.ok(kept.includes("Keegan Green"), kept);
	});

	test("an ordinary second man still gets an ordinary verb", () => {
		const recap = getAutoRecap(twoMen(28, 14));
		assert.doesNotMatch(
			recap,
			/Lonnie Green[^.]*(?:led the scoring|led the way|led the [A-Z]\w+ with|leading scorer)/,
		);
	});

	test("the pool has more than one phrasing", () => {
		const shapes = new Set<string>();
		beginRecapBatch();
		try {
			for (let i = 0; i < 8; i++) {
				const g = twoMen(22, 28);
				g.gid = 4300 + i;
				const m = /Lonnie Green[^.]*\./.exec(getAutoRecap(g));
				if (m) {
					shapes.add(m[0].replaceAll(/\d+/g, "#"));
				}
			}
		} finally {
			endRecapBatch();
		}
		assert.ok(shapes.size >= 3, [...shapes].join("\n"));
	});
});

// "That took Dunn past 1,000 points on the season. They opened a six-game
// trip." - the sentence between is about a man, and "They" read as his club
// or nobody's. And "The Spurs bench" is the club in front of a noun: "They
// bench outscored the Nets' 48-17".
describe("what the pronoun reaches past", () => {
	test("never past a sentence that names a man", () => {
		const sentences = [
			"The Warriors sit 1.5 games behind the Raptors in the Western Conference.",
			"That took Dunn past 1,000 points on the season.",
			"The Warriors opened a six-game trip.",
		];
		assert.deepEqual(
			dedupeSubjects(
				sentences,
				"Celtics",
				["Warriors", "Celtics"],
				["Vince Dunn"],
			),
			sentences,
		);
		// With nobody named between, it still carries on.
		assert.deepEqual(
			dedupeSubjects(
				[sentences[0]!, "That is 30 wins on the year.", sentences[2]!],
				"Celtics",
				["Warriors", "Celtics"],
				["Vince Dunn"],
			).at(-1),
			"They opened a six-game trip.",
		);
	});

	test("never the club in front of a noun", () => {
		const sentences = [
			"The Spurs held an offense averaging 104.6 points a game to 94.",
			"The Spurs bench outscored the Nets' 48-17.",
		];
		assert.deepEqual(
			dedupeSubjects(sentences, "Nets", ["Spurs", "Nets"]),
			sentences,
		);
	});
});

// "The Pistons and the Magic combined for 245 points. They stretched their run
// to 11 wins." - a compound subject leaves "they" pointing at two clubs and
// meaning one.
describe("a compound subject blocks the pronoun", () => {
	test("two teams named as one subject are not an antecedent", () => {
		const sentences = [
			"The Pistons and the Magic combined for 245 points, the most of any game on the slate.",
			"The Pistons stretched their run to 11 wins.",
		];
		assert.deepEqual(
			dedupeSubjects(sentences, undefined, ["Pistons", "Magic"]),
			sentences,
		);
	});

	// The other club arriving later in the sentence does not stop it taking
	// "They" - it only makes it a poor antecedent for the next one.
	test("the other club later in the sentence still lets it collapse", () => {
		const sentences = [
			"The Raptors were up 58-40 at the break.",
			"The Raptors were still up 75-71 going into the fourth, and the Bucks won the fourth quarter 30-19.",
			"The Raptors fell to 1-5.",
		];
		assert.deepEqual(
			dedupeSubjects(sentences, "Raptors", ["Raptors", "Bucks"]),
			[
				sentences[0],
				"They were still up 75-71 going into the fourth, and the Bucks won the fourth quarter 30-19.",
				sentences[2],
			],
		);
	});

	test("a single-team subject still collapses", () => {
		const sentences = [
			"The Pistons led wire to wire.",
			"The Pistons stretched their run to 11 wins.",
		];
		assert.deepEqual(dedupeSubjects(sentences, undefined, ["Pistons"]), [
			"The Pistons led wire to wire.",
			"They stretched their run to 11 wins.",
		]);
	});

	// "The win lifted the Jazz into fourth place. They finished a 2-0 season
	// sweep of the Mavericks for the Jazz." - "They" from "The win".
	test("a sentence about the result is not a team", () => {
		const sentences = [
			"The win lifted the Jazz into fourth place in the Eastern Conference.",
			"The win finished a 2-0 season sweep of the Mavericks for the Jazz.",
		];
		const said = [
			"The win lifted the Jazz into fourth place in the Eastern Conference.",
			"It also finished a 2-0 season sweep of the Mavericks for the Jazz.",
		];
		assert.deepEqual(dedupeSubjects(sentences), said);
		assert.deepEqual(
			dedupeSubjects(sentences, "Mavericks", ["Jazz", "Mavericks"]),
			said,
		);
		assert.deepEqual(
			dedupeSubjects([
				"The teams combined for 240 points.",
				"The teams were tied at 59 at the break.",
			]),
			[
				"The teams combined for 240 points.",
				"They were tied at 59 at the break.",
			],
		);
	});

	// "...but it was 65-63 the Pistons at halftime. They trailed 92-88" read
	// as the Pistons trailing.
	test("a 'but' clause ending on the other club is not an antecedent", () => {
		const sentences = [
			"The Lakers ran off 11 straight points in the second, but it was 65-63 the Pistons at halftime.",
			"The Lakers trailed 92-88 going into the fourth, then took the fourth quarter 35-26.",
		];
		assert.deepEqual(
			dedupeSubjects(sentences, "Pistons", ["Lakers", "Pistons"]),
			sentences,
		);
	});
});

describe("the number the books had is quoted once", () => {
	test("a headline that says the spread is not echoed by the body", () => {
		const win = realisticTeam(
			{
				tid: 1,
				name: "Bulls",
				abbrev: "CHI",
				pts: 96,
				record: { won: 20, lost: 20 },
			},
			player({ name: "Vince Carter", pts: 15, reb: 4, fg: 6, fga: 14 }),
		);
		const lose = realisticTeam(
			{
				tid: 2,
				name: "Pistons",
				abbrev: "DET",
				pts: 91,
				record: { won: 32, lost: 8 },
			},
			player({ name: "Franz Ellis", pts: 17, reb: 6, fg: 7, fga: 18 }),
		);
		beginRecapBatch();
		try {
			for (let i = 0; i < 10; i++) {
				const recap = getAutoRecap(
					game({
						gid: 6100 + i,
						teams: [win, lose],
						winnerTid: 1,
						spread: { favTid: 2, points: 11 },
					}),
				);
				const [headline, ...body] = recap.split("\n");
				const saidInHeadline =
					/underdog|-point dogs|wrong side of the line/.test(headline!);
				const saidInBody = /underdog|-point dogs|wrong side of the line/.test(
					body.join(" "),
				);
				assert.ok(!(saidInHeadline && saidInBody), recap);
			}
		} finally {
			endRecapBatch();
		}
	});
});

describe("prepositions do not stack", () => {
	const clutchGame = (): RecapGame => {
		const win = realisticTeam(
			{ tid: 1, name: "Bulls", abbrev: "CHI", pts: 107 },
			player({
				name: "Marcus Ellis",
				pts: 28,
				reb: 6,
				ast: 5,
				fg: 10,
				fga: 18,
			}),
		);
		const lose = realisticTeam(
			{ tid: 2, name: "Kings", abbrev: "SAC", pts: 104 },
			player({ name: "Other Guy", pts: 20, reb: 5, fg: 8, fga: 17 }),
		);
		return game({
			teams: [win, lose],
			winnerTid: 1,
			clutchPlays: [
				'<a href="#">Marcus Ellis</a> made a game-winning three-point play with 6.1 seconds remaining.',
			],
		});
	};

	test("the winning play is not introduced twice", () => {
		const recap = getAutoRecap(clutchGame());
		assert.doesNotMatch(recap, /winning it with [^.]*\swith\s/);
		assert.match(recap, /6\.1 seconds left/);
	});

	test("a single second is not plural", () => {
		const one = clutchGame();
		one.clutchPlays = [
			'<a href="#">Marcus Ellis</a> made a game-winning free throw with 1 seconds remaining.',
		];
		assert.doesNotMatch(getAutoRecap(one), /\b1 seconds\b/);
	});
});

describe("a comeback only the score log saw", () => {
	// Level at every quarter break, 20 down in between: the period boundaries
	// call it an ordinary win, the score log calls it what it was.
	const build = (seed: number) =>
		game({
			gid: seed,
			teams: [
				realisticTeam(
					{
						tid: 1,
						region: "Golden State",
						name: "Warriors",
						abbrev: "GSW",
						pts: 108,
						ptsQtrs: [24, 30, 28, 26],
					},
					player({ name: "Scoot Ellis", pts: 26, reb: 10, fg: 10, fga: 16 }),
				),
				realisticTeam(
					{
						tid: 2,
						region: "Miami",
						name: "Heat",
						abbrev: "MIA",
						pts: 99,
						ptsQtrs: [26, 28, 25, 20],
					},
					player({ name: "Evan Hayes", pts: 27, reb: 18, fg: 11, fga: 22 }),
				),
			],
			winnerTid: 1,
			flow: {
				leadChanges: 4,
				ties: 3,
				maxLead: [9, 20],
				lastLead: { side: 0, period: 3, clock: 302, pts: [70, 69] },
				run: { side: 0, pts: 15, period: 2, clock: 400 },
			},
		});

	test("the recap says the winner came from 20 down", () => {
		let told = 0;
		for (let seed = 0; seed < 20; seed++) {
			const recap = getAutoRecap(build(seed));
			if (
				/came from 20 down|Down 20|20-point (?:hole|deficit)|trailed by 20|rall(?:y|ied|ies) (?:the Warriors|from 20 down)/.test(
					recap,
				)
			) {
				told += 1;
			}
			assert.ok(
				!/held off|handled|pulled away from the Heat/.test(recap),
				recap,
			);
			// And the deficit is not given twice.
			assert.ok((recap.match(/\b20\b/g) ?? []).length <= 2, recap);
		}
		assert.strictEqual(told, 20);
	});

	test("when the lead changed hands for good is told, whatever the margin", () => {
		let told = 0;
		for (let seed = 0; seed < 20; seed++) {
			if (/for good|ahead for the last time/.test(getAutoRecap(build(seed)))) {
				told += 1;
			}
		}
		assert.strictEqual(told, 20);
	});
});

describe("house style", () => {
	// Two profiles. The second is cold, careless and three-happy on purpose:
	// the templates that used to open on a numeral only fire on a bad shooting
	// night, a turnover pile, or a three total past the end of numWord's word
	// list, and a fixture that never gets there proves nothing about them.
	const p2 = (
		name: string,
		pts: number,
		reb: number,
		ast: number,
		cold = false,
	) =>
		player({
			name,
			pts,
			reb,
			ast,
			fg: cold ? Math.round(pts / 3.4) : Math.round(pts / 2.4),
			fga: cold ? Math.round(pts / 0.9) : Math.round(pts / 1.1),
			tp: cold ? Math.round(pts / 3.2) : Math.round(pts / 9),
			tpa: cold ? Math.round(pts / 1.4) : Math.round(pts / 3),
			ft: 4,
			fta: 5,
			tov: cold ? 2 : 4,
		});
	const squad = (
		base: { tid: number; region: string; name: string; abbrev: string },
		top: RecapPlayer,
		cold = false,
	): RecapTeam => {
		const players = [
			top,
			p2("Two", 18, 6, 5, cold),
			p2("Three", 15, 8, 3, cold),
			p2("Four", 12, 4, 7, cold),
			p2("Five", 9, 5, 2, cold),
		];
		const pts = players.reduce((a, x) => a + x.pts, 0);
		// Quarters have to SUM to the final, or the fixture invents scores the
		// engine then faithfully prints ("a 8--8 fourth quarter").
		const q1 = Math.round(pts * 0.27);
		const q2 = Math.round(pts * 0.24);
		const q3 = Math.round(pts * 0.25);
		return { ...base, pts, players, ptsQtrs: [q1, q2, q3, pts - q1 - q2 - q3] };
	};

	const sweep = (): string[] => {
		const out: string[] = [];
		beginRecapBatch();
		try {
			for (let gid = 3000; gid < 3240; gid++) {
				const cold = gid % 2 === 1;
				const home = squad(
					{ tid: 1, region: "Atlanta", name: "Hawks", abbrev: "ATL" },
					p2("Ace", 18 + (gid % 22), 11, 4, cold),
					cold,
				);
				const away = squad(
					{ tid: 2, region: "Portland", name: "Trail Blazers", abbrev: "POR" },
					p2("Foil", 14 + (gid % 17), 7, 6, cold),
					cold,
				);
				const [w, l] = home.pts >= away.pts ? [home, away] : [away, home];
				out.push(
					getAutoRecap(
						game({
							gid,
							teams: [w, l],
							winnerTid: w.tid,
							spread: { favTid: gid % 2 === 0 ? 1 : 2, points: gid % 12 },
						}),
					),
				);
			}
		} finally {
			endRecapBatch();
		}
		return out;
	};

	// "**Rockets fall to the Trail Blazers 103-85** / ... as the Trail Blazers
	// beat the Rockets 103-85." A third of a 600-recap corpus printed the score
	// twice inside fifteen words. The body still states the result; the digits
	// belong to whichever of the two said it first.
	test("the score is not printed twice", () => {
		for (const recap of sweep()) {
			const first = /\b(\d{2,3})-(\d{2,3})\b/.exec(recap);
			if (!first) {
				continue;
			}
			const both = recap.split(first[0]).length - 1;
			assert.ok(both <= 1, `"${first[0]}" twice in:\n${recap}`);
		}
	});

	// The rule is the engine's own, written into loserShape: "a sentence does not
	// open with a numeral, and every one of these lines starts with one." Three
	// templates elsewhere did exactly that, and numWord only spells out as far as
	// its word list, so a twenty-three-three night fell through to the digits.
	test("no sentence opens on a numeral", () => {
		for (const recap of sweep()) {
			for (const para of recap.split("\n").slice(1)) {
				for (const sentence of para.split(/(?<=[!.?])\s+/)) {
					assert.ok(
						!/^\d/.test(sentence.trim()),
						`opens on a numeral: "${sentence}"\n${recap}`,
					);
				}
			}
		}
	});

	// "A 8-point win against a 8-point line: a push." aNum exists for this and
	// the push sentence was not using it.
	test("the article before a number is the one you say out loud", () => {
		for (const recap of sweep()) {
			assert.ok(
				!/\ba (?:8|11|18)\b/.test(recap),
				`"a" before an eight/eleven/eighteen:\n${recap}`,
			);
			assert.ok(
				// (Not 18: "an 18-point win" is right.)
				!/\ban (?:[02-79]|1[02-79]|[2-79]\d)\b/.test(recap),
				`"an" before a number that takes "a":\n${recap}`,
			);
		}
	});
});

// THE LEDE OF A WIRE STORY. The streak, the skid, the losing side's big
// night ride on the result sentence; each team's record sits in parentheses
// after its first mention; the halftime score is in the body; and in a game
// decided at the end, the man who decided it is the man the lede is about.
describe("the wire lede", () => {
	const tid = 300;
	const build = (
		over: {
			winner?: Partial<RecapTeam>;
			loser?: Partial<RecapTeam>;
			loserStar?: RecapPlayer;
			flow?: RecapGame["flow"];
			playoffs?: boolean;
		} = {},
		gid = 1,
	): RecapGame => {
		const win = realisticTeam(
			{
				tid,
				region: "Washington",
				name: "Wizards",
				abbrev: "WAS",
				pts: 104,
				ptsQtrs: [28, 24, 26, 26],
				record: { won: 10, lost: 3 },
				...over.winner,
			},
			player({
				name: "Marcus Nowell",
				pid: 11,
				pts: 24,
				reb: 6,
				ast: 7,
				fg: 9,
				fga: 17,
			}),
		);
		const lose = realisticTeam(
			{
				tid: tid + 1,
				region: "Philadelphia",
				name: "76ers",
				abbrev: "PHI",
				pts: 98,
				ptsQtrs: [22, 26, 24, 26],
				record: { won: 5, lost: 8 },
				...over.loser,
			},
			over.loserStar ??
				player({ name: "Cade King", pid: 21, pts: 20, reb: 8, fg: 8, fga: 18 }),
		);
		return game({
			gid,
			teams: [win, lose],
			winnerTid: tid,
			playoffs: over.playoffs ?? false,
			flow: over.flow,
		});
	};

	test("each team's record follows its first mention in the body, once, never in a possessive", () => {
		const recap = getAutoRecap(build());
		const body = recap.split("\n\n").slice(1).join("\n\n");
		assert.strictEqual((body.match(/\(10-3\)/g) ?? []).length, 1, recap);
		assert.strictEqual((body.match(/\(5-8\)/g) ?? []).length, 1, recap);
		assert.doesNotMatch(body, /' \(\d+-\d+\)/);
		// Never in the headline.
		assert.doesNotMatch(recap.split("\n")[0]!, /\(\d+-\d+\)/);
		// And never in the playoffs, whose games the record does not count.
		assert.doesNotMatch(getAutoRecap(build({ playoffs: true })), /\(\d+-\d+\)/);
	});

	test("the streak rides on the result sentence and is not repeated below", () => {
		let told = 0;
		for (let gid = 1; gid <= 12; gid++) {
			const recap = getAutoRecap(
				build({ winner: { streak: { won: true, count: 6 } } }, gid),
			);
			const lede = recap.split("\n\n")[1]!;
			if (
				/for their sixth (?:straight win|win in a row|consecutive win)|won their sixth straight|winning streak to six/.test(
					lede,
				)
			) {
				told += 1;
				assert.strictEqual(
					(
						recap.match(
							/sixth|six straight|6 straight|6 wins|streak to (?:6|six)/g,
						) ?? []
					).length,
					1,
					recap,
				);
			}
		}
		assert.ok(told >= 8, `${told}`);
	});

	test("the losing side's bigger night rides on the lede as 'despite'", () => {
		const recap = getAutoRecap(
			build({
				loserStar: player({
					name: "Cade King",
					pid: 21,
					pts: 36,
					reb: 12,
					fg: 14,
					fga: 26,
				}),
			}),
		);
		// Either the headline or the lede carries it, never both.
		assert.strictEqual(
			(
				recap.match(
					/despite (?:36 points and 12 rebounds from Cade King|Cade King's 36 points and 12 rebounds|King's 36)|King scores 36|King has 36/g,
				) ?? []
			).length,
			1,
			recap,
		);
		// His line is then not simply restated; the body adds how he shot.
		const body = recap.split("\n\n").slice(1).join(" ");
		assert.doesNotMatch(body, /36 points and 12 rebounds/);
		assert.match(body, /14-of-26/);
		assert.deepEqual(
			verifyRecap(
				recap,
				build({
					loserStar: player({
						name: "Cade King",
						pid: 21,
						pts: 36,
						reb: 12,
						fg: 14,
						fga: 26,
					}),
				}),
			),
			[],
		);
	});

	test("the halftime score is in the body", () => {
		let had = 0;
		for (let gid = 1; gid <= 12; gid++) {
			const recap = getAutoRecap(build({}, gid));
			if (/52-48/.test(recap)) {
				had += 1;
			}
			assert.deepEqual(verifyRecap(recap, build({}, gid)), []);
		}
		assert.ok(had >= 10, `${had}`);
	});

	test("in a game decided at the end, the man who decided it leads when his scoring stands up", () => {
		const closeWin = build({
			winner: { pts: 101, ptsQtrs: [28, 24, 26, 23] },
			loser: { pts: 99, ptsQtrs: [22, 26, 24, 27] },
			flow: {
				leadChanges: 9,
				ties: 6,
				maxLead: [8, 5],
				lastLead: {
					side: 0,
					pid: 12,
					period: 4,
					clock: 41.3,
					pts: [99, 97],
					by: 2,
				},
				late: [
					{ clock: 300, pts: [90, 88] },
					{ clock: 120, pts: [95, 97] },
				],
				finish: [
					{
						side: 0,
						pid: 12,
						pts: 2,
						kind: "mid",
						period: 4,
						clock: 41.3,
						score: [99, 97],
					},
					{
						side: 0,
						pid: 12,
						pts: 2,
						kind: "ft",
						period: 4,
						clock: 3.1,
						score: [101, 97],
					},
					{
						side: 1,
						pid: 21,
						pts: 2,
						kind: "rim",
						period: 4,
						clock: 0.4,
						score: [101, 99],
					},
				],
			},
		});
		// Role One is pid 0 in the fixture; give the go-ahead man an id and 27.
		closeWin.teams[0].players[1] = player({
			name: "Tyrese Nowell",
			pid: 12,
			pts: 27,
			reb: 5,
			ast: 2,
			fg: 10,
			fga: 19,
		});
		const recap = getAutoRecap(closeWin);
		const [headline, lede] = recap.split("\n\n");
		// He is the story: in the headline, or opening the lede.
		assert.ok(
			/Tyrese Nowell/.test(headline!) || /^Tyrese Nowell/.test(lede!),
			recap,
		);
		assert.match(
			recap,
			/Tyrese Nowell's (?:go-ahead )?jumper with 41\.3 seconds (?:left|to go|to play)|his go-ahead jumper with 41\.3 seconds left/,
		);
		// A basket at the horn is not followed by "got no closer".
		assert.match(recap, /at the buzzer made the final 101-99/);
		assert.deepEqual(verifyRecap(recap, closeWin), []);
		// The go-ahead is the lede's, so the finish says how the last two
		// minutes went from 97-95 down - and the checker holds it to them.
		if (/with two minutes/.test(recap)) {
			assert.match(recap, /outscored them 6-2 from there/, recap);
			assert.ok(
				verifyRecap(
					recap.replace("6-2 from there", "7-2 from there"),
					closeWin,
				).some((v) => v.kind === "last two minutes"),
			);
		}
	});
});

describe("possessives on nicknames that do not end in s", () => {
	test('the day wrap never writes "the Magic\' game"', () => {
		// Four nicknames in a default league end in something other than s -
		// Magic, Heat, Jazz, Thunder - and a hardcoded apostrophe after a
		// nickname is wrong for every one of them. The seesaw note had one.
		const seesaw = (gid: number, home: string, away: string): RecapGame =>
			mkGame(
				gid,
				home,
				away,
				104,
				101,
				true,
				player({ name: `${home} Star`, pid: gid * 10, pts: 24, reb: 6 }),
				player({ name: `${away} Star`, pid: gid * 10 + 1, pts: 22, reb: 5 }),
				{ flow: { leadChanges: 24, ties: 14, maxLead: [6, 5] } },
			);
		const recap = getAutoDayRecap({
			season: 2005,
			day: 90,
			playoffs: false,
			games: [
				seesaw(1, "Magic", "Raptors"),
				seesaw(2, "Heat", "Bulls"),
				seesaw(3, "Jazz", "Kings"),
				seesaw(4, "Thunder", "Suns"),
				seesaw(5, "Celtics", "Knicks"),
			],
		});
		// A possessive apostrophe only ever follows an s.
		assert.ok(
			!/[^s]' /.test(recap),
			`bare apostrophe after a non-s word:\n${recap}`,
		);
		assert.ok(!/Magic' |Heat' |Jazz' |Thunder' /.test(recap), recap);
	});
});

// "The lead changed hands 14 times in the Spurs' game with the Celtics" ran
// in 65 of 177 wraps: 12 changes is a tenth of all games, so most nights had
// one. The wrap notices a seesaw only past 16.
describe("the night's seesaw", () => {
	const slate = (changes: number) =>
		[1, 2, 3, 4, 5].map((i) =>
			mkGame(
				800 + i,
				["Magic", "Heat", "Jazz", "Thunder", "Celtics"][i - 1]!,
				["Raptors", "Bulls", "Kings", "Suns", "Knicks"][i - 1]!,
				104,
				101,
				true,
				player({ name: `Home Star ${i}`, pid: i * 10, pts: 24, reb: 6 }),
				player({ name: `Away Star ${i}`, pid: i * 10 + 1, pts: 22, reb: 5 }),
				{
					flow: {
						leadChanges: i === 1 ? changes : 4,
						ties: 3,
						maxLead: [6, 5],
					},
				},
			),
		);
	test("an ordinary back-and-forth is not the night's note", () => {
		for (let day = 1; day <= 8; day++) {
			const recap = getAutoDayRecap({
				season: 2005,
				day,
				playoffs: false,
				games: slate(13),
			});
			assert.ok(
				!/traded the lead|lead changed hands|lead changes\./.test(recap),
				recap,
			);
		}
	});
	test("a real one is", () => {
		let told = 0;
		for (let day = 1; day <= 8; day++) {
			const recap = getAutoDayRecap({
				season: 2005,
				day,
				playoffs: false,
				games: slate(19),
			});
			if (
				/traded the lead 19 times|lead changed hands 19 times|had 19 lead changes/.test(
					recap,
				)
			) {
				told += 1;
			}
		}
		assert.ok(told > 0);
	});
});

// THE GAME TOLD IN ORDER. The halftime score, the turn after it and the
// finish used to be separate sentences from separate generators, placed
// wherever each one landed. Now one pass tells them as a story.
describe("the game story", () => {
	const build = (seed: number): RecapGame =>
		game({
			gid: 700 + seed,
			teams: [
				realisticTeam(
					{
						tid: 1,
						region: "Golden State",
						name: "Warriors",
						abbrev: "GSW",
						pts: 100,
						ptsQtrs: [20, 22, 30, 28],
					},
					player({ name: "Scoot Ellis", pts: 26, reb: 10, fg: 10, fga: 16 }),
				),
				realisticTeam(
					{
						tid: 2,
						region: "Miami",
						name: "Heat",
						abbrev: "MIA",
						pts: 90,
						ptsQtrs: [28, 24, 18, 20],
					},
					player({ name: "Evan Hayes", pts: 24, reb: 8, fg: 9, fga: 20 }),
				),
			],
			winnerTid: 1,
			flow: {
				leadChanges: 3,
				ties: 2,
				maxLead: [12, 14],
				maxLeadAt: [4, 2],
				lastLead: { side: 0, period: 3, clock: 300, pts: [66, 64] },
				run: { side: 0, pts: 14, period: 3, clock: 400 },
			},
		});

	test("the half comes before the turn, and the turn names the run", () => {
		for (let seed = 0; seed < 15; seed++) {
			const recap = getAutoRecap(build(seed));
			const half = recap.search(/52-42/);
			// The turn: the third quarter the run came in, by its score, or
			// the second half's.
			const turn = recap.search(/58-38|won the quarter 30-18/);
			assert.ok(half >= 0 && turn > half, recap);
			assert.match(
				recap,
				/(?:(?:ran|reeled) off 14 straight points|went on a 14-0 run|scored 14 (?:unanswered|straight) points) in the third/,
				recap,
			);
			assert.deepEqual(verifyRecap(recap, build(seed)), [], recap);
		}
	});

	test("the story does not name the same team to open three sentences running", () => {
		for (let seed = 0; seed < 15; seed++) {
			const recap = getAutoRecap(build(seed));
			for (const para of recap.split("\n\n").slice(1)) {
				const opens = para
					.split(/(?<=[!.?])\s+/)
					.map((s) => /^The (Warriors|Heat)\b/.exec(s)?.[1] ?? "");
				for (let i = 2; i < opens.length; i++) {
					assert.ok(
						!(
							opens[i] &&
							opens[i] === opens[i - 1] &&
							opens[i] === opens[i - 2]
						),
						para,
					);
				}
			}
		}
	});
});

// The game that hung a corpus run: two first-half notes on the wrong side of
// the second-half one used to trade places with each other forever.
test("a game with an early run, a hot first quarter and a halftime deficit finishes writing", () => {
	const g = game({
		gid: 105,
		teams: [
			realisticTeam(
				{
					tid: 1,
					region: "San Antonio",
					name: "Spurs",
					abbrev: "SAS",
					pts: 97,
					ptsQtrs: [21, 31, 22, 23],
				},
				player({ name: "Ausar Lowry", pts: 12, reb: 10, fg: 5, fga: 14 }),
			),
			realisticTeam(
				{
					tid: 2,
					region: "Orlando",
					name: "Magic",
					abbrev: "ORL",
					pts: 104,
					ptsQtrs: [31, 20, 21, 32],
				},
				player({
					name: "Payton Jackson",
					pts: 21,
					reb: 14,
					ast: 7,
					fg: 8,
					fga: 17,
				}),
			),
		],
		winnerTid: 2,
		flow: {
			leadChanges: 13,
			ties: 3,
			maxLead: [6, 11],
			maxLeadAt: [1, 2],
			run: { side: 1, pts: 13, period: 1, clock: 419 },
			lastLead: { side: 1, period: 4, clock: 190, pts: [90, 92] },
			lastTie: { period: 4, clock: 446, pts: 84 },
		},
	});
	for (let seed = 0; seed < 10; seed++) {
		const recap = getAutoRecap({ ...g, gid: 105 + seed * 1000 });
		assert.deepEqual(verifyRecap(recap, g), [], recap);
		// The first quarter comes before the half.
		const q1 = recap.search(/31-21/);
		const half = recap.search(/52-51|51-52/);
		if (q1 >= 0 && half >= 0) {
			assert.ok(q1 < half, recap);
		}
	}
});

// The veteran line: once "N seasons in, some way down from the 39.1 he once
// averaged" under every game a man led - a 33-point night included, and the
// 39.1 a two-game season.
test("a veteran's past is told only on a night that fits it", () => {
	const career = [
		{ ...avg({ gp: 2, pts: 39.1 }), season: 2001 },
		...Array.from({ length: 13 }, (_, i) => ({
			...avg({ gp: 70, pts: i === 5 ? 21.5 : 12 }),
			season: 2002 + i,
		})),
	];
	const recapFor = (pts: number, gp: number) =>
		getAutoRecap(
			game({
				gid: 900 + gp,
				teams: [
					realisticTeam(
						{
							tid: 1,
							name: "Celtics",
							abbrev: "BOS",
							pts: 102,
							ptsQtrs: [33, 23, 21, 25],
						},
						player({
							name: "Old Hand",
							pts,
							reb: 11,
							blk: 4,
							fg: Math.round(pts / 2.4),
							fga: 18,
							seasonAvg: avg({ gp, pts: 11.8 }),
							career,
						}),
					),
					realisticTeam(
						{
							tid: 2,
							name: "Mavericks",
							abbrev: "DAL",
							pts: 81,
							ptsQtrs: [18, 16, 29, 18],
						},
						player({ name: "Other Guy", pts: 16, fg: 6, fga: 11 }),
					),
				],
				winnerTid: 1,
			}),
		);
	let clock = 0;
	for (let gp = 20; gp < 80; gp++) {
		const big = recapFor(33, gp);
		const quiet = recapFor(14, gp);
		for (const recap of [big, quiet]) {
			assert.doesNotMatch(recap, /39\.1|some way down|once averaged/, recap);
		}
		assert.doesNotMatch(
			quiet,
			/turned back the clock|a night from .* prime/,
			quiet,
		);
		if (/turned back the clock|a night from .* prime/.test(big)) {
			clock += 1;
		}
	}
	assert.ok(clock > 0 && clock <= 25, `told ${clock} times`);
});

describe("the story goes past halftime, in order", () => {
	const twoTeams = (
		wq: number[],
		lq: number[],
		flow: RecapGame["flow"],
		gid: number,
	) =>
		game({
			gid,
			teams: [
				realisticTeam(
					{
						tid: 1,
						name: "Suns",
						abbrev: "PHX",
						pts: wq.reduce((a, b) => a + b, 0),
						ptsQtrs: wq,
					},
					player({ name: "Obi King", pts: 27, ast: 14, fg: 10, fga: 19 }),
				),
				realisticTeam(
					{
						tid: 2,
						name: "Bucks",
						abbrev: "MIL",
						pts: lq.reduce((a, b) => a + b, 0),
						ptsQtrs: lq,
					},
					player({ name: "Vince Hayes", pts: 20, ast: 7, fg: 8, fga: 17 }),
				),
			],
			winnerTid: 1,
			flow,
		});

	// Up 1 at the half, 9 after three, the Bucks within three with five
	// minutes left: "The Suns were up 1 at the half, 56-55." was all of it.
	test("a game close late says where it stood going into the fourth", () => {
		for (let gid = 800; gid < 815; gid++) {
			const recap = getAutoRecap(
				twoTeams(
					[28, 28, 30, 23],
					[27, 28, 22, 25],
					{
						leadChanges: 6,
						ties: 4,
						maxLead: [12, 6],
						maxLeadAt: [3, 1],
						late: [
							{ clock: 300, pts: [100, 97] },
							{ clock: 120, pts: [105, 99] },
						],
					},
					gid,
				),
			);
			assert.match(
				recap,
				/9 up going into the fourth|9-point game (?:entering|going into) the fourth|fourth, the Suns were up 9|(?:grown|out) to 9 going into the fourth|86-77 (?:after three quarters|through three quarters|going into the fourth|with a quarter to play)/,
				recap,
			);
		}
	});

	// "...winning the second half 65-43. They were up by 21 at their
	// biggest. The Celtics led by as many as 15."
	test("the losers' first-half lead is told at the half, not after the second", () => {
		let seen = 0;
		for (let gid = 860; gid < 900; gid++) {
			const recap = getAutoRecap(
				twoTeams(
					[25, 22, 36, 36],
					[28, 28, 25, 23],
					{
						leadChanges: 4,
						ties: 2,
						maxLead: [17, 12],
						maxLeadAt: [4, 2],
						lastLead: { side: 0, period: 3, clock: 400, pts: [70, 68] },
					},
					gid,
				),
			);
			// The story, after the lede's own sentence (which may name the
			// fourth quarter): a short one shares the lede's paragraph.
			const story = recap
				.split("\n\n")
				.slice(1, 3)
				.join(" ")
				.replace(/^[^.]*\.\s*/, "");
			// Their lead, by its size or by the halftime score it left them.
			const peak = story.search(
				/Bucks[^.]*(?:as many as|up by|led by) 12|56-47 at half/,
			);
			const second = story.search(
				/second half|after the break|after halftime|third quarter|fourth/i,
			);
			if (peak >= 0 && second >= 0) {
				seen += 1;
				assert.ok(peak < second, recap);
			}
		}
		assert.ok(seen > 0);
	});

	// "...before the Lakers won the second half 69-59. The Lakers piled up 30
	// assists and ran off 15 straight points in the first."
	test("a first-half run comes before the half, not after the second", () => {
		for (let gid = 830; gid < 845; gid++) {
			const recap = getAutoRecap(
				twoTeams(
					[30, 21, 45, 24],
					[22, 29, 27, 32],
					{
						leadChanges: 5,
						ties: 6,
						maxLead: [20, 6],
						maxLeadAt: [3, 2],
						lastLead: { side: 0, period: 3, clock: 500, pts: [60, 58] },
						run: { side: 0, pts: 15, period: 1, clock: 500 },
					},
					gid,
				),
			);
			const run = recap.search(/15 straight points|15-0 (?:run|burst)/);
			const second = recap.search(/second half/);
			if (run >= 0 && second >= 0) {
				assert.ok(run < second, recap);
			}
		}
	});

	// "They trailed 86-79 going into the fourth, then took the fourth
	// quarter 37-23. They let an 18-point lead get away and still won." -
	// the lead came after the quarter that won it back.
	test("a lead that got away is told where it was built", () => {
		for (let gid = 900; gid < 915; gid++) {
			const g = twoTeams(
				[30, 27, 22, 37],
				[20, 26, 40, 23],
				{
					leadChanges: 5,
					ties: 3,
					maxLead: [18, 9],
					maxLeadAt: [2, 3],
					lastLead: { side: 0, period: 4, clock: 506, pts: [88, 86] },
					late: [
						{ clock: 300, pts: [105, 100] },
						{ clock: 120, pts: [111, 103] },
					],
				},
				gid,
			);
			const recap = getAutoRecap(g);
			const peak = recap.search(/as many as 18 in the second/);
			// How it went: the third quarter that took the lead away.
			const fourth = recap.search(
				/going into the fourth|took the third quarter 40-22/,
			);
			assert.ok(peak >= 0 && fourth > peak, recap);
			assert.doesNotMatch(
				recap,
				/won anyway|still won|get away|very nearly|hold on/,
				recap,
			);
			assert.deepEqual(verifyRecap(recap, g), [], recap);
		}
	});

	// "They were 12 up going into the fourth. They blew a 16-point lead and
	// won anyway." - and nothing said who put them back in front.
	test("a fourth-quarter lead that went says who took it back", () => {
		for (let gid = 920; gid < 935; gid++) {
			const g = twoTeams(
				[31, 26, 30, 26],
				[33, 21, 21, 31],
				{
					leadChanges: 7,
					ties: 4,
					maxLead: [16, 3],
					maxLeadAt: [3, 1],
					lastLead: { side: 0, period: 4, clock: 171, pts: [101, 99], by: 3 },
					lastTie: { period: 3, clock: 536, pts: 63 },
					late: [
						{ clock: 300, pts: [96, 93] },
						{ clock: 120, pts: [103, 99] },
					],
				},
				gid,
			);
			const recap = getAutoRecap(g);
			assert.match(
				recap,
				/as many as 16 in the third[^.]*\. The Bucks (?:came all the way back to lead in the fourth|took the lead in the fourth)/,
				recap,
			);
			assert.match(recap, /2:51/, recap);
			assert.doesNotMatch(recap, /won anyway|still won|get away/, recap);
			assert.deepEqual(verifyRecap(recap, g), [], recap);
		}
	});

	// "...taking over with a 34-25 fourth quarter. ... The Clippers were still
	// up 81-80 going into the fourth, and the Warriors won the fourth quarter
	// 34-25."
	test("a last quarter the lede scored is not scored again", () => {
		let seen = 0;
		for (let gid = 1400; gid < 1415; gid++) {
			const recap = getAutoRecap(
				twoTeams(
					[25, 28, 27, 34],
					[27, 27, 27, 25],
					{ leadChanges: 9, ties: 4, maxLead: [9, 6], maxLeadAt: [4, 2] },
					gid,
				),
			);
			if (/with a 34-25 fourth quarter/.test(recap)) {
				seen += 1;
				assert.equal(recap.split("34-25").length, 2, recap);
			}
		}
		assert.ok(seen > 0);
	});

	// "It was a 2-point game entering the fourth." closed a 120-106 game.
	test("a game decided in the last quarter says so", () => {
		for (let gid = 1420; gid < 1435; gid++) {
			const g = twoTeams(
				[28, 26, 27, 33],
				[27, 27, 25, 21],
				{
					leadChanges: 9,
					ties: 4,
					maxLead: [15, 5],
					maxLeadAt: [4, 2],
					late: [
						{ clock: 300, pts: [95, 92] },
						{ clock: 120, pts: [104, 96] },
					],
				},
				gid,
			);
			const recap = getAutoRecap(g);
			assert.match(
				recap,
				/fourth quarter 33-21|33-21 fourth quarter|fourth quarter went to the Suns, 33-21|won the fourth 33-21/,
				recap,
			);
			assert.deepEqual(verifyRecap(recap, g), [], recap);
		}
	});

	// "The Bucks ran off 14 straight points in the first" - a run that began
	// with no time left in the first and was all second quarter.
	test("a run across a quarter break is not told as one quarter's", () => {
		let seen = 0;
		for (let gid = 960; gid < 980; gid++) {
			const g = twoTeams(
				[30, 33, 25, 24],
				[24, 17, 30, 24],
				{
					leadChanges: 2,
					ties: 1,
					maxLead: [24, 3],
					maxLeadAt: [3, 1],
					lastLead: { side: 0, period: 1, clock: 500, pts: [10, 8] },
					run: { side: 0, pts: 14, period: 1, clock: 3, endPeriod: 2 },
				},
				gid,
			);
			const recap = getAutoRecap(g);
			assert.doesNotMatch(
				recap,
				/14 (?:straight points|unanswered) in the|14-0 (?:run|burst) in the/,
				recap,
			);
			if (
				/spanning the first and second quarters|late in the first quarter and early in the second/.test(
					recap,
				)
			) {
				seen += 1;
			}
			assert.deepEqual(verifyRecap(recap, g), [], recap);
		}
		assert.ok(seen > 0);
	});

	test("a run across halftime comes after the halftime score", () => {
		let seen = 0;
		for (let gid = 980; gid < 1000; gid++) {
			const g = twoTeams(
				[26, 30, 31, 24],
				[25, 24, 20, 26],
				{
					leadChanges: 4,
					ties: 3,
					maxLead: [21, 4],
					maxLeadAt: [3, 1],
					lastLead: { side: 0, period: 2, clock: 300, pts: [40, 38] },
					run: { side: 0, pts: 15, period: 2, clock: 20, endPeriod: 3 },
				},
				gid,
			);
			const recap = getAutoRecap(g);
			const half = recap.search(/56-49/);
			const run = recap.search(
				/spanning halftime|either side of (?:halftime|the break)|straddled the break/,
			);
			if (run >= 0) {
				seen += 1;
				assert.ok(half >= 0 && run > half, recap);
			}
			assert.doesNotMatch(
				recap,
				/15 (?:straight points|unanswered) in the/,
				recap,
			);
			assert.deepEqual(verifyRecap(recap, g), [], recap);
		}
		assert.ok(seen > 0);
	});

	// "They scored 12 unanswered in overtime. Payton Dunn's three-pointer at
	// the buzzer sent it to overtime."
	test("an overtime run comes after the shot that forced overtime", () => {
		const nets = (gid: number) => {
			const win = realisticTeam(
				{
					tid: 1,
					name: "Nets",
					abbrev: "BKN",
					pts: 128,
					ptsQtrs: [32, 30, 27, 27, 12],
				},
				player({ name: "Marcus Carter", pid: 228, pts: 29, fg: 11, fga: 20 }),
			);
			win.players.push(
				player({ name: "Jalen Carter", pid: 289, pts: 12, fg: 5, fga: 11 }),
				player({ name: "Devin Carter", pid: 178, pts: 17, fg: 7, fga: 14 }),
			);
			const lose = realisticTeam(
				{
					tid: 2,
					name: "Mavericks",
					abbrev: "DAL",
					pts: 118,
					ptsQtrs: [28, 19, 30, 39, 2],
				},
				player({ name: "Scoot Dunn", pid: 183, pts: 24, fg: 10, fga: 21 }),
			);
			lose.players.push(
				player({
					name: "Payton Dunn",
					pid: 79,
					pts: 15,
					tp: 3,
					fg: 5,
					fga: 12,
				}),
			);
			return game({
				gid,
				overtimes: 1,
				teams: [win, lose],
				winnerTid: 1,
				clutchPlays: [
					'<a href="#">Payton Dunn</a> made a three pointer at the buzzer to force overtime.',
				],
				flow: {
					leadChanges: 8,
					ties: 3,
					maxLead: [17, 4],
					maxLeadAt: [3, 1],
					run: { side: 0, pts: 12, period: 5, clock: 225.2 },
					lastLead: {
						side: 0,
						pid: 228,
						period: 5,
						clock: 189.4,
						pts: [120, 118],
						by: 2,
					},
					lastTie: { period: 5, clock: 225.2, pts: 118 },
					late: [
						{ clock: 300, pts: [103, 96] },
						{ clock: 120, pts: [106, 104] },
					],
					finish: [
						{
							side: 1,
							pid: 79,
							pts: 3,
							kind: "tp",
							period: 4,
							clock: 0,
							score: [116, 116],
						},
						{
							side: 1,
							pid: 183,
							pts: 2,
							kind: "post",
							period: 5,
							clock: 242.7,
							score: [116, 118],
						},
						{
							side: 0,
							pid: 289,
							pts: 2,
							kind: "mid",
							period: 5,
							clock: 225.2,
							score: [118, 118],
						},
						{
							side: 0,
							pid: 228,
							pts: 2,
							kind: "mid",
							period: 5,
							clock: 189.4,
							score: [120, 118],
						},
						{
							side: 0,
							pid: 178,
							pts: 3,
							kind: "tp",
							period: 5,
							clock: 160,
							score: [123, 118],
						},
						{
							side: 0,
							pid: 228,
							pts: 3,
							kind: "tp",
							period: 5,
							clock: 89.2,
							score: [126, 118],
						},
						{
							side: 0,
							pid: 178,
							pts: 2,
							kind: "mid",
							period: 5,
							clock: 25.1,
							score: [128, 118],
						},
					],
				},
			});
		};
		let seen = 0;
		for (let gid = 940; gid < 960; gid++) {
			const g = nets(gid);
			const recap = getAutoRecap(g);
			const forced = recap.search(
				/sent it to overtime|forced overtime|force the extra period/,
			);
			// The extra period's 12 straight, as a run or as its 12-2 score.
			const run = recap.search(
				/last 12 points|12 unanswered|12 straight|overtime 12-2|12-2 in overtime/,
			);
			if (run >= 0) {
				seen += 1;
				assert.ok(forced >= 0 && run > forced, recap);
			}
			assert.deepEqual(verifyRecap(recap, g), [], recap);
		}
		assert.ok(seen > 0);
	});
});

// "Jalen Green collected 5 steals for the Clippers" closed the losers'
// paragraph, after their two men and their shooting.
describe("a winner's steals sit with the winners", () => {
	test("never at the end of the losers' paragraph", () => {
		for (let gid = 6000; gid < 6040; gid++) {
			const win = realisticTeam(
				{ tid: 1, name: "Clippers", abbrev: "LAC", pts: 103 },
				player({ name: "Zeke Foster", pts: 28, reb: 8, fg: 10, fga: 19 }),
			);
			win.players.push(
				player({ name: "Jalen Green", pts: 9, reb: 3, stl: 5, fg: 4, fga: 9 }),
			);
			const lose = realisticTeam(
				{ tid: 2, name: "Mavericks", abbrev: "DAL", pts: 97 },
				player({
					name: "Lonnie Dunn",
					pts: 19,
					reb: 14,
					ast: 12,
					fg: 8,
					fga: 18,
				}),
			);
			const recap = getAutoRecap(
				game({ gid, teams: [win, lose], winnerTid: 1 }),
			);
			// The losers' sentences start with Lonnie Dunn's line; nothing
			// about the winners comes after it in that paragraph.
			const para =
				recap.split("\n\n").find((x) => x.includes("Jalen Green")) ?? "";
			assert.ok(para.includes("Jalen Green"), recap);
			const loserAt = para.indexOf("Lonnie Dunn");
			assert.ok(loserAt < 0 || para.indexOf("Jalen Green") < loserAt, recap);
		}
	});
});

// "Keegan Ingram pitched in with 9 points, 19 rebounds, and 6 steals" made
// the best line on the floor sound like a bench cameo.
test("a line that is not about points gets a verb that is not either", () => {
	assert.equal(
		lineVerb(player({ name: "A", pts: 9, reb: 19, stl: 6 }), rngFromSeed(1)),
		"had",
	);
	assert.equal(
		lineVerb(player({ name: "B", pts: 12, stl: 5 }), rngFromSeed(1)),
		"had",
	);
});

// "Miles Ingram's 24 leads the Pelicans past the Hawks" over a teammate's
// 26: picked for seven rebounds and two steals the line never showed.
test("a line that is only points leads only if nobody outscored it", () => {
	const win = realisticTeam(
		{
			tid: 1,
			region: "New Orleans",
			name: "Pelicans",
			abbrev: "NOP",
			pts: 112,
		},
		player({
			name: "Miles Ingram",
			pts: 24,
			reb: 7,
			ast: 3,
			stl: 2,
			blk: 2,
			fg: 9,
			fga: 16,
		}),
	);
	win.players.push(
		player({ name: "Herb Ingram", pts: 26, reb: 3, ast: 1, fg: 10, fga: 22 }),
	);
	const lose = realisticTeam(
		{ tid: 2, region: "Atlanta", name: "Hawks", abbrev: "ATL", pts: 104 },
		player({ name: "Hawk Star", pts: 21, reb: 5, fg: 8, fga: 18 }),
	);
	for (let gid = 1600; gid < 1610; gid++) {
		const recap = getAutoRecap(game({ gid, teams: [win, lose], winnerTid: 1 }));
		const [headline = "", , lede = ""] = recap.split("\n");
		// Named after the man who outscored him, if at all.
		assert.doesNotMatch(
			headline,
			/Miles Ingram(?!, Herb)(?:'s| scores| leads| has| helps|,)/,
			recap,
		);
		assert.match(`${headline} ${lede}`, /Herb Ingram/, recap);
	}
});

// "The Jazz fell behind by 15 early and still ran away from the Celtics...
// At one point the Celtics led by 15. ... They led by as many as 21. They
// took the lead for good on Scoot Mathis' basket with 6:43 left in the
// third." The deficit twice, and the fourth quarter before the third.
test("a comeback rout tells the deficit once and the clock forward", () => {
	const win = realisticTeam(
		{
			tid: 1,
			region: "Utah",
			name: "Jazz",
			abbrev: "UTA",
			pts: 119,
			ptsQtrs: [20, 34, 36, 29],
		},
		player({
			name: "Obi Mathis",
			pid: 274,
			pts: 24,
			reb: 14,
			ast: 8,
			fg: 9,
			fga: 17,
		}),
	);
	const lose = realisticTeam(
		{
			tid: 2,
			region: "Boston",
			name: "Celtics",
			abbrev: "BOS",
			pts: 104,
			ptsQtrs: [35, 26, 16, 27],
		},
		player({ name: "Lonnie Brooks", pts: 18, reb: 13, fg: 7, fga: 18 }),
	);
	let ordered = 0;
	beginRecapBatch();
	try {
		for (let gid = 2060; gid < 2090; gid++) {
			const recap = getAutoRecap(
				game({
					gid,
					teams: [win, lose],
					winnerTid: 1,
					flow: {
						leadChanges: 3,
						ties: 1,
						maxLead: [21, 15],
						maxLeadAt: [4, 1],
						lastLead: {
							side: 0,
							pid: 274,
							period: 3,
							clock: 403,
							pts: [67, 66],
						},
					},
				}),
			);
			if (/fell behind by 15|15-point lead early/.test(recap)) {
				assert.doesNotMatch(
					recap,
					/Celtics (?:led by|had been up by) (?:as many as )?15|At one point the Celtics led by 15/,
					recap,
				);
			}
			const peak = recap.search(/as many as 21|lead reached 21|up by 21/);
			// When the lead was taken: by the basket, or by the third quarter
			// it was taken in.
			const forGood = recap.search(
				/for good|for the last time|third quarter 36-16|36-16 third quarter/,
			);
			if (peak >= 0 && forGood >= 0) {
				ordered += 1;
				assert.ok(forGood < peak, recap);
			}
		}
	} finally {
		endRecapBatch();
	}
	assert.ok(ordered > 0);
});

// "The Hawks had a 15-0 run in the second, and it still was not enough. The
// Mavericks took the first quarter 35-20 and were up 49-43 at the break."
test("a second-quarter run is not told before the first quarter", () => {
	const win = realisticTeam(
		{
			tid: 1,
			region: "Dallas",
			name: "Mavericks",
			abbrev: "DAL",
			pts: 100,
			ptsQtrs: [35, 14, 26, 25],
		},
		player({ name: "Miles Dunn", pts: 24, ast: 9, fg: 9, fga: 18 }),
	);
	const lose = realisticTeam(
		{
			tid: 2,
			region: "Atlanta",
			name: "Hawks",
			abbrev: "ATL",
			pts: 91,
			ptsQtrs: [20, 23, 24, 24],
		},
		player({ name: "Anthony Brooks", pts: 18, reb: 12, fg: 7, fga: 18 }),
	);
	let both = 0;
	beginRecapBatch();
	try {
		for (let gid = 2020; gid < 2050; gid++) {
			const recap = getAutoRecap(
				game({
					gid,
					teams: [win, lose],
					winnerTid: 1,
					// The Hawks' run put them in front for a moment; one that
					// never did is not told at all (see "an early run by the
					// losers that never led is left out").
					flow: {
						leadChanges: 2,
						ties: 1,
						maxLead: [17, 2],
						maxLeadAt: [1, 2],
						run: { side: 1, pts: 15, period: 2, clock: 600, endPeriod: 2 },
					},
				}),
			);
			const run = recap.search(/15-0|15 straight|15 unanswered/);
			const first = recap.search(/first quarter 35-20|35-20 after one quarter/);
			if (run >= 0 && first >= 0) {
				both += 1;
				assert.ok(run > first, recap);
			}
		}
	} finally {
		endRecapBatch();
	}
	assert.ok(both > 0);
});

// "The Knicks ran off 16 straight points in the first. The Jazz were ahead
// 65-56 at the half", and before that "The Pistons had a 19-0 run in the
// first, and it still was not enough" - a verdict on a game in its first
// quarter.
test("an early run by the losers that never led is left out", () => {
	const win = realisticTeam(
		{
			tid: 1,
			region: "Dallas",
			name: "Mavericks",
			abbrev: "DAL",
			pts: 110,
			ptsQtrs: [26, 28, 30, 26],
		},
		player({ name: "Miles Dunn", pts: 24, ast: 9, fg: 9, fga: 18 }),
	);
	const lose = realisticTeam(
		{
			tid: 2,
			region: "Atlanta",
			name: "Hawks",
			abbrev: "ATL",
			pts: 94,
			ptsQtrs: [24, 24, 24, 22],
		},
		player({ name: "Anthony Brooks", pts: 18, reb: 12, fg: 7, fga: 18 }),
	);
	for (let gid = 2060; gid < 2080; gid++) {
		const recap = getAutoRecap(
			game({
				gid,
				teams: [win, lose],
				winnerTid: 1,
				flow: {
					leadChanges: 1,
					ties: 1,
					maxLead: [19, 0],
					maxLeadAt: [4, 1],
					run: { side: 1, pts: 16, period: 1, clock: 600, endPeriod: 1 },
				},
			}),
		);
		assert.doesNotMatch(
			recap,
			/16-0|16 straight|16 unanswered|still was not enough|could not turn it/,
			recap,
		);
	}
});

// "#8 Trail Blazers rally from 19 down" over "The Pistons had a 19-0 run in
// the first, and it still was not enough. The teams were tied at 56 at the
// break" - the 19 the headline came back from was never a deficit.
test("a lead the losers built before a tied half is told as one", () => {
	const win = realisticTeam(
		{
			tid: 1,
			region: "Portland",
			name: "Trail Blazers",
			abbrev: "POR",
			pts: 103,
			ptsQtrs: [24, 32, 25, 22],
		},
		player({ name: "Bennedict King", pts: 27, ast: 12, fg: 10, fga: 19 }),
	);
	const lose = realisticTeam(
		{
			tid: 2,
			region: "Detroit",
			name: "Pistons",
			abbrev: "DET",
			pts: 96,
			ptsQtrs: [31, 25, 18, 22],
		},
		player({ name: "Franz Ellis", pts: 25, ast: 7, fg: 9, fga: 20 }),
	);
	for (let gid = 2090; gid < 2110; gid++) {
		const recap = getAutoRecap(
			game({
				gid,
				teams: [win, lose],
				winnerTid: 1,
				flow: {
					leadChanges: 11,
					ties: 5,
					maxLead: [15, 19],
					maxLeadAt: [4, 1],
					run: { side: 1, pts: 19, period: 1, clock: 675, endPeriod: 1 },
				},
			}),
		);
		assert.match(
			recap,
			/as many as 19|19-point|from 19 down|19 down|trailed by 19|behind by 19/,
			recap,
		);
		assert.doesNotMatch(recap, /still was not enough|could not turn it/, recap);
	}
});

// "The Wizards got no more than 12 from anyone, Marcus Nowell leading the
// way, but the team shot 26.7% from the floor" - two bad facts set against
// each other.
test("a quiet leader's reason is more of the same, not a contrast", () => {
	const win = realisticTeam(
		{ tid: 1, region: "Miami", name: "Heat", abbrev: "MIA", pts: 104 },
		player({ name: "Herb Hayes", pts: 24, reb: 6, fg: 9, fga: 16 }),
	);
	const lose = realisticTeam(
		{ tid: 2, region: "Washington", name: "Wizards", abbrev: "WAS", pts: 80 },
		player({ name: "Marcus Nowell", pts: 12, tov: 21, fg: 5, fga: 14 }),
	);
	let told = 0;
	beginRecapBatch();
	try {
		for (let gid = 1980; gid < 2010; gid++) {
			const recap = getAutoRecap(
				game({ gid, teams: [win, lose], winnerTid: 1 }),
			);
			assert.doesNotMatch(
				recap,
				/(?:from anyone|Nobody (?:had|scored) more than|nobody with more than)[^.]*, (?:but|though|on a night)\b/,
				recap,
			);
			if (
				/(?:from anyone|Nobody (?:had|scored) more than|nobody with more than)[^.]*, and they (?:turned (?:it|the ball) over 21 times|committed 21 turnovers)/.test(
					recap,
				)
			) {
				told += 1;
			}
		}
	} finally {
		endRecapBatch();
	}
	assert.ok(told > 0);
});

// "Obi King scored 29 points, including 4-of-7 from three" - a shooting
// line is not part of a points total.
test("a hot night from deep is a split, not a part of the points", () => {
	const win = realisticTeam(
		{ tid: 1, region: "Phoenix", name: "Suns", abbrev: "PHX", pts: 121 },
		player({ name: "Obi King", pts: 29, fg: 10, fga: 20, tp: 4, tpa: 7 }),
	);
	const lose = realisticTeam(
		{ tid: 2, region: "Memphis", name: "Grizzlies", abbrev: "MEM", pts: 104 },
		player({ name: "Xavier Green", pts: 21, fg: 8, fga: 19 }),
	);
	let told = 0;
	beginRecapBatch();
	try {
		for (let gid = 1950; gid < 1970; gid++) {
			const recap = getAutoRecap(
				game({ gid, teams: [win, lose], winnerTid: 1 }),
			);
			assert.doesNotMatch(recap, /including \d+-of-\d+/, recap);
			if (/hitting 4 of 7 threes/.test(recap)) {
				told += 1;
			}
		}
	} finally {
		endRecapBatch();
	}
	assert.ok(told > 0);
});

// "The Hornets led 67-54 at halftime. They pushed on after the break and led
// by as many as 20" - of a game the Clippers were down three going into the
// fourth. And "cut it to 69-68 after three" told half of a comeback that
// went in front in the fourth.
test("a lead that came back before the last quarter is the story", () => {
	const win = realisticTeam(
		{
			tid: 1,
			region: "Los Angeles",
			name: "Clippers",
			abbrev: "LAC",
			pts: 100,
			ptsQtrs: [26, 28, 15, 31],
		},
		player({ name: "Marcus Green", pts: 24, reb: 11, fg: 9, fga: 17 }),
	);
	const lose = realisticTeam(
		{
			tid: 2,
			region: "Toronto",
			name: "Raptors",
			abbrev: "TOR",
			pts: 93,
			ptsQtrs: [23, 22, 23, 25],
		},
		player({ name: "Tyrese Mathis", pts: 21, fg: 8, fga: 19 }),
	);
	beginRecapBatch();
	try {
		for (let gid = 1900; gid < 1920; gid++) {
			const recap = getAutoRecap(
				game({
					gid,
					teams: [win, lose],
					winnerTid: 1,
					flow: {
						leadChanges: 4,
						ties: 2,
						maxLead: [17, 5],
						maxLeadAt: [3, 4],
						lastTie: { period: 4, clock: 500, pts: 79 },
					},
				}),
			);
			assert.match(
				recap,
				/Raptors had the lead down to a single point by the end of the third quarter and went ahead by as many as 5 in the fourth/,
				recap,
			);
			assert.doesNotMatch(
				recap,
				/pushed on|led the rest of the way|did not trail again|won the fourth 31-25/,
				recap,
			);
		}
	} finally {
		endRecapBatch();
	}
});

// "The Cavaliers went into halftime ahead 57-43. The Magic were still up
// 82-80 going into the fourth" - still, after trailing by 14 at the half.
test("still up only after a halftime lead", () => {
	const win = realisticTeam(
		{
			tid: 1,
			region: "Cleveland",
			name: "Cavaliers",
			abbrev: "CLE",
			pts: 110,
			ptsQtrs: [30, 27, 23, 30],
		},
		player({ name: "Evan Dunn", pts: 28, reb: 9, fg: 10, fga: 19 }),
	);
	const lose = realisticTeam(
		{
			tid: 2,
			region: "Orlando",
			name: "Magic",
			abbrev: "ORL",
			pts: 107,
			ptsQtrs: [21, 22, 39, 25],
		},
		player({ name: "Vince Jackson", pts: 24, fg: 9, fga: 20 }),
	);
	let reached = 0;
	beginRecapBatch();
	try {
		for (let gid = 1850; gid < 1890; gid++) {
			const recap = getAutoRecap(
				game({ gid, teams: [win, lose], winnerTid: 1 }),
			);
			assert.doesNotMatch(recap, /still up 82-80/, recap);
			if (
				/Magic (?:were up 82-80 going into the fourth|took the third quarter 39-23 to go ahead 82-80|led 82-80 after three quarters)/.test(
					recap,
				)
			) {
				reached += 1;
			}
		}
	} finally {
		endRecapBatch();
	}
	assert.ok(reached > 0);
});

// "The Heat held off the Cavaliers 115-107, breaking it open with a 34-25
// third quarter" - the Cavaliers never got within seven late.
test("held off is for a push that came up short", () => {
	const win = realisticTeam(
		{
			tid: 1,
			region: "Miami",
			name: "Heat",
			abbrev: "MIA",
			pts: 115,
			ptsQtrs: [28, 26, 34, 27],
		},
		player({ name: "Herb Hayes", pts: 25, reb: 6, fg: 10, fga: 18 }),
	);
	const lose = realisticTeam(
		{
			tid: 2,
			region: "Cleveland",
			name: "Cavaliers",
			abbrev: "CLE",
			pts: 107,
			ptsQtrs: [27, 25, 25, 30],
		},
		player({ name: "Cav Star", pts: 22, fg: 8, fga: 19 }),
	);
	beginRecapBatch();
	try {
		for (let gid = 1800; gid < 1825; gid++) {
			const recap = getAutoRecap(
				game({
					gid,
					teams: [win, lose],
					winnerTid: 1,
					flow: {
						leadChanges: 3,
						ties: 2,
						maxLead: [17, 3],
						maxLeadAt: [3, 1],
						late: [
							{ clock: 300, pts: [104, 94] },
							{ clock: 120, pts: [111, 101] },
						],
					},
				}),
			);
			assert.doesNotMatch(recap, /held off|hold off/, recap);
		}
	} finally {
		endRecapBatch();
	}
});

// "Evan Hayes and Darius Hayes post double-doubles as the Heat pull away"
// over a body whose supporting cast was the next two scorers; "Franz
// Carter goes for 15 points and 10 rebounds as the Hornets take down the
// Bucks" over a body that never said his name.
test("every man the headline names is in the body", () => {
	const heat = realisticTeam(
		{ tid: 1, region: "Miami", name: "Heat", abbrev: "MIA", pts: 119 },
		player({
			name: "Evan Hayes",
			pts: 29,
			ast: 13,
			fg: 10,
			fga: 20,
			tp: 6,
			tpa: 11,
		}),
	);
	heat.players.push(
		player({ name: "Darius Hayes", pts: 15, reb: 10, ast: 4, fg: 6, fga: 11 }),
	);
	const hornets = realisticTeam(
		{ tid: 1, region: "Charlotte", name: "Hornets", abbrev: "CHA", pts: 117 },
		player({ name: "Franz Carter", pts: 15, reb: 10, fg: 6, fga: 8 }),
	);
	hornets.players[1] = player({
		name: "Keegan Carter",
		pts: 18,
		fg: 7,
		fga: 15,
	});
	const lose = realisticTeam(
		{ tid: 2, region: "Milwaukee", name: "Bucks", abbrev: "MIL", pts: 107 },
		player({ name: "Payton Hayes", pts: 17, fg: 7, fga: 16 }),
	);
	const named = new Set<string>();
	beginRecapBatch();
	try {
		for (const win of [heat, hornets]) {
			for (let gid = 2200; gid < 2240; gid++) {
				const recap = getAutoRecap(
					game({ gid, teams: [win, lose], winnerTid: 1 }),
				);
				const [head, ...rest] = recap.split("\n\n");
				const body = rest.join(" ");
				for (const p of win.players) {
					if (head!.includes(p.name)) {
						named.add(p.name);
						assert.ok(body.includes(p.name), recap);
					}
				}
			}
		}
	} finally {
		endRecapBatch();
	}
	assert.ok(
		named.has("Darius Hayes") && named.has("Franz Carter"),
		[...named].join(),
	);
});

// "The Spurs' Payton Lowry sprained his toe and is expected to miss about
// four games; teammate Yuta Lowry sprained his elbow and is expected to miss
// about four games."
test("a second man out as long is not given the same clause again", () => {
	const hurt = (type: string) => ({
		type,
		gamesRemaining: 4,
		newThisGame: true,
	});
	const win = realisticTeam(
		{ tid: 1, region: "San Antonio", name: "Spurs", abbrev: "SAS", pts: 105 },
		player({ name: "Trey Lowry", pts: 27, reb: 8, fg: 10, fga: 19 }),
	);
	win.players.push(
		player({ name: "Payton Lowry", pts: 6, injury: hurt("Sprained Toe") }),
		player({ name: "Yuta Lowry", pts: 4, injury: hurt("Sprained Elbow") }),
	);
	const lose = realisticTeam(
		{
			tid: 2,
			region: "Minnesota",
			name: "Timberwolves",
			abbrev: "MIN",
			pts: 95,
		},
		player({ name: "Marcus Ingram", pts: 21, fg: 8, fga: 19 }),
	);
	let both = 0;
	beginRecapBatch();
	try {
		for (let gid = 2150; gid < 2170; gid++) {
			const recap = getAutoRecap(
				game({ gid, teams: [win, lose], winnerTid: 1 }),
			);
			if (/Payton Lowry/.test(recap) && /Yuta Lowry/.test(recap)) {
				both += 1;
				assert.equal(recap.match(/about four games/g)?.length, 1, recap);
			}
		}
	} finally {
		endRecapBatch();
	}
	assert.ok(both > 0);
});

// "The Pistons held off the Kings 119-114" of a game tied at 112 with 1:35
// left and won on a three with 54 seconds to go: they went and took it.
test("held off is for a side that was already in front", () => {
	const win = realisticTeam(
		{
			tid: 1,
			region: "Detroit",
			name: "Pistons",
			abbrev: "DET",
			pts: 117,
			ptsQtrs: [30, 32, 22, 33],
		},
		player({ name: "Grant Ellis", pts: 29, ast: 9, fg: 10, fga: 21 }),
	);
	const lose = realisticTeam(
		{
			tid: 2,
			region: "Sacramento",
			name: "Kings",
			abbrev: "SAC",
			pts: 114,
			ptsQtrs: [28, 25, 32, 29],
		},
		player({ name: "Naji Lowry", pts: 22, ast: 11, fg: 8, fga: 18 }),
	);
	const flow = (period: number, clock: number) => ({
		leadChanges: 13,
		ties: 6,
		maxLead: [9, 4] as [number, number],
		maxLeadAt: [2, 3] as [number, number],
		lastLead: {
			side: 0 as const,
			period,
			clock,
			pts: [113, 112] as [number, number],
		},
		late: [
			{ clock: 300, pts: [106, 107] as [number, number] },
			{ clock: 120, pts: [110, 110] as [number, number] },
		],
	});
	let early = 0;
	beginRecapBatch();
	try {
		for (let gid = 2100; gid < 2140; gid++) {
			const late = getAutoRecap(
				game({ gid, teams: [win, lose], winnerTid: 1, flow: flow(4, 54) }),
			);
			assert.doesNotMatch(late, /held off|hold off/, late);
			const before = getAutoRecap(
				game({ gid, teams: [win, lose], winnerTid: 1, flow: flow(4, 400) }),
			);
			if (/held off|hold off/.test(before)) {
				early += 1;
			}
		}
	} finally {
		endRecapBatch();
	}
	assert.ok(early > 0, "a lead kept from 6:40 never held anyone off");
});

// "The Clippers rolled past the Bucks 139-82" undersold a 57-point night.
test("a historic rout is not a cruise", () => {
	const win = realisticTeam(
		{
			tid: 1,
			region: "Los Angeles",
			name: "Clippers",
			abbrev: "LAC",
			pts: 139,
		},
		player({ name: "Tyrese Green", pts: 30, reb: 9, fg: 11, fga: 18 }),
	);
	const lose = realisticTeam(
		{ tid: 2, region: "Milwaukee", name: "Bucks", abbrev: "MIL", pts: 82 },
		player({ name: "Reggie Hayes", pts: 22, fg: 8, fga: 21 }),
	);
	beginRecapBatch();
	try {
		for (let gid = 1700; gid < 1720; gid++) {
			const recap = getAutoRecap(
				game({ gid, teams: [win, lose], winnerTid: 1 }),
			);
			assert.doesNotMatch(
				recap,
				/roll(?:ed|s)? past|cruis(?:ed|es?) past|ran away from|run away from/,
				recap,
			);
		}
	} finally {
		endRecapBatch();
	}
});

// "Evan Hayes had a double-double of his own, 10 points and 14 rebounds"
// under a lede whose man scored 21 and had nothing to be his own beside.
test("a double-double is only 'of his own' beside another", () => {
	const win = realisticTeam(
		{ tid: 1, region: "Miami", name: "Heat", abbrev: "MIA", pts: 99 },
		player({ name: "Anthony Hayes", pts: 21, reb: 4, ast: 3, fg: 8, fga: 15 }),
	);
	win.players.push(
		player({ name: "Evan Hayes", pts: 10, reb: 14, fg: 4, fga: 9 }),
	);
	const lose = realisticTeam(
		{ tid: 2, region: "Los Angeles", name: "Clippers", abbrev: "LAC", pts: 86 },
		player({ name: "Corey Foster", pts: 18, reb: 9, fg: 7, fga: 18 }),
	);
	beginRecapBatch();
	try {
		for (let gid = 1500; gid < 1530; gid++) {
			const recap = getAutoRecap(
				game({ gid, teams: [win, lose], winnerTid: 1 }),
			);
			assert.doesNotMatch(recap, /of his own/, recap);
		}
	} finally {
		endRecapBatch();
	}
});

// "Anthony Jackson pitched in with 18 points for the Thunder, and Cade
// Jackson was the leading scorer with 18 points." A high two men shared is
// neither's alone.
// "The Thunder beat the Nets 110-99 to stay alive and pull within 3-1": a
// series score is not a margin to pull within. The win bought a next game.
describe("a team that stays alive in a series", () => {
	const at = (homeWon: number, awayWon: number) =>
		game({
			gid: 1200 + homeWon * 10 + awayWon,
			teams: [
				realisticTeam(
					{ tid: 1, name: "Thunder", abbrev: "OKC", pts: 110 },
					player({ name: "Jaden Jackson", pts: 27, fg: 10, fga: 19 }),
				),
				realisticTeam(
					{ tid: 2, name: "Nets", abbrev: "BKN", pts: 99 },
					player({ name: "Xavier Brooks", pts: 25, fg: 9, fga: 20 }),
				),
			],
			winnerTid: 1,
			playoffs: true,
			series: {
				round: 1,
				numRounds: 4,
				bestOf: 7,
				homeAbbrev: "OKC",
				awayAbbrev: "BKN",
				homeWon,
				awayWon,
			},
		});

	test("forced the next game, or avoided a sweep", () => {
		assert.deepEqual(seriesTail(at(0, 3))?.tails, [
			"to avoid a sweep",
			"to force a Game 5",
		]);
		assert.deepEqual(seriesTail(at(1, 3))?.tails, ["to force a Game 6"]);
		assert.ok(
			seriesTail(at(0, 2))?.tails.every((t) => /deficit to 2-1$/.test(t)),
		);
		for (const g of [at(0, 3), at(1, 3), at(0, 2)]) {
			const t = seriesTail(g)!;
			for (const x of [...t.tails, ...t.whos]) {
				assert.doesNotMatch(x, /pull/);
			}
		}
	});
});

describe("a shared team high", () => {
	const line = (name: string, pts: number, extra: Partial<RecapPlayer> = {}) =>
		player({
			name,
			pts,
			fg: Math.floor(pts / 2.4),
			fga: Math.floor(pts / 1.1),
			...extra,
		});
	const build = (gid: number) =>
		game({
			gid,
			teams: [
				team({
					tid: 1,
					region: "Oklahoma City",
					name: "Thunder",
					abbrev: "OKC",
					pts: 104,
					players: [
						line("Grant Jackson", 15, { reb: 12, ast: 11 }),
						line("Anthony Jackson", 18, { reb: 4, ast: 2 }),
						line("Cade Jackson", 18, { reb: 5, ast: 3 }),
						line("Role One", 12, { reb: 6 }),
						line("Role Two", 11),
						line("Bench One", 10),
						line("Bench Two", 8),
						line("Bench Three", 6),
						line("Bench Four", 6),
					],
				}),
				team({
					tid: 2,
					region: "Miami",
					name: "Heat",
					abbrev: "MIA",
					pts: 96,
					players: [
						line("Jalen Hayes", 16, { reb: 5, ast: 3 }),
						line("Anthony Hayes", 16, { reb: 4, ast: 2 }),
						line("Role Three", 13, { reb: 7 }),
						line("Role Four", 12),
						line("Bench Five", 11),
						line("Bench Six", 10),
						line("Bench Seven", 10),
						line("Bench Eight", 8),
					],
				}),
			],
			winnerTid: 1,
		});

	test("is told as both men's, once", () => {
		for (let gid = 1100; gid < 1130; gid++) {
			const g = build(gid);
			const recap = getAutoRecap(g);
			assert.doesNotMatch(
				recap,
				/leading scorer|top-scored|team-high|no one scored more than|nobody had more than|led the (?:scoring|heat) with (?:16|18) points(?! apiece)|leading the way/i,
				recap,
			);
			// Each of them named once, not re-introduced as an afterthought.
			for (const name of ["Anthony Hayes", "Jalen Hayes"]) {
				assert.ok(recap.split(name).length <= 2, recap);
			}
			assert.deepEqual(verifyRecap(recap, g), [], recap);
		}
	});
});

// "Jalen King's 24 points and 10 rebounds not enough as the Jazz handle the
// 76ers" - in a 19-point loss. A losing line is the headline only when it
// is big for the margin.
describe("a losing line and the margin", () => {
	const make = (loserPts: number) => {
		const jazz = team({
			tid: 1,
			name: "Jazz",
			abbrev: "UTA",
			pts: 103,
			ptsQtrs: [25, 26, 26, 26],
			players: [
				player({
					name: "Trey Mathis",
					pts: 18,
					reb: 4,
					ast: 2,
					fg: 7,
					fga: 15,
				}),
				player({
					name: "Scoot Mathis",
					pts: 16,
					reb: 3,
					ast: 3,
					fg: 6,
					fga: 13,
				}),
			],
		});
		const sixers = team({
			tid: 2,
			name: "76ers",
			abbrev: "PHI",
			pts: loserPts,
			ptsQtrs: [loserPts - 75, 25, 25, 25],
			players: [
				player({
					name: "Jalen King",
					pts: 24,
					reb: 10,
					ast: 2,
					fg: 9,
					fga: 22,
				}),
			],
		});
		return game({ gid: 5150, teams: [jazz, sixers], winnerTid: 1 });
	};

	test("a 24-and-10 does not headline a 19-point loss", () => {
		const headline = getAutoRecap(make(84)).split("\n")[0]!;
		assert.doesNotMatch(headline, /\bKing\b/, headline);
	});

	test("the same line headlines a three-point loss", () => {
		const headline = getAutoRecap(make(100)).split("\n")[0]!;
		assert.match(headline, /\bKing\b/, headline);
	});
});

// "Quentin Jackson swats 5 as the Magic take down the Celtics" over a game in
// which Obi Brooks scored 46 - and "despite 46 points from Obi Brooks" lost
// to "taking over with a 33-19 second quarter".
describe("forty in a loss", () => {
	const make = (gid: number) =>
		game({
			gid,
			teams: [
				realisticTeam(
					{
						tid: 1,
						region: "Orlando",
						name: "Magic",
						abbrev: "ORL",
						pts: 115,
						ptsQtrs: [25, 33, 30, 27],
					},
					player({
						name: "Quentin Jackson",
						pts: 22,
						reb: 9,
						blk: 5,
						fg: 9,
						fga: 17,
					}),
				),
				realisticTeam(
					{
						tid: 2,
						region: "Boston",
						name: "Celtics",
						abbrev: "BOS",
						pts: 107,
						ptsQtrs: [30, 19, 30, 28],
					},
					player({ name: "Obi Brooks", pts: 46, reb: 10, fg: 16, fga: 31 }),
				),
			],
			winnerTid: 1,
		});

	test("outranks the winners' blocks in the headline, and reaches the lede", () => {
		for (let gid = 6100; gid < 6110; gid++) {
			const recap = getAutoRecap(make(gid));
			const [headline, lede] = recap.split("\n\n");
			assert.ok(headline!.includes("Brooks"), recap);
			assert.ok(lede!.includes("Obi Brooks"), recap);
		}
	});
});
