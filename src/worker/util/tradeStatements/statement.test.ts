import { assert, describe, test } from "vitest";
import { PHASE } from "../../../common/constants.ts";
import type {
	EventBBGM,
	Phase,
	TradeReasons,
	TradeReasonsPlayer,
} from "../../../common/types.ts";
import { statementsOf } from "./book.ts";
import { POINTS } from "./lines.ts";
import { needsOf } from "./speak.ts";
import { newLedger, statementOf } from "./statement.ts";
import { storyOf, type Assets, type Side } from "./story.ts";
import { voiceOf } from "./voices.ts";

// WHAT A TEAM SAYS ABOUT ITS TRADE: only what it went by (event.reasons),
// whichever way it is worded - and not what the rest of the league has said.

const SEASON = 2028;

const player = (
	pid: number,
	info: Partial<TradeReasonsPlayer> = {},
): TradeReasonsPlayer => ({
	pid,
	age: 27,
	use: 0.1,
	rank: 2,
	leagueRank: 60,
	growth: -4,
	seasons: 2,
	...info,
});

const asset = (pid: number, name: string, amount = 10_000, exp = 2030) => ({
	pid,
	name,
	contract: { amount, exp },
});

const first = (season: number, dpid = season) => ({
	dpid,
	season,
	round: 1,
	originalTid: 3,
});

const reasons = (info: Partial<TradeReasons>): TradeReasons => ({
	from: SEASON,
	before: [0, 0.002, 0.003, 0.005, 0.01],
	after: [0, 0.001, 0.002, 0.006, 0.02],
	price: 0.1,
	record: { season: SEASON, won: 12, lost: 31 },
	gets: [],
	gives: [],
	...info,
});

const none: Assets = { players: [], picks: [] };

// How every team in the league would put it, fresh each time.
const allWays = (
	info: Pick<Side, "reasons" | "got" | "gave"> & Partial<Side>,
) => {
	const ways = new Set<string>();
	const story = storyOf({
		season: SEASON,
		phase: PHASE.REGULAR_SEASON,
		gender: "male",
		them: "the Cavaliers",
		...info,
	});
	for (let seed = 0; seed < 300; seed++) {
		ways.add(
			statementOf({
				story,
				voice: voiceOf(seed % 30),
				tid: seed % 30,
				seed,
				ledger: newLedger(),
			}),
		);
	}
	for (const way of ways) {
		assert.match(way, /^[$\d\p{Lu}].*\.$/u);
		assert.notMatch(way, /undefined|NaN|Infinity|null|\.\.| {2}|[{}]/);
	}
	return [...ways];
};

describe("the lines", () => {
	const lines = Object.values(POINTS)
		.flat()
		.filter((point, i, all) => all.indexOf(point) === i)
		.flatMap((point) =>
			Object.values(point.lines).flatMap((ways) =>
				ways.map((way) => ({ point, way })),
			),
		);
	const known = storyOf({
		reasons: reasons({}),
		got: none,
		gave: none,
		season: SEASON,
		phase: PHASE.REGULAR_SEASON,
		gender: "male",
	});
	const keys = new Set(
		[
			...Object.keys(known.slots),
			...Object.keys(known.people),
			"he",
			"him",
			"his",
		].map((key) => key.toLowerCase()),
	);

	test("each asks only for facts there are, about somebody, and is said once", () => {
		assert.isAbove(lines.length, 500);
		assert.strictEqual(new Set(lines.map((x) => x.way)).size, lines.length);
		for (const { point, way } of lines) {
			assert.match(way, /[.?]$/, way);
			for (const need of needsOf(way)) {
				assert.isTrue(keys.has(need.toLowerCase()), `${need}: ${way}`);
				if (/^(he|him|his)$/i.test(need)) {
					assert.isDefined(point.about, way);
				}
			}
		}
	});

	test("nobody is assumed a man, and nothing sounds like a computer", () => {
		for (const line of lines) {
			const way = line.way.replaceAll(/{\w+}/g, "X");
			assert.notMatch(way, /\b(he|him|his|guys?|man|men|son|sons)\b/i, way);
			assert.notMatch(way, /[!;–—]|\b(ovr|pot|rating|overall|synergy)\b/i, way);
		}
	});
});

describe("voices", () => {
	test("no two teams of thirty talk the same way", () => {
		const pairs = Array.from({ length: 30 }, (_, tid) => {
			const voice = voiceOf(tid);
			assert.notStrictEqual(voice.tone, voice.second);
			return `${voice.tone} ${voice.second}`;
		});
		assert.strictEqual(new Set(pairs).size, 30);
	});
});

describe("a statement", () => {
	test("a losing team selling for firsts names whom it traded and what it got", () => {
		const ways = allWays({
			reasons: reasons({ gives: [player(1, { seasons: 8 })] }),
			got: { players: [], picks: [first(2030), first(2031), first(2034)] },
			gave: { players: [asset(1, "Killian Hayes")], picks: [] },
		});
		assert.isAbove(ways.length, 100);
		for (const way of ways) {
			assert.include(way, "Killian Hayes");
			assert.match(way, /three first-round picks/i);
			// He would re-sign: no word of losing him.
			assert.notMatch(way, /contract is up|free agent|expiring|walk for/);
			// Named in full once.
			assert.strictEqual(way.split("Killian Hayes").length, 2, way);
		}
	});

	test("the risk of losing a player is said where the team counted on it, and only there", () => {
		const said = (stay: number | undefined) =>
			allWays({
				reasons: reasons({ gives: [player(1, { stay })] }),
				got: { players: [], picks: [first(2030)] },
				gave: { players: [asset(1, "Alex Sarr", 9000, SEASON)], picks: [] },
			}).map((way) =>
				/contract is up|contract running out|deal running out|free agent|expiring|leaving after|beyond this season|walk for nothing|where he plays next/.test(
					way,
				),
			);
		assert.isTrue(said(0.3).every(Boolean));
		assert.isFalse(said(0.95).some(Boolean));
	});

	test("only a team with a real chance talks about winning a championship", () => {
		const buys = (after: number[], record: TradeReasons["record"]) =>
			allWays({
				reasons: reasons({
					before: after.map((p) => p * 0.7),
					after,
					record,
					price: -0.1,
					gets: [player(1)],
				}),
				got: { players: [asset(1, "Killian Hayes")], picks: [] },
				gave: { players: [], picks: [first(2030), first(2031)] },
			});
		for (const way of buys([0.5, 0.4, 0.2], {
			season: SEASON,
			won: 50,
			lost: 14,
		})) {
			assert.include(way, "Killian Hayes");
			assert.notMatch(way, /not there yet|we're not close/i);
		}
		for (const way of buys([0.004, 0.006, 0.004], {
			season: SEASON,
			won: 18,
			lost: 25,
		})) {
			assert.notMatch(
				way,
				/can win (a|it)|position to (win|compete)|go after a champ|trying to win a champ|win it all/,
			);
		}
	});

	test("a contract the team was better off without is the reason given", () => {
		const ways = allWays({
			reasons: reasons({ gives: [player(1, { use: -0.02 })] }),
			got: none,
			gave: { players: [asset(1, "Frank Ntilikina", 39_000, 2031)], picks: [] },
		});
		for (const way of ways) {
			assert.match(way, /\$39 million a year through 2031|contract/);
		}
	});

	test("cap room and roster places are named as what they were for", () => {
		const said = (why: TradeReasons["why"]) =>
			allWays({
				reasons: reasons({ why, gives: [player(1)] }),
				got: none,
				gave: { players: [asset(1, "Tyreke Evans", 24_000, 2030)], picks: [] },
				phase: PHASE.RESIGN_PLAYERS,
			});
		for (const way of said("room")) {
			assert.include(way, "cap room");
		}
		for (const way of said("place")) {
			assert.include(way, "roster spots");
		}
	});

	test("a few weeks of a season is no record to speak of", () => {
		for (const way of allWays({
			reasons: reasons({
				record: { season: SEASON, won: 3, lost: 8 },
				gives: [player(1)],
			}),
			got: { players: [], picks: [first(2030)] },
			gave: { players: [asset(1, "Killian Hayes")], picks: [] },
		})) {
			assert.notInclude(way, "3-8");
		}
	});

	test("every kind of deal has something to say, and women are she", () => {
		const gender = "female" as const;
		const ways = [
			// Bench for bench, a player for nothing, picks for picks.
			...allWays({
				reasons: reasons({
					gives: [player(1, { rank: 14, leagueRank: 400, use: -0.001 })],
					gets: [player(2, { rank: 15, leagueRank: 420, use: -0.001 })],
				}),
				got: { players: [asset(2, "Ann Lee Jr.")], picks: [] },
				gave: { players: [asset(1, "Bo Day")], picks: [] },
				gender,
			}),
			...allWays({
				reasons: reasons({ gives: [player(1, { rank: 15, leagueRank: 480 })] }),
				got: none,
				gave: { players: [asset(1, "Bo Day")], picks: [] },
				gender,
			}),
			...allWays({
				reasons: reasons({ picks: { 5: 4, 6: 9 } }),
				got: { players: [], picks: [first(SEASON, 5)] },
				gave: { players: [], picks: [first(SEASON, 6), first(2031)] },
				phase: PHASE.DRAFT,
				gender,
			}),
			...allWays({
				reasons: reasons({ picks: { 5: 4, 6: 9 } }),
				gave: { players: [], picks: [first(SEASON, 5)] },
				got: { players: [], picks: [first(SEASON, 6), first(2031)] },
				phase: PHASE.DRAFT,
				gender,
			}),
			...allWays({
				reasons: reasons({ gives: [player(1, { age: 31, seasons: 6 })] }),
				got: { players: [], picks: [first(2030)] },
				gave: { players: [asset(1, "Bo Day")], picks: [] },
				gender,
			}),
		];
		for (const way of ways) {
			assert.notMatch(way, /\b(he|him|his)\b/i);
		}
	});
});

describe("a season of them", () => {
	// Sellers with nothing to tell them apart but the names: the hardest case.
	const trades = (n: number): EventBBGM[] =>
		Array.from({ length: n }, (_, i) => {
			const out = asset(i, `Player Number${String.fromCharCode(65 + i)}`);
			const seller = (i * 7) % 30;
			const buyer = (i * 11 + 3) % 30 === seller ? 29 : (i * 11 + 3) % 30;
			const picks = [first(2030, 2 * i), first(2031, 2 * i + 1)];
			return {
				type: "trade",
				eid: 1000 + 3 * i,
				season: SEASON,
				phase: PHASE.REGULAR_SEASON as Phase,
				tids: [seller, buyer],
				pids: [i],
				dpids: picks.map((dp) => dp.dpid),
				teams: [{ assets: picks }, { assets: [out] }],
				reasons: [
					reasons({ gives: [player(i)] }),
					reasons({
						before: [0.3, 0.2, 0.1],
						after: [0.4, 0.3, 0.1],
						record: { season: SEASON, won: 40, lost: 12 },
						gets: [player(i)],
					}),
				],
			} as unknown as EventBBGM;
		});
	const say = (events: readonly EventBBGM[]) =>
		statementsOf(events, { gender: "male", teamName: () => "Cavaliers" });

	// A player to team 1, which sent one to team 2, which paid team 0 in firsts.
	test("with three teams, each talks about the one it dealt with", () => {
		const names = ["Hawks", "Celtics", "Nets"];
		const star = asset(1, "Bo Day");
		const other = asset(2, "Al Ray");
		const picks = [first(2030), first(2031)];
		// (How a team talks goes by which team it is.)
		const sayIt = (eid: number, tid: number) =>
			statementsOf(
				[
					{
						type: "trade",
						eid,
						season: SEASON,
						phase: PHASE.REGULAR_SEASON as Phase,
						tids: [tid, tid + 1, tid + 2],
						pids: [1, 2],
						dpids: picks.map((dp) => dp.dpid),
						teams: [
							{ assets: picks.map((dp) => ({ ...dp, fromTid: tid + 2 })) },
							{ assets: [{ ...star, fromTid: tid }] },
							{ assets: [{ ...other, fromTid: tid + 1 }] },
						],
						reasons: [
							reasons({ gives: [player(1)] }),
							reasons({ gets: [player(1)], gives: [player(2)] }),
							reasons({ gets: [player(2)] }),
						],
					} as unknown as EventBBGM,
				],
				{ gender: "male", teamName: (team) => names[team - tid] },
			).get(eid)!;
		const heard = new Set<string>();
		for (let n = 0; n < 300; n++) {
			for (const [i, said] of sayIt(1 + n, n % 28).entries()) {
				assert.isDefined(said);
				for (const name of names) {
					if (said!.includes(name)) {
						heard.add(`${names[i]} on the ${name}`);
					}
				}
				// Who offered the picks is who they came from, not who got him.
				if (i === 0) {
					assert.notInclude(said, "Celtics offered");
				}
			}
		}
		assert.isFalse(heard.has("Hawks on the Hawks"));
		assert.include([...heard], "Hawks on the Nets");
	});

	test("teams don't say each other's lines", () => {
		const events = trades(30);
		const said = say(events);
		assert.strictEqual(said.size, 30);
		const seen = new Map<string, number>();
		for (const statements of said.values()) {
			for (const statement of statements) {
				assert.isDefined(statement);
				for (const sentence of statement!.split(/(?<=\.) /)) {
					// The words, whoever they are about.
					const words = sentence.replaceAll(/(Player )?Number[\WA-Z]/g, "X ");
					if (words.length > 40) {
						seen.set(words, (seen.get(words) ?? 0) + 1);
					}
				}
			}
		}
		const twice = [...seen.values()].filter((n) => n > 1).length;
		// (Thirty teams with one and the same reason between them.)
		assert.isBelow(twice / seen.size, 0.35);
		assert.isAtMost(Math.max(...seen.values()), 3);
	});

	test("what was said stays said: a later trade doesn't change it", () => {
		const events = trades(20);
		const all = say(events);
		const then = say(events.slice(0, 12));
		for (const [eid, statements] of then) {
			assert.deepStrictEqual(all.get(eid), statements);
		}
	});

	test("a team's second deal of the year remembers its first", () => {
		const events = trades(1);
		const again = structuredClone(events[0]!) as any;
		again.eid += 1;
		const other = trades(2)[1] as any;
		again.teams = other.teams;
		again.reasons = other.reasons;
		again.pids = other.pids;
		const ways = Array.from({ length: 40 }, (_, k) => {
			const copy = structuredClone([events[0]!, again]) as any[];
			copy[0].eid += 50 * k;
			copy[1].eid += 50 * k + 7;
			return say(copy).get(copy[1].eid)!.join(" ");
		});
		assert.isTrue(ways.some((way) => way.includes("earlier this season")));
	});
});
