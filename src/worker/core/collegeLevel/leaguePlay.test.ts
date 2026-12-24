import { assert, test } from "vitest";
import { confProfile, leagueGames } from "./calendar.ts";
import { confRounds, pairKey, podRounds, type Pair } from "./leaguePlay.ts";
import { COLLEGE_CONFERENCES } from "../../../common/collegeSchools.ts";

const sidsOf = (n: number) => Array.from({ length: n }, (_, i) => 100 + i);

// Every school's games, home games less away, and each pair's meetings (the
// round and the home school).
const tally = (sids: number[], rounds: Pair[][]) => {
	const games = new Map(sids.map((sid) => [sid, 0]));
	const homeLessAway = new Map(sids.map((sid) => [sid, 0]));
	const meetings = new Map<string, { round: number; home: number }[]>();
	for (const [r, round] of rounds.entries()) {
		const busy = round.flat();
		assert.strictEqual(new Set(busy).size, busy.length, "once a round");
		for (const [home, away] of round) {
			games.set(home, games.get(home)! + 1);
			games.set(away, games.get(away)! + 1);
			homeLessAway.set(home, homeLessAway.get(home)! + 1);
			homeLessAway.set(away, homeLessAway.get(away)! - 1);
			const key = pairKey(home, away);
			meetings.set(key, [...(meetings.get(key) ?? []), { round: r, home }]);
		}
	}
	return { games, homeLessAway, meetings };
};

// Alex 12-23: Gonzaga and Fresno State three times in a season. The new
// nine-school Pac-12 was given the Atlantic 10's 18 games; really it plays
// a 16-game home and home, as every league its size does.
test("no third meetings, whatever size realignment leaves a conference", () => {
	const conf = (key: string) => {
		const cid = COLLEGE_CONFERENCES.findIndex((c) => c.key === key);
		return { cid, tier: 3 as const };
	};
	assert.strictEqual(
		confProfile({ cid: 31, tier: 2, key: "PAC12" }, 9).games,
		16,
	);
	// Real 2026-27 leagues at their new sizes.
	for (const [key, n, games] of [
		["ACC", 18, 18],
		["ASUN", 8, 14],
		["BSKY", 11, 20],
		["BW", 12, 22],
		["CUSA", 10, 18],
		["HOR", 12, 20],
		["MAC", 12, 22],
		["MWC", 10, 18],
		["NEC", 9, 16],
		["OVC", 9, 16],
		["SOCON", 11, 20],
		["SUM", 8, 14],
		["WAC", 9, 16],
		["WCC", 10, 16],
	] as const) {
		assert.strictEqual(confProfile(conf(key), n).games, games, key);
	}
	for (const { key } of COLLEGE_CONFERENCES) {
		for (let n = 8; n <= 20; n++) {
			const { games } = confProfile(conf(key), n);
			assert.isAtMost(games, 2 * (n - 1), `${key} of ${n}`);
			assert.isAtLeast(games, n - 1, `${key} of ${n}`);
		}
	}
	// (2025-26's WAC of seven really did go three times round.)
	assert.strictEqual(leagueGames({ games: 18 }, 7), 18);
});

test("a conference's rounds: games, home and away, rematches", () => {
	for (const [n, games, skips] of [
		[2, 3, 0],
		[5, 12, 0],
		[7, 18, 0],
		[8, 14, 0],
		[9, 16, 0],
		[10, 16, 0],
		[10, 18, 0],
		[11, 20, 0],
		[12, 18, 0],
		[13, 18, 0],
		[13, 20, 0],
		[14, 18, 1],
		[16, 18, 0],
		[18, 18, 1],
		[18, 20, 0],
	] as const) {
		const what = `${n} schools, ${games} games`;
		const sids = sidsOf(n);
		const rivals: Pair[] = [[sids[1]!, sids[0]!]];
		const { rounds } = confRounds(sids, games, rivals, skips);
		const { games: played, homeLessAway, meetings } = tally(sids, rounds);
		for (const sid of sids) {
			assert.strictEqual(played.get(sid), games, what);
			assert.isAtMost(Math.abs(homeLessAway.get(sid)!), games % 2, what);
		}
		assert.strictEqual((n * (n - 1)) / 2 - meetings.size, (n * skips) / 2);
		const counts = [...meetings.values()].map((list) => list.length);
		assert.isAtMost(Math.max(...counts), Math.ceil(games / (n - 1 - skips)));
		for (const list of meetings.values()) {
			for (let i = 1; i < list.length; i++) {
				assert.notStrictEqual(list[i]!.home, list[i - 1]!.home, what);
				if (n >= 7) {
					assert.isAtLeast(list[i]!.round - list[i - 1]!.round, 4, what);
				}
			}
		}
		// Rivals end the season.
		const last = rounds.at(-1)!.map(([a, b]) => pairKey(a, b));
		assert.include(last, pairKey(...rivals[0]!), what);
	}
});

test("travel partners' weekends: as many at home as away", () => {
	for (const [n, games] of [
		[8, 14],
		[10, 18],
		[11, 20],
		[12, 18],
		[12, 20],
		[12, 22],
	] as const) {
		const what = `${n} schools, ${games} games`;
		const sids = sidsOf(n);
		const { rounds } = podRounds(sids, games, [], (a, b) => Math.abs(a - b))!;
		const { games: played, homeLessAway, meetings } = tally(sids, rounds);
		for (const sid of sids) {
			assert.strictEqual(played.get(sid), games, what);
			assert.strictEqual(homeLessAway.get(sid), 0, what);
		}
		for (const list of meetings.values()) {
			assert.isAtMost(list.length, 2, what);
			if (list.length === 2) {
				assert.notStrictEqual(list[0]!.home, list[1]!.home, what);
				assert.isAtLeast(list[1]!.round - list[0]!.round, 3, what);
			}
		}
	}
});
