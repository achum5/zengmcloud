// A LEAGUE TO WRITE RECAPS ABOUT.
//
// Builds a 30-team league, plays it with the real engine (GameSim) and stores
// the games the way the game stores them, so the real recap path can be run
// over every day. Shared by the recap corpus (recapCorpus.test.ts, a long run
// read by a person) and the simmed recap tests (recapSimmed.test.ts, a short
// run checked in CI).
//
// common/random.ts calls Math.random directly, so a run is only the same
// league twice when the caller seeds it: see withSeededRandom.

import { resetCache, resetG } from "./helpers.ts";
import { idb } from "../worker/db/index.ts";
import { g, helpers } from "../worker/util/index.ts";
import { PHASE } from "../common/constants.ts";
import { player, team } from "../worker/core/index.ts";
import { createGameSim } from "../worker/core/GameSim.ts";
import { encodeTimeline } from "../worker/util/gameTimeline.ts";
import { processTeam } from "../worker/core/game/loadTeams.ts";
import { createRandomPlayers } from "../worker/core/league/create/createRandomPlayers.ts";
import { DEFAULT_LEVEL } from "../common/budgetLevels.ts";
import type { Game } from "../common/types.ts";

export const NUM_TEAMS = 30;

export const rngFromSeed = (seed: number): (() => number) => {
	let a = seed >>> 0;
	return () => {
		a += 0x6d2b79f5;
		let t = a;
		t = Math.imul(t ^ (t >>> 15), t | 1);
		t ^= t + Math.imul(t ^ (t >>> 7), t | 61);
		return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
	};
};

const stubLeagueDb = () => {
	const store = {
		index: () => store,
		getAll: async () => [],
		get: async () => undefined,
		async *iterate() {},
	};
	(idb as any).league = {
		transaction: () => ({
			store,
			objectStore: () => store,
			done: Promise.resolve(),
		}),
		getAll: async () => [],
		get: async () => undefined,
	};
};

const STAT_KEYS = [
	"min",
	"fg",
	"fga",
	"tp",
	"tpa",
	"ft",
	"fta",
	"orb",
	"drb",
	"ast",
	"stl",
	"blk",
	"tov",
	"pf",
	"pts",
] as const;

// Distinct, plausible names. The generator's name data isn't loaded under test
// (every player comes out "FirstName LastName"), and a corpus where everyone
// shares a name can't show a recap naming the same man twice.
const FIRST = [
	"Marcus",
	"Devin",
	"Tyrese",
	"Jalen",
	"Cade",
	"Anthony",
	"Darius",
	"Evan",
	"Franz",
	"Grant",
	"Herb",
	"Isaiah",
	"Jaden",
	"Keegan",
	"Lonnie",
	"Miles",
	"Naji",
	"Obi",
	"Payton",
	"Quentin",
	"Reggie",
	"Scoot",
	"Trey",
	"Ausar",
	"Vince",
	"Walker",
	"Xavier",
	"Yuta",
	"Zeke",
	"Amen",
	"Bennedict",
	"Corey",
];
const LAST = [
	"Brooks",
	"Carter",
	"Dunn",
	"Ellis",
	"Foster",
	"Green",
	"Hayes",
	"Ingram",
	"Jackson",
	"King",
	"Lowry",
	"Mathis",
	"Nowell",
	"Oakley",
	"Porter",
	"Quinn",
	"Reed",
	"Sharpe",
	"Turner",
	"Underwood",
	"Vaughn",
	"Wallace",
	"York",
	"Zeller",
	"Bishop",
	"Crowder",
	"Dawkins",
	"Everett",
	"Flagg",
	"Gilmore",
	"Harper",
	"Iverson",
	"Jennings",
	"Knight",
	"Lambert",
	"Monroe",
	"Nash",
	"Owens",
	"Pierce",
	"Rivers",
	"Simmons",
	"Thompson",
	"Vance",
	"Webb",
	"Young",
	"Abbott",
	"Barnes",
	"Coleman",
	"Drummond",
	"Fields",
	"Garland",
	"Holiday",
	"Johnson",
	"Kidd",
	"Lillard",
	"Murray",
	"Nance",
	"Oliver",
	"Parker",
	"Randle",
];

// Math.random overridden for the duration of fn, so player generation and
// GameSim are the same league every time for a given seed.
export const withSeededRandom = async <T>(
	seed: number,
	fn: () => Promise<T>,
): Promise<T> => {
	const realRandom = Math.random;
	Math.random = rngFromSeed(seed * 7919 + 13);
	try {
		return await fn();
	} finally {
		Math.random = realRandom;
	}
};

// Plays `days` days of a regular season (a team plays roughly every other
// day), then, with `playoffs`, a whole bracket through the Finals. Returns
// the season and the last day played.
export const simRecapLeague = async ({
	days: DAYS,
	seed: SEED,
	playoffs: PLAYOFFS,
}: {
	days: number;
	seed: number;
	playoffs: boolean;
}): Promise<{ season: number; lastDay: number }> => {
	resetG();
	g.setWithoutSavingToDB("numActiveTeams", NUM_TEAMS);
	g.setWithoutSavingToDB("numTeams", NUM_TEAMS);
	g.setWithoutSavingToDB("userTids", []);
	g.setWithoutSavingToDB("userTid", 0);
	g.setWithoutSavingToDB("realisticFaces", false);
	g.setWithoutSavingToDB("phase", PHASE.REGULAR_SEASON);

	const teams: any[] = [];
	const NAMES = [
		["Atlanta", "Hawks", "ATL"],
		["Boston", "Celtics", "BOS"],
		["Brooklyn", "Nets", "BKN"],
		["Charlotte", "Hornets", "CHA"],
		["Chicago", "Bulls", "CHI"],
		["Cleveland", "Cavaliers", "CLE"],
		["Dallas", "Mavericks", "DAL"],
		["Denver", "Nuggets", "DEN"],
		["Detroit", "Pistons", "DET"],
		["Golden State", "Warriors", "GSW"],
		["Houston", "Rockets", "HOU"],
		["Indiana", "Pacers", "IND"],
		["Los Angeles", "Clippers", "LAC"],
		["Los Angeles", "Lakers", "LAL"],
		["Memphis", "Grizzlies", "MEM"],
		["Miami", "Heat", "MIA"],
		["Milwaukee", "Bucks", "MIL"],
		["Minnesota", "Timberwolves", "MIN"],
		["New Orleans", "Pelicans", "NOP"],
		["New York", "Knicks", "NYK"],
		["Oklahoma City", "Thunder", "OKC"],
		["Orlando", "Magic", "ORL"],
		["Philadelphia", "76ers", "PHI"],
		["Phoenix", "Suns", "PHX"],
		["Portland", "Trail Blazers", "POR"],
		["Sacramento", "Kings", "SAC"],
		["San Antonio", "Spurs", "SAS"],
		["Toronto", "Raptors", "TOR"],
		["Utah", "Jazz", "UTA"],
		["Washington", "Wizards", "WAS"],
	];
	for (let tid = 0; tid < NUM_TEAMS; tid++) {
		const [region, name, abbrev] = NAMES[tid]!;
		teams.push(
			team.generate({
				tid,
				cid: tid % 2,
				did: tid % 2,
				region,
				name,
				abbrev,
				pop: 18 ** (tid / Math.max(1, NUM_TEAMS - 1)),
				imgURL: "",
			} as any),
		);
	}
	const players = await createRandomPlayers({
		activeTids: teams.map((t) => t.tid),
		onlyFreeAgents: false,
		scoutingLevel: DEFAULT_LEVEL,
		teams,
	});
	await resetCache({ players, teams, draftPicks: [] });
	stubLeagueDb();
	for (let tid = 0; tid < NUM_TEAMS; tid++) {
		const t = (await idb.cache.teams.get(tid))!;
		await idb.cache.teamSeasons.add(team.genSeasonRow(t) as any);

		// Synthetic franchise history, so a title clinch has a past to talk
		// about: a third of the league has never won, a third won last year
		// (back-to-back if they repeat), a third won twice, years ago.
		const numRounds = g.get("numGamesPlayoffSeries").length;
		const currentSeason = g.get("season");
		const titleBacks = tid % 3 === 0 ? [] : tid % 3 === 1 ? [1] : [6, 3];
		for (let back = 1; back <= 6; back++) {
			const row = team.genSeasonRow(t) as any;
			row.season = currentSeason - back;
			row.playoffRoundsWon = titleBacks.includes(back) ? numRounds : 0;
			await idb.cache.teamSeasons.add(row);
		}
	}

	// valueNoPot drives GameSim's rotation; freshly generated players have none,
	// and without it every team plays five men all forty-eight minutes.
	let n = 0;
	for (const p of await idb.cache.players.indexGetAll("playersByTid", [
		0,
		Infinity,
	])) {
		await player.updateValues(p);
		// Surnames spread across the league, the way they are in a real one -
		// teammates rarely share one, and now and then two men in a game do -
		// with the first name stepping so no two men share both.
		p.lastName = LAST[n % LAST.length]!;
		p.firstName = FIRST[(n * 7 + Math.floor(n / LAST.length)) % FIRST.length]!;
		n += 1;
		await idb.cache.players.put(p);
	}
	// Starters by the depth chart every club keeps, best first. In creation
	// order a 12-minute man started and a 31-minute one came off the bench,
	// and the corpus said "the bench outscored" twice as often as a real
	// league does.
	for (let tid = 0; tid < NUM_TEAMS; tid++) {
		await team.rosterAutoSort(tid);
	}

	const season = g.get("season");
	const rng = rngFromSeed(SEED);
	let gid = 1;
	const nextPlayDay = new Map<number, number>();

	const loadSide = async (tid: number) => {
		const [t, teamSeason, ps] = await Promise.all([
			idb.cache.teams.get(tid),
			idb.cache.teamSeasons.indexGet("teamSeasonsBySeasonTid", [season, tid]),
			idb.merged.players.getAll({ tid }),
		]);
		if (!t || !teamSeason) {
			return undefined;
		}
		return processTeam(t, teamSeason, ps);
	};

	// The injuries this game's sim handed out, by pid, for its box score.
	const newInjuries = new Map<
		number,
		{ type: string; gamesRemaining: number }
	>();

	const buildGameRow = (
		result: any,
		gameId: number,
		day: number,
		w: number,
		playoffs: boolean,
	) => {
		const row: any = {
			gid,
			day,
			season,
			att: 18000,
			clutchPlays: (result.clutchPlays ?? []).map((c: any) => `${c.text}.`),
			flow: result.flow,
			// The score log, kept the way writeGameStats keeps it.
			...(result.timeline
				? (({ scoring, scorers, periodEnds }) => ({
						scoring,
						scorers,
						periodEnds,
					}))(encodeTimeline(result.timeline))
				: {}),
			numPlayersOnCourt: result.numPlayersOnCourt ?? 5,
			numPeriods: g.get("numPeriods"),
			overtimes: result.overtimes ?? 0,
			playoffs,
			scoringSummary: result.scoringSummary ?? [],
			won: { tid: result.team[w].id, pts: result.team[w].stat.pts },
			lost: { tid: result.team[1 - w].id, pts: result.team[1 - w].stat.pts },
			teams: [0, 1].map((j) => {
				const t = result.team[j];
				const out: any = {
					tid: t.id,
					ovr: t.ovr,
					pts: t.stat.pts,
					ptsQtrs: t.stat.ptsQtrs,
					players: [],
				};
				for (const k of STAT_KEYS) {
					out[k] = t.stat[k] ?? 0;
				}
				for (const sp of t.player) {
					// Hurt in this game: the box score carries the new injury
					// marked as such, as game/writePlayerStats does, so a recap
					// can say who went down.
					const hurt = newInjuries.get(sp.id);
					const line: any = {
						pid: sp.id,
						name: sp.name,
						pos: sp.pos,
						injury: hurt
							? {
									type: hurt.type,
									gamesRemaining: hurt.gamesRemaining,
									newThisGame: true,
								}
							: sp.injury,
					};
					for (const k of STAT_KEYS) {
						line[k] = sp.stat[k] ?? 0;
					}
					line.pm = sp.stat.pm ?? 0;
					line.gs = sp.stat.gs ?? 0;
					out.players.push(line);
				}
				return out;
			}),
		};
		return row;
	};

	for (let day = 1; day <= DAYS; day++) {
		for (const p of await idb.cache.players.indexGetAll("playersByTid", [
			0,
			Infinity,
		])) {
			if (p.injury.gamesRemaining > 0) {
				p.injury.gamesRemaining -= 1;
				if (p.injury.gamesRemaining <= 0) {
					p.injury = { type: "Healthy", gamesRemaining: 0 };
				}
				await idb.cache.players.put(p);
			}
		}

		// A real cadence, not every team every night: a team plays roughly
		// every other day, now and then on consecutive nights, now and then
		// with an extra day off - so back-to-backs, rest days and the next game
		// all happen at the rates a recap would meet in a real league.
		const tids = Array.from({ length: NUM_TEAMS }, (_, i) => i).filter(
			(tid) => (nextPlayDay.get(tid) ?? 1) <= day,
		);
		if (tids.length % 2 === 1) {
			tids.pop();
		}
		for (let i = tids.length - 1; i > 0; i--) {
			const j = Math.floor(rng() * (i + 1));
			[tids[i], tids[j]] = [tids[j]!, tids[i]!];
		}

		for (let i = 0; i + 1 < tids.length; i += 2) {
			const home = await loadSide(tids[i]!);
			const away = await loadSide(tids[i + 1]!);
			if (!home || !away) {
				continue;
			}
			const result: any = createGameSim({
				gid,
				day,
				teams: helpers.deepCopy([home, away]) as any,
				doPlayByPlay: false,
				homeCourtFactor: 1,
				neutralSite: false,
				allStarGame: false,
				baseInjuryRate: g.get("injuryRate"),
			} as any).run();

			const w = result.team[0].stat.pts > result.team[1].stat.pts ? 0 : 1;
			newInjuries.clear();
			for (const j of [0, 1] as const) {
				for (const sp of result.team[j].player) {
					if (sp.newInjury) {
						const p = await idb.cache.players.get(sp.id);
						if (p && p.injury.gamesRemaining === 0) {
							p.injury = player.injury(DEFAULT_LEVEL);
							await idb.cache.players.put(p);
							newInjuries.set(sp.id, p.injury);
						}
					}
				}
			}
			const row = buildGameRow(result, gid, day, w, false);
			await idb.cache.games.add(row as Game);
			for (const tid of [result.team[0].id, result.team[1].id]) {
				const r = rng();
				nextPlayDay.set(tid, day + (r < 0.2 ? 1 : r < 0.85 ? 2 : 3));
			}

			for (const j of [0, 1] as const) {
				const ts = await idb.cache.teamSeasons.indexGet(
					"teamSeasonsBySeasonTid",
					[season, result.team[j].id],
				);
				if (ts) {
					if (j === w) {
						ts.won += 1;
					} else {
						ts.lost += 1;
					}
					(ts as any).gp = ts.won + ts.lost;
					await idb.cache.teamSeasons.put(ts);
				}
			}
			gid += 1;
		}
	}

	// A first round, played out for real. genPlayoffSeries is not used - it
	// wants a whole league phase behind it - but the shape it produces is, so
	// seriesForGame reads the bracket exactly as it does in the app: eight
	// teams a conference, 1v8 through 4v5, best of seven, home games in the
	// 2-2-1-1-1 pattern the seeding implies.
	let lastDay = DAYS;
	if (PLAYOFFS) {
		const standings = await Promise.all(
			teams.map(async (t) => {
				const ts = await idb.cache.teamSeasons.indexGet(
					"teamSeasonsBySeasonTid",
					[season, t.tid],
				);
				return {
					tid: t.tid,
					cid: t.cid,
					won: ts?.won ?? 0,
					lost: ts?.lost ?? 0,
				};
			}),
		);
		const seedsByConf = [0, 1].map((cid) =>
			standings
				.filter((t) => t.cid === cid)
				.sort((a, b) => b.won - a.won || a.tid - b.tid)
				.slice(0, 8),
		);
		const matchups: any[] = [];
		for (const conf of seedsByConf) {
			for (let i = 0; i < 4; i++) {
				const high = conf[i]!;
				const low = conf[7 - i]!;
				matchups.push({
					home: { tid: high.tid, cid: high.cid, seed: i + 1, won: 0 },
					away: { tid: low.tid, cid: low.cid, seed: 8 - i, won: 0 },
					gids: [] as number[],
				});
			}
		}
		// The whole bracket, played through the Finals, so the deep-playoff
		// recaps - conference finals, the Finals, the title clinch - are
		// measured like everything else instead of shipping untested.
		const allSeries: any[][] = [matchups, [], [], []];
		await idb.cache.playoffSeries.add({
			season,
			currentRound: 0,
			series: allSeries,
		} as any);

		// Game n of a best-of-seven is at the higher seed for 1, 2, 5, 7.
		const homeIsHigher = [true, true, false, false, true, false, true];
		const wonBy = new Map(standings.map((t) => [t.tid, t.won]));
		// The better regular-season record hosts the next series.
		const mk = (a: any, b: any) => {
			const [home, away] =
				(wonBy.get(a.tid) ?? 0) >= (wonBy.get(b.tid) ?? 0) ? [a, b] : [b, a];
			return {
				home: { ...home, won: 0 },
				away: { ...away, won: 0 },
				gids: [] as number[],
			};
		};
		let day = DAYS;
		for (let round = 0; round < 4; round++) {
			const roundMatchups = allSeries[round]!;
			if (roundMatchups.length === 0) {
				break;
			}
			for (let gameNo = 1; gameNo <= 7; gameNo++) {
				day += 1;
				let played = false;
				for (const matchup of roundMatchups) {
					if (matchup.home.won === 4 || matchup.away.won === 4) {
						continue;
					}
					const higherHome = homeIsHigher[gameNo - 1]!;
					const homeTid = higherHome ? matchup.home.tid : matchup.away.tid;
					const awayTid = higherHome ? matchup.away.tid : matchup.home.tid;
					const home = await loadSide(homeTid);
					const away = await loadSide(awayTid);
					if (!home || !away) {
						continue;
					}
					played = true;
					const result: any = createGameSim({
						gid,
						day,
						teams: helpers.deepCopy([home, away]) as any,
						doPlayByPlay: false,
						homeCourtFactor: 1,
						neutralSite: false,
						allStarGame: false,
						baseInjuryRate: g.get("injuryRate"),
					} as any).run();
					const w = result.team[0].stat.pts > result.team[1].stat.pts ? 0 : 1;
					const row = buildGameRow(result, gid, day, w, true);
					await idb.cache.games.add(row as Game);
					matchup.gids.push(gid);
					const winnerTid = result.team[w].id;
					if (matchup.home.tid === winnerTid) {
						matchup.home.won += 1;
					} else {
						matchup.away.won += 1;
					}
					gid += 1;
				}
				if (!played) {
					day -= 1;
					break;
				}
				lastDay = day;
				const series = await idb.cache.playoffSeries.get(season);
				if (series) {
					(series as any).series = allSeries;
					(series as any).currentRound = round;
					await idb.cache.playoffSeries.put(series);
				}
			}
			// Winners advance: 1v8 meets 4v5 and 2v7 meets 3v6 within each
			// conference, conference finals within, the Finals across.
			const winners = roundMatchups.map((m) =>
				m.home.won === 4 ? m.home : m.away,
			);
			if (round === 0) {
				for (const base of [0, 4]) {
					allSeries[1]!.push(
						mk(winners[base + 0], winners[base + 3]),
						mk(winners[base + 1], winners[base + 2]),
					);
				}
			} else if (round === 1) {
				allSeries[2]!.push(
					mk(winners[0], winners[1]),
					mk(winners[2], winners[3]),
				);
			} else if (round === 2) {
				allSeries[3]!.push(mk(winners[0], winners[1]));
			}
			// A travel day between rounds.
			day += 1;
		}
		g.setWithoutSavingToDB("phase", PHASE.PLAYOFFS);
	}

	return { season, lastDay };
};
