// League-side plumbing for the contract-value model in common/contractValue.ts.
//
// EVERYTHING HERE IS IN MILLIONS, not the thousands the league file stores
// contracts in. That is because player.formatAll already hands back `salary` in
// millions, and it is what the tables display - converting once, here, beats
// converting at four call sites and getting one of them wrong.

import { getLiveShown } from "./liveGameShown.ts";
import { PHASE, PLAYER } from "../../common/constants.ts";
import {
	getContractValue,
	getDollarsPerWin,
	type ContractValueBreakdown,
} from "../../common/contractValue.ts";
import { idb } from "../db/index.ts";
import { g } from "./index.ts";
import { player } from "../core/index.ts";
import type { Player } from "../../common/types.ts";

export type ContractValueContext = {
	dollarsPerWin: number;
	minContract: number;
};

// One priced player, as the views see them after player.formatAll.
type PricedPlayer = {
	pid: number;
	salary?: number;
	stats?: { vorp?: number; gp?: number };
};

const settings = () => ({
	minContract: g.get("minContract") / 1000,
	salaryCap: g.get("salaryCap") / 1000,
});

// Only players actually being PAID that season set the price of a win.
//
// Free agents are the trap: they show up in the current-season player list with
// no salary for the season, so each one would contribute a full negative
// minimum to the above-the-floor budget. A league with a big free-agent pool
// could drive that budget to zero and price every win in the league at nothing.
const isUnderContract = (p: PricedPlayer) =>
	p.salary !== undefined && p.salary > 0;

export const contractValueInputs = (players: readonly PricedPlayer[]) =>
	players.filter(isUnderContract).map((p) => ({
		vorp: p.stats?.vorp,
		salary: p.salary!,
	}));

// Price a win from a set of players that has ALREADY been loaded league-wide.
// The views that show every player in a season call this, so the extra load
// below is only paid by the ones that don't (team pages).
//
// It must be the league-wide set, never a filtered one: calibrating off a
// single team would re-price wins against that team's own payroll, so a
// tanking roster would make its own scrubs look like bargains.
export const contractValueContextFrom = (
	players: readonly PricedPlayer[],
): ContractValueContext => {
	const { minContract, salaryCap } = settings();
	return {
		minContract,
		dollarsPerWin: getDollarsPerWin(contractValueInputs(players), {
			minContract,
			salaryCap,
		}),
	};
};

// Same thing for callers holding only part of the league (team finances), which
// have to go and read the rest of it.
// Everyone in the league that season, priced: salary, and the regular
// season's production.
const loadSeasonPlayers = async (season: number): Promise<PricedPlayer[]> =>
	priceSeason(
		season,
		onlyFromCache(season)
			? await playersInCache()
			: await idb.merged.players.getAll({ activeSeason: season }),
	);

// This season, until the playoffs are over: everyone who has played in it is
// in the cache.
const onlyFromCache = (season: number) =>
	season === g.get("season") && g.get("phase") <= PHASE.PLAYOFFS;

const playersInCache = () =>
	idb.cache.players.indexGetAll("playersByTid", [PLAYER.FREE_AGENT, Infinity]);

const priceSeason = async (
	season: number,
	playersAll: Player[],
): Promise<PricedPlayer[]> =>
	player.formatAll(playersAll, {
		attrs: ["pid", "salary"],
		stats: ["vorp", "gp"],
		season,
		showNoStats: true,
		showRookies: true,
		// (Traded in the middle of it: all of his season, not his last team's.)
		mergeStats: "totOnly",
		// (Pages only: a game still being played live isn't in it yet.)
		liveShown: season === g.get("season") ? await getLiveShown() : undefined,
	});

export const loadContractValueContext = async (
	season: number,
): Promise<ContractValueContext> =>
	contractValueContextFrom(await loadSeasonPlayers(season));

// Each player's contract value for the season, by pid - his regular season's
// production against his salary, whatever games a table is showing (the
// playoffs, one series of them): it is the season's contract that is priced,
// not a handful of games against a whole year's pay.
export const loadSeasonContractValues = async (
	season: number,
): Promise<Map<number, ContractValueBreakdown>> => {
	const players = await loadSeasonPlayers(season);
	const context = contractValueContextFrom(players);
	const values = new Map<number, ContractValueBreakdown>();
	for (const p of players) {
		const value = valueForPlayer(p, context);
		if (value !== undefined) {
			values.set(p.pid, value);
		}
	}
	return values;
};

// Prices for several seasons at once, for the player page's salary history.
//
// Cached, because each season costs a pass over everyone who played it and a
// career can span twenty of them. A COMPLETED season's payroll and production
// never change again, so that pass is worth doing exactly once - but the
// current season moves with every game, so it is deliberately never cached.
// Keyed by league too: lids get recycled, and pricing one league's wins with
// another league's payroll would be silently wrong.
const contextCache = new Map<string, ContractValueContext>();

export const loadContractValueContexts = async (
	seasons: readonly number[],
): Promise<Map<number, ContractValueContext>> => {
	const lid = g.get("lid");
	const currentSeason = g.get("season");
	const cacheable = (season: number) => season !== currentSeason;
	const key = (season: number) => `${lid}:${season}`;

	const out = new Map<number, ContractValueContext>();
	const missing: number[] = [];
	for (const season of new Set(seasons)) {
		const cached = cacheable(season)
			? contextCache.get(key(season))
			: undefined;
		if (cached) {
			out.set(season, cached);
		} else {
			missing.push(season);
		}
	}

	// Off disk once for all of the seasons, not once for each: most players
	// in one of them are in the next one too.
	const toRead = missing.filter((season) => !onlyFromCache(season));
	const playersRead =
		toRead.length > 0
			? await idb.merged.players.getAll({
					activeSeasons: [Math.min(...toRead), Math.max(...toRead)],
				})
			: [];

	await Promise.all(
		missing.map(async (season) => {
			const context = contractValueContextFrom(
				await priceSeason(
					season,
					onlyFromCache(season)
						? await playersInCache()
						: playersRead.filter(
								(p) => p.draft.year < season && p.retiredYear >= season,
							),
				),
			);
			out.set(season, context);
			if (cacheable(season)) {
				contextCache.set(key(season), context);
			}
		}),
	);

	return out;
};

// Undefined - rendered as a blank cell rather than a number - whenever there is
// no production to price. A rookie who has not played is not a bad contract,
// and a preseason table of every player showing a large negative would be
// actively misleading.
export const valueForPlayer = (
	p: PricedPlayer,
	{ dollarsPerWin, minContract }: ContractValueContext,
): ContractValueBreakdown | undefined => {
	if (!isUnderContract(p) || !p.stats || (p.stats.gp ?? 0) <= 0) {
		return undefined;
	}
	const salary = p.salary!;
	const vorp = p.stats.vorp ?? 0;
	return {
		...getContractValue({ vorp, salary }, minContract, dollarsPerWin),
		// Carried through so the UI can show the sum, not just its answer.
		vorp,
		salary,
		dollarsPerWin,
		minContract,
	};
};
