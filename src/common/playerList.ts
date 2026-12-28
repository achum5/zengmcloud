// THE PLAYERS OF A FILE, AS IMPORT PLAYERS LISTS THEM: the few things about
// each that are on the screen, packed. A huge league's players, stats and
// all, are gigabytes, more than a phone can hold; this is a few hundred bytes
// for each of them. The ones picked are read from the file again
// (worker/core/league/pickedPlayers.ts), by where they are in it.

import {
	getContractAmount,
	getContractExp,
	getCurrentContract,
	getNearestContractAmount,
} from "./contracts.ts";
import type { Contract, PlayerInjury } from "./types.ts";

type DefaultContract = { amount: number; exp: number | undefined };

// For a player from a player export (either the current format with embedded contracts, or the legacy format with contract and salaries), the contract he had in some season, to use as the default when importing him. undefined if unknown.
const getExportedPlayerContract = (
	p: {
		contract?: { amount: number; exp: number };
		contractDemand?: { amount: number; exp: number };
		contracts?: Contract[];
		ratings: { season: number }[];
		salaries?: { amount: number; season: number }[];
		tid: number;
	},
	season: number,
): DefaultContract | undefined => {
	const latestSeason = p.ratings.at(-1)?.season === season;

	if (p.contracts) {
		if (latestSeason) {
			if (p.contractDemand) {
				return p.contractDemand;
			}

			const currentContract = getCurrentContract({
				contracts: p.contracts,
				tid: p.tid,
			});
			if (currentContract) {
				return {
					amount: getNearestContractAmount(currentContract, season),
					exp: getContractExp(currentContract),
				};
			}
		}

		const contract = p.contracts.findLast(
			(contract) => getContractAmount(contract, season) !== undefined,
		);
		if (contract) {
			return {
				amount: getContractAmount(contract, season)!,
				exp: undefined,
			};
		}

		return;
	}

	// Legacy format
	if (p.contract && latestSeason) {
		return p.contract;
	}

	const salaryRow = p.salaries?.find((row) => row.season === season);
	if (salaryRow) {
		return {
			amount: salaryRow.amount,
			exp: undefined,
		};
	}
};

// The season a player is imported as of, unless another one is picked.
export const getImportSeason = (p: {
	exportedSeason?: unknown;
	ratings: { season: number }[];
}): number =>
	typeof p.exportedSeason === "number"
		? p.exportedSeason
		: p.ratings.at(-1)!.season;

// Values there are only a few different ones of, each kept once.
class FewValues<T> {
	readonly values: (T | undefined)[] = [];
	private indexes = new Map<string | undefined, number>();

	indexOf(value: T | undefined) {
		const key = JSON.stringify(value);
		let index = this.indexes.get(key);
		if (index === undefined) {
			index = this.values.length;
			this.values.push(value);
			this.indexes.set(key, index);
		}
		return index;
	}
}

// (Passed between the worker and the page: data only.) Each array has an entry
// per player, the ones in `ratings` one per ratings row, the players' one
// after the other.
export type PlayerList = {
	length: number;
	firstNames: string[];
	lastNames: string[];
	bornYears: number[];
	injuries: Map<number, PlayerInjury>;
	seasons: number[];
	tids: number[];
	// The team he played for in the season he was exported as of, where the
	// file says one.
	exportedTids: Map<number, number>;
	contracts: Map<number, DefaultContract>;
	// Where each player's ratings rows start, and where the last one's end.
	ratingsStarts: number[];
	ratings: {
		seasons: Int32Array;
		ovrs: Float64Array;
		pots: Float64Array;
		pos: Uint16Array;
		skills: Uint16Array;
	};
	pos: (string | undefined)[];
	skills: (string[] | undefined)[];
};

export class PlayerListBuilder {
	private readonly list: Omit<PlayerList, "ratings" | "pos" | "skills"> = {
		length: 0,
		firstNames: [],
		lastNames: [],
		bornYears: [],
		injuries: new Map(),
		seasons: [],
		tids: [],
		exportedTids: new Map(),
		contracts: new Map(),
		ratingsStarts: [0],
	};
	private readonly ratings = {
		seasons: [] as number[],
		ovrs: [] as number[],
		pots: [] as number[],
		pos: [] as number[],
		skills: [] as number[],
	};
	private readonly pos = new FewValues<string>();
	private readonly skills = new FewValues<string[]>();

	add(p: any) {
		const { list, ratings } = this;
		const i = list.length;
		const season = getImportSeason(p);

		list.firstNames.push(p.firstName);
		list.lastNames.push(p.lastName);
		list.bornYears.push(p.born.year);
		list.seasons.push(season);
		list.tids.push(p.tid);
		if (
			p.injury &&
			(p.injury.type !== "Healthy" || p.injury.gamesRemaining !== 0)
		) {
			list.injuries.set(i, p.injury);
		}
		if (typeof p.exportedSeason === "number" && Array.isArray(p.stats)) {
			const row = p.stats.findLast((ps: any) => ps.season === season);
			if (row) {
				list.exportedTids.set(i, row.tid);
			}
		}
		const contract = getExportedPlayerContract(p, season);
		if (contract) {
			list.contracts.set(i, { amount: contract.amount, exp: contract.exp });
		}

		for (const pr of p.ratings) {
			ratings.seasons.push(pr.season);
			ratings.ovrs.push(pr.ovr ?? Number.NaN);
			ratings.pots.push(pr.pot ?? Number.NaN);
			ratings.pos.push(this.pos.indexOf(pr.pos));
			ratings.skills.push(this.skills.indexOf(pr.skills));
		}
		list.ratingsStarts.push(ratings.seasons.length);
		list.length += 1;
	}

	done(): PlayerList {
		const { seasons, ovrs, pots, pos, skills } = this.ratings;
		return {
			...this.list,
			ratings: {
				seasons: Int32Array.from(seasons),
				ovrs: Float64Array.from(ovrs),
				pots: Float64Array.from(pots),
				pos: Uint16Array.from(pos),
				skills: Uint16Array.from(skills),
			},
			pos: this.pos.values,
			skills: this.skills.values,
		};
	}
}

const valueOrUndefined = (value: number) =>
	Number.isNaN(value) ? undefined : value;

// His ratings in some season, or his last ones if he has none from then. (A
// table of all of the players asks for them, so nothing else is looked at.)
export const getListedRatings = (
	{ pos, ratings, ratingsStarts, skills }: PlayerList,
	i: number,
	season: number,
) => {
	const start = ratingsStarts[i]!;
	const last = ratingsStarts[i + 1]! - 1;
	let j = last;
	while (j >= start && ratings.seasons[j] !== season) {
		j -= 1;
	}
	const found = j >= start;
	if (!found) {
		j = last;
	}
	return {
		found,
		pos: pos[ratings.pos[j]!],
		ovr: valueOrUndefined(ratings.ovrs[j]!),
		pot: valueOrUndefined(ratings.pots[j]!),
		skills: skills[ratings.skills[j]!],
	};
};

export const getListedSeasons = (
	{ ratings, ratingsStarts }: PlayerList,
	i: number,
) =>
	Array.from(
		new Set(ratings.seasons.subarray(ratingsStarts[i], ratingsStarts[i + 1])),
	);
