import { idb } from "../../db/index.ts";
import { g, helpers } from "../../util/index.ts";
import { last, range } from "../../../common/utils.ts";
import type { NonEmptyArray, Team } from "../../../common/types.ts";
import {
	getEnabledJerseyNumbers,
	getJerseyNumberWeightsForPos,
	isJerseyNumberEnabled,
} from "../../../common/jerseyNumbers.ts";
import { choice } from "../../../common/random.ts";
import { defaultJerseyNumbers } from "./defaultJerseyNumbers.ts";

const getJerseyNumbers = () => {
	return g.get("jerseyNumbers") ?? defaultJerseyNumbers;
};

export const isJerseyNumberAllowedForPos = (
	jerseyNumber: string,
	pos: string,
) => {
	return isJerseyNumberEnabled(
		getJerseyNumberWeightsForPos(getJerseyNumbers(), pos),
		jerseyNumber,
	);
};

export const getTeammateJerseyNumbers = async (
	tid: number,
	pidsIgnore: number[],
) => {
	const pidsIgnoreSet = new Set(pidsIgnore);
	const jerseyNumbers = [];

	if (tid >= 0) {
		const teammates = (
			await idb.cache.players.indexGetAll("playersByTid", tid)
		).filter((p) => !pidsIgnoreSet.has(p.pid));
		for (const p of teammates) {
			const teamJerseyNumber = p.jerseyNumber;
			if (teamJerseyNumber) {
				jerseyNumbers.push(teamJerseyNumber);
			}
		}
	}

	return jerseyNumbers;
};

// The numbers a team doesn't hand out: its retired numbers, and its
// pre-retired ones (preRetiredJerseyNumbers.ts), which only the player each
// is held for may wear (wearers: the players being numbered). Numbers
// retired or held for pidsAllowed are not included, so they can still be
// worn.
export const heldJerseyNumbers = (
	t: Pick<Team, "retiredJerseyNumbers" | "preRetiredJerseyNumbers"> | undefined,
	{
		wearers = [],
		pidsAllowed = [],
	}: {
		wearers?: number[];
		pidsAllowed?: number[];
	} = {},
) => {
	return [
		...(t?.retiredJerseyNumbers ?? [])
			.filter((row) => row.pid === undefined || !pidsAllowed.includes(row.pid))
			.map((row) => row.number),
		...(t?.preRetiredJerseyNumbers ?? [])
			.filter(
				(row) => !wearers.includes(row.pid) && !pidsAllowed.includes(row.pid),
			)
			.map((row) => row.number),
	];
};

const getRetiredJerseyNumbers = async (
	tid: number,
	options?: Parameters<typeof heldJerseyNumbers>[1],
) => {
	if (tid < 0) {
		return [];
	}

	return heldJerseyNumbers(await idb.cache.teams.get(tid), options);
};

// Numbers worn by teammates (other than pidsIgnore) or held by the team (retired or pre-retired, except for pidsRetiredAllowed)
export const getUnavailableJerseyNumbers = async (
	tid: number,
	pidsIgnore: number[],
	pidsRetiredAllowed: number[] = [],
) => {
	return new Set([
		...(await getTeammateJerseyNumbers(tid, pidsIgnore)),
		...(await getRetiredJerseyNumbers(tid, {
			wearers: pidsIgnore,
			pidsAllowed: pidsRetiredAllowed,
		})),
	]);
};

// When every number in the settings is taken, pick from 100-199, then 200-299, etc.
const genOverflowJerseyNumber = (taken: Set<string>) => {
	for (let prefix = 1; ; prefix++) {
		const candidates = range(prefix * 100, (prefix + 1) * 100)
			.map(String)
			.filter((jerseyNumber) => !taken.has(jerseyNumber));
		if (candidates.length > 0) {
			return choice(candidates);
		}
	}
};

const genJerseyNumber = async (
	p: {
		pid?: number;
		tid: number;
		jerseyNumber?: string;
		ratings: NonEmptyArray<{
			pos: string;
		}>;
		stats: {
			jerseyNumber?: string;
		}[];
	},

	// When this is undefined, it'll read from the database to find what it should be. But that won't work during league creation. Also sometimes "teamJerseyNumbersInput" needs to be overwritten, like when processing trades
	teamJerseyNumbersInput?: string[],
	retiredJerseyNumbersInput?: string[],
): Promise<string> => {
	const prevJerseyNumber = helpers.getJerseyNumber(p);
	if (p.tid < 0 && prevJerseyNumber !== undefined) {
		return prevJerseyNumber;
	}

	const taken = new Set([
		...(teamJerseyNumbersInput ??
			(await getTeammateJerseyNumbers(
				p.tid,
				p.pid !== undefined ? [p.pid] : [],
			))),
		...(retiredJerseyNumbersInput ??
			(await getRetiredJerseyNumbers(p.tid, {
				wearers: p.pid !== undefined ? [p.pid] : [],
			}))),
	]);
	const isAvailable = (jerseyNumber: string) => !taken.has(jerseyNumber);

	if (prevJerseyNumber && isAvailable(prevJerseyNumber)) {
		// Keep old jersey number if it is available, even if it's not in the settings or not allowed for the player's position
		return prevJerseyNumber;
	}

	const source = getJerseyNumbers();

	// Position ranges are strict, and within them some numbers are more common than others
	const positionWeights = getJerseyNumberWeightsForPos(
		source,
		last(p.ratings).pos,
	);
	const positionCandidates =
		getEnabledJerseyNumbers(positionWeights).filter(isAvailable);
	if (positionCandidates.length > 0) {
		return choice(
			positionCandidates,
			(jerseyNumber) => positionWeights[jerseyNumber]!,
		);
	}

	// No position number available, so fall back to any default number, ignoring frequencies since this is already an unusual situation
	const defaultCandidates = getEnabledJerseyNumbers(source.default).filter(
		isAvailable,
	);
	if (defaultCandidates.length > 0) {
		return choice(defaultCandidates);
	}

	return genOverflowJerseyNumber(taken);
};

export default genJerseyNumber;
