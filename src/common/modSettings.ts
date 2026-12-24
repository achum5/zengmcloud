// THE LEAGUE SETTINGS THAT ARE A MOD'S TO CHANGE TOO in a league with a server
// of its own (leaguePeople.ts), and what they can be. The rest are the
// commissioners'.
//
// Everything about the draft is among them, and there none of that takes God
// Mode.

import {
	DRAFT_STARTS,
	DRAFT_TIME_OUTS,
	isDraftHours,
	isDraftPickTime,
	isDraftTime,
} from "./draftTimes.ts";
import type { DraftType, GameAttributesLeague } from "./types.ts";

type Settings = Partial<
	Record<keyof GameAttributesLeague, (value: unknown) => boolean>
>;

const isBoolean = (value: unknown) => typeof value === "boolean";
const isOneOf = (values: readonly string[]) => (value: unknown) =>
	typeof value === "string" && values.includes(value);
const isWhole = (least: number, most: number) => (value: unknown) =>
	Number.isInteger(value) &&
	(value as number) >= least &&
	(value as number) <= most;
const isListOf =
	(isIn: (value: unknown) => boolean, least = 1) =>
	(value: unknown) =>
		Array.isArray(value) &&
		value.length >= least &&
		value.length <= 100 &&
		value.every(isIn);

const DRAFT_TYPES: Record<DraftType, true> = {
	nba1990: true,
	nba1994: true,
	nba2019: true,
	nba2027: true,
	nhl2017: true,
	nhl2021: true,
	mlb2022: true,
	randomLotteryFirst3: true,
	randomLottery: true,
	coinFlip: true,
	random: true,
	noLottery: true,
	noLotteryReverse: true,
	custom: true,
	freeAgents: true,
	cola: true,
	tiered: true,
};

const DRAFT_SETTINGS: Settings = {
	draftStart: isOneOf(DRAFT_STARTS),
	draftStartTime: isDraftTime,
	draftPickTime: isDraftPickTime,
	draftClock: isDraftHours,
	draftTimeOut: isOneOf(DRAFT_TIME_OUTS),
	draftCpuSeconds: isWhole(0, 3600),
	draftTrades: isBoolean,

	draftType: isOneOf(Object.keys(DRAFT_TYPES)),
	draftLotteryCustomNumPicks: isWhole(1, 1000),
	draftLotteryCustomChances: isListOf(isWhole(0, 1_000_000)),
	specializedDraftProspects: isBoolean,
	realisticDraftProspects: isBoolean,
	collegeReplaceRealClasses: isBoolean,
	numSeasonsFutureDraftPicks: isWhole(0, 100),
	numDraftRounds: isWhole(0, 100),
	draftAges: (value) =>
		isListOf(isWhole(0, 100), 2)(value) &&
		(value as number[]).length === 2 &&
		(value as number[])[0]! <= (value as number[])[1]!,

	draftPickAutoContract: isBoolean,
	draftPickAutoContractPercent: (value) =>
		typeof value === "number" && value >= 0 && value <= 100,
	draftPickAutoContractRounds: isWhole(0, 100),
	rookieContractLengths: isListOf(isWhole(0, 100)),
	rookiesCanRefuse: isBoolean,
};

const MOD_SETTINGS: Settings = {
	cpuNoMoves: isBoolean,
	smartCpu: isBoolean,
	smartCpuDraftTrades: isBoolean,
	...DRAFT_SETTINGS,
};

export const isDraftSetting = (key: string) =>
	Object.hasOwn(DRAFT_SETTINGS, key);
export const isModSetting = (key: string) => Object.hasOwn(MOD_SETTINGS, key);

export const areModSettings = (settings: unknown) => {
	const entries = Object.entries(settings ?? {});
	return (
		entries.length > 0 &&
		entries.every(
			([key, value]) =>
				isModSetting(key) &&
				MOD_SETTINGS[key as keyof GameAttributesLeague]!(value),
		)
	);
};
