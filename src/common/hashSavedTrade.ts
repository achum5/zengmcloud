import type { TradeTeams } from "./types.ts";

export const hashSavedTrade = (
	tradeTeams: [
		{
			tid: number;
			pids: number[];
			dpids: number[];
		},
		{
			tid: number;
			pids: number[];
			dpids: number[];
		},
	],
) => {
	return JSON.stringify([
		tradeTeams[0].tid,
		tradeTeams[0].pids.sort((a, b) => a - b),
		tradeTeams[0].dpids.sort((a, b) => a - b),
		tradeTeams[1].tid,
		tradeTeams[1].pids.sort((a, b) => a - b),
		tradeTeams[1].dpids.sort((a, b) => a - b),
	]);
};

export const tradeTeamsOf = (hash: string): TradeTeams => {
	const values = JSON.parse(hash);

	return [
		{
			tid: values[0],
			pids: values[1],
			dpids: values[2],
			pidsExcluded: [],
			dpidsExcluded: [],
		},
		{
			tid: values[3],
			pids: values[4],
			dpids: values[5],
			pidsExcluded: [],
			dpidsExcluded: [],
		},
	];
};
