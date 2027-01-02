import { idb } from "../db/index.ts";
import { CacheTeamInfoSeason } from "../util/getTeamInfoBySeason.ts";
import type {
	DiscriminateUnion,
	EventBBGM,
	Phase,
} from "../../common/types.ts";
import { defineView } from "../util/defineView.ts";
import { processAssets } from "./tradeSummary.ts";
import { orderBy, type OrderBySortParams } from "../../common/utils.ts";
import { getWatchPids } from "./news.ts";
import type { RouteParams } from "../../ui/router/types.ts";
import { validateTeam } from "../util/processInputs.ts";
import { shownRatingOrder } from "../../common/coarsenRating.ts";

const processInputs = (params: RouteParams<"frivolitiesTrades">) => {
	return {
		team: validateTeam(params.team, ["all", "watch"]),
		type: params.type,
	};
};

type Most = {
	value: number;
	extra?: Record<string, unknown>;
};

type TradeEvent = DiscriminateUnion<EventBBGM, "type", "trade">;

const isTradeEvent = (event: EventBBGM): event is TradeEvent => {
	return event.type === "trade";
};

type Team = {
	tid: number;
	abbrev: string;
	region: string;
	name: string;
	assets: Awaited<ReturnType<typeof processAssets>>;
	statSum: number;
};

type Trade = {
	rank: number;
	eid: number;
	season: number;
	phase: Phase;
	// The day it was made, on the NBA calendar.
	date: string | undefined;
	teams: Team[];
	most: Most;
};

const genTeam = async (
	event: TradeEvent,
	i: number,
	cacheTeamInfoSeason: CacheTeamInfoSeason,
): Promise<Team> => {
	const tid = event.tids[i]!;
	const teamInfo = await cacheTeamInfoSeason.get(tid);
	if (!teamInfo) {
		throw new Error("teamInfo not found");
	}

	const assets = await processAssets(event, i);

	let statSum = 0;
	for (const asset of assets) {
		if (asset.type === "player" || asset.type === "realizedPick") {
			statSum += asset.stat;
		}
	}

	return {
		tid,
		abbrev: teamInfo.abbrev,
		region: teamInfo.region,
		name: teamInfo.name,
		assets,
		statSum,
	};
};

const getMostXRows = async ({
	filter,
	getValue,
	sortParams,
}: {
	filter?: (event: TradeEvent) => boolean;
	getValue: (ts: Team[]) => Most;
	sortParams: OrderBySortParams;
}) => {
	const LIMIT = 100;
	const trades: Trade[] = [];

	// Would be nice to not read these all into memory, but then would have to pass around the transaction to genTeam and others
	const events = (
		await idb.merged.events.getAll(undefined, {
			map: (event) => {
				if (
					!isTradeEvent(event) ||
					event.phase === undefined ||
					event.teams === undefined ||
					(filter !== undefined && !filter(event))
				) {
					return undefined;
				}

				return {
					...event,
					phase: event.phase,
					teams: event.teams,
				};
			},
		})
	).filter((event) => event !== undefined);

	const eventsBySeason = Map.groupBy(events, (event) => event.season);

	for (const [season, eventsSeason] of eventsBySeason) {
		const cache = new CacheTeamInfoSeason(season);

		for (const event of eventsSeason) {
			const teams = [];
			for (const i of event.tids.keys()) {
				teams.push(await genTeam(event, i, cache));
			}

			const most = getValue(teams);

			trades.push({
				rank: 0,
				eid: event.eid,
				season: event.season,
				phase: event.phase,
				date: event.date,
				teams,
				most,
			});

			trades.sort((a, b) => b.most.value - a.most.value);

			if (trades.length > LIMIT) {
				trades.pop();
			}
		}
	}

	const ordered = orderBy(trades, ...sortParams);
	for (const [i, row] of ordered.entries()) {
		row.rank = i + 1;
	}

	return ordered;
};

export default defineView({
	id: "frivolitiesTrades",
	processInputs,
	load: async ({ inputs: { team, type }, updateEvents, prevInputs }) => {
		// In theory should update more frequently, but the list is potentially expensive to update and rarely changes
		if (
			updateEvents.has("firstRun") ||
			type !== prevInputs?.type ||
			team !== prevInputs?.team
		) {
			let filter: Parameters<typeof getMostXRows>[0]["filter"];
			let getValue: Parameters<typeof getMostXRows>[0]["getValue"];
			let sortParams: any;
			let title: string;
			let description: string | undefined;

			if (type === "biggest") {
				title = "Biggest Trades";
				description = "Trades involving the best players and prospects.";

				getValue = (teams) => {
					let scoreMax = 0;
					for (const t of teams) {
						for (const asset of t.assets) {
							if (asset.type === "player" || asset.type === "realizedPick") {
								// (On the scale each is shown on: exact ones beside tens
								// digits.)
								const score =
									shownRatingOrder(asset.ovr, asset.coarse) +
									0.25 * shownRatingOrder(asset.pot, asset.coarse);
								if (score > scoreMax) {
									scoreMax = score;
								}
							}
						}
					}
					return { value: scoreMax };
				};
				sortParams = [[(x: any) => x.most.value], ["desc"]];
			} else if (type === "lopsided") {
				title = "Most Lopsided Trades";
				description =
					"Trades where one team's assets produced a lot more value than the other.";

				getValue = (teams) => {
					const statSums = teams.map((t) => t.statSum);

					return { value: Math.max(...statSums) - Math.min(...statSums) };
				};
				sortParams = [[(x: any) => x.most.value], ["desc"]];
			} else {
				throw new Error(`Unknown type "${type}"`);
			}

			if (typeof team === "number") {
				filter = (event) => event.tids.includes(team);
			} else if (team === "watch") {
				const watchPids = await getWatchPids();
				filter = (event) => event.pids.some((pid) => watchPids.has(pid));
			}

			const trades = await getMostXRows({
				filter,
				getValue,
				sortParams,
			});

			return {
				description,
				team,
				title,
				trades,
				type,
			};
		}
	},
});
