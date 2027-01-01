import type {
	DiscriminateUnion,
	DraftPickSeason,
	EventBBGM,
	TradeEventAsset,
} from "../../common/types.ts";
import { gaveIn, mainGiver } from "../../common/tradeSides.ts";
import { idb } from "../db/index.ts";
import { processAssets } from "../views/tradeSummary.ts";
import { getTeamInfoBySeason } from "./getTeamInfoBySeason.ts";
import { assetIsPlayer } from "./formatEventText.ts";
import { helpers } from "./index.ts";

// A TRADE TREE: everything a team ended up with because of one trade. What
// it got; and when it later traded one of those away, what it got for that,
// and so on down - until each branch ends with a player still on the team,
// retired, gone in free agency or released, or a pick not used yet.

type TradeEvent = DiscriminateUnion<EventBBGM, "type", "trade">;

export type TreePick = {
	season: DraftPickSeason;
	round: number;
	// The team it originally belonged to, when that isn't the team holding it.
	abbrev?: string;
	// Which pick it turned out to be, once used.
	pick?: number;
};

export type TreeEnd =
	| { type: "still" }
	| { type: "retired"; season: number }
	| { type: "signed"; season: number; abbrev: string }
	| { type: "released" }
	| { type: "pick" }
	| { type: "traded"; trade: TreeTrade }
	// Traded in the same deal as another branch (name), which shows what came
	// back.
	| {
			type: "tradedWith";
			name: string;
			eid: number;
			season: number;
			abbrev: string;
	  }
	| { type: "unknown" };

export type TreeAsset = {
	key: string;
	// A player, or the player a pick was used on.
	pid?: number;
	name: string;
	pick?: TreePick;
	// Win shares (or the sport's equivalent) with the team.
	stat?: number;
	end: TreeEnd;
};

export type TreeTrade = {
	eid: number;
	season: number;
	abbrev: string;
	// What else the team sent in that deal, from outside this tree.
	alsoSent: string[];
	got: TreeAsset[];
};

export type TradeTree = {
	tid: number;
	region: string;
	name: string;
	got: TreeAsset[];
	stat: number;
	trades: number;
};

const MAX_NODES = 80;

const pickName = (pick: TreePick) =>
	typeof pick.season === "number"
		? `${pick.season} ${helpers.ordinal(pick.round)}`
		: `${helpers.upperCaseFirstLetter(pick.season)} ${helpers.ordinal(pick.round)}`;

// The next trade in which this team sent this pick on.
const nextPickTrade = async (dpid: number, afterEid: number, tid: number) => {
	const events = await idb.merged.events.getAll({ dpid });
	let next: TradeEvent | undefined;
	for (const event of events) {
		if (
			event.type !== "trade" ||
			event.eid <= afterEid ||
			!event.teams ||
			event.phase === undefined
		) {
			continue;
		}
		const sent = gaveIn(event, tid).some(
			({ asset }) => !assetIsPlayer(asset) && asset.dpid === dpid,
		);
		if (sent && (!next || event.eid < next.eid)) {
			next = event;
		}
	}
	return next;
};

export const getTradeTrees = async (
	eid: number,
): Promise<TradeTree[] | undefined> => {
	const event = await idb.merged.events.get(eid);
	if (
		!event ||
		event.type !== "trade" ||
		!event.teams ||
		event.phase === undefined
	) {
		return;
	}

	const build = async (i: number): Promise<TradeTree> => {
		const tid = event.tids[i]!;
		const teamInfo = await getTeamInfoBySeason(tid, event.season);

		let nodes = 0;
		let stat = 0;
		const shown = new Map<number, string>();
		const inTree = new Set<string>();
		const sentIn: {
			trade: TreeTrade;
			sent: { key: string; name: string }[];
		}[] = [];

		const follow = async (
			trade: TradeEvent,
			name: string,
			// What of it was sent: him, or the pick.
			is: (asset: TradeEventAsset) => boolean,
		): Promise<TreeEnd> => {
			const gave = gaveIn(trade, tid);
			const mine = trade.tids.indexOf(tid);
			const other =
				gave.find(({ asset }) => is(asset))?.toTid ?? mainGiver(trade, mine);
			const abbrev =
				(await getTeamInfoBySeason(other, trade.season))?.abbrev ?? "???";
			const already = shown.get(trade.eid);
			if (already !== undefined) {
				return {
					type: "tradedWith",
					name: already,
					abbrev,
					eid: trade.eid,
					season: trade.season,
				};
			}
			shown.set(trade.eid, name);
			const node: TreeTrade = {
				eid: trade.eid,
				season: trade.season,
				abbrev,
				alsoSent: [],
				got: await received(trade, mine),
			};
			sentIn.push({
				trade: node,
				sent: gave.map(({ asset }) =>
					assetIsPlayer(asset)
						? { key: `p${asset.pid}`, name: asset.name }
						: {
								key: `d${asset.dpid}`,
								name: pickName({ season: asset.season, round: asset.round }),
							},
				),
			});
			return { type: "traded", trade: node };
		};

		const received = async (
			trade: TradeEvent,
			side: number,
		): Promise<TreeAsset[]> => {
			const raw = trade.teams![side]!.assets;
			const infos = await processAssets(trade, side);
			const out: TreeAsset[] = [];
			for (const [j, info] of infos.entries()) {
				const asset = raw[j]!;
				nodes += 1;
				const key = assetIsPlayer(asset) ? `p${asset.pid}` : `d${asset.dpid}`;
				inTree.add(key);
				if (info.type === "player" || info.type === "realizedPick") {
					inTree.add(`p${info.pid}`);
				}

				let pick: TreePick | undefined;
				if (info.type === "realizedPick" || info.type === "unrealizedPick") {
					pick = {
						season: info.season,
						round: info.round,
						abbrev:
							info.tid === tid
								? undefined
								: (
										await getTeamInfoBySeason(
											info.tid,
											typeof info.season === "number"
												? info.season
												: trade.season,
										)
									)?.abbrev,
						pick: info.type === "realizedPick" ? info.pick : undefined,
					};
				}

				if (info.type === "deletedPlayer") {
					out.push({ key, name: info.name, end: { type: "unknown" } });
					continue;
				}

				const isPick = (sent: TradeEventAsset) =>
					!assetIsPlayer(sent) &&
					!assetIsPlayer(asset) &&
					sent.dpid === asset.dpid;
				const pickTrade = async () =>
					assetIsPlayer(asset)
						? undefined
						: await nextPickTrade(asset.dpid, trade.eid, tid);

				if (info.type === "unrealizedPick") {
					const next = nodes < MAX_NODES ? await pickTrade() : undefined;
					const name = pickName(pick!);
					out.push({
						key,
						name,
						pick,
						end: next ? await follow(next, name, isPick) : { type: "pick" },
					});
					continue;
				}

				// A player, or a pick used on one.
				const outcome = info.outcome;
				let end: TreeEnd = { type: "unknown" };
				let tradedPickOn = false;
				if (nodes >= MAX_NODES) {
					end = { type: "unknown" };
				} else if (outcome?.type === "tradeBeforeDraft") {
					const next = await pickTrade();
					if (next) {
						tradedPickOn = true;
						end = await follow(next, pickName(pick!), isPick);
					}
				} else if (outcome?.type === "trade" && outcome.eid !== undefined) {
					const next = await idb.merged.events.get(outcome.eid);
					if (
						next?.type === "trade" &&
						next.teams &&
						next.phase !== undefined
					) {
						end = await follow(
							next,
							info.name,
							(sent) => assetIsPlayer(sent) && sent.pid === info.pid,
						);
					}
				} else if (outcome?.type === "stillOnTeam") {
					end = { type: "still" };
				} else if (outcome?.type === "retired") {
					end = { type: "retired", season: outcome.season };
				} else if (
					outcome?.type === "freeAgent" ||
					outcome?.type === "godMode" ||
					outcome?.type === "sisyphus"
				) {
					end = {
						type: "signed",
						season: outcome.season,
						abbrev: outcome.abbrev,
					};
				} else if (outcome === undefined) {
					end = { type: "released" };
				}

				if (tradedPickOn) {
					// He was never the team's: the pick went on before the draft.
					out.push({ key, name: pickName(pick!), pick, end });
					continue;
				}

				stat += info.statTeam;
				out.push({
					key,
					pid: info.pid,
					name: info.name,
					pick,
					stat: info.statTeam,
					end,
				});
			}
			return out;
		};

		const got = await received(event, i);

		for (const { trade, sent } of sentIn) {
			trade.alsoSent = sent
				.filter((asset) => !inTree.has(asset.key))
				.map((asset) => asset.name);
		}

		return {
			tid,
			region: teamInfo?.region ?? "",
			name: teamInfo?.name ?? "???",
			got,
			stat,
			trades: shown.size,
		};
	};

	const trees = [];
	for (const i of event.tids.keys()) {
		trees.push(await build(i));
	}
	return trees;
};
