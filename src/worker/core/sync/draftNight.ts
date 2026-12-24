// DRAFT NIGHT, in a league with a server of its own: how the league's settings
// for it (common/draftTimes.ts) have it stand just now. Anywhere else nothing
// goes by them.

import { NO_LOTTERY_DRAFT_TYPES, PHASE } from "../../../common/constants.ts";
import type { DraftStart } from "../../../common/draftTimes.ts";
import type { DraftPick } from "../../../common/types.ts";
import { idb } from "../../db/index.ts";
import { env } from "../../util/env.ts";
import { g, helpers, toUI } from "../../util/index.ts";
import genOrder, { type GenOrderResult } from "../draft/genOrder.ts";
import getOrder from "../draft/getOrder.ts";
import setGameAttributes from "../league/setGameAttributes.ts";
import { simmedByServer } from "./leagueServer.ts";
import { getRoomAutoPlay } from "./roomAutoPlayClock.ts";
import { tellRoom } from "./tellRoom.ts";

export const isServed = () => env.onServer === true || simmedByServer();

// Trades while the league drafts.
export const draftTradesOn = () => !isServed() || g.get("draftTrades");

// Whether there's a draft at the end of the phase it's the lottery's.
const leadsToDraft = () =>
	g.get("draftType") !== "freeAgents" &&
	g.get("repeatSeason") === undefined &&
	!g.get("forceHistoricalRosters");

// What the lottery and the draft wait for. (A time of day is kept by auto
// play: with that off, they wait for everybody.)
export const draftStartsBy = (): DraftStart => {
	const phase = g.get("phase");
	if (!isServed() || (phase === PHASE.DRAFT_LOTTERY && !leadsToDraft())) {
		return "ready";
	}
	const how = g.get("draftStart");
	return how === "time" && !getRoomAutoPlay()?.enabled ? "ready" : how;
};

// Paused, or a fantasy draft that hasn't started. (The league's own draft
// starts with its phase.)
export const draftHeld = async (): Promise<"start" | "paused" | undefined> => {
	const phase = g.get("phase");
	if (!isServed() || (phase !== PHASE.DRAFT && phase !== PHASE.FANTASY_DRAFT)) {
		return undefined;
	}
	const now = g.get("draftNow");
	if (now === "paused") {
		return "paused";
	}
	return phase === PHASE.FANTASY_DRAFT &&
		now === undefined &&
		(await getOrder()).length === g.get("numDraftPicksCurrent")
		? "start"
		: undefined;
};

export const setDraftNow = async (draftNow: "started" | "paused") => {
	await setGameAttributes({ draftNow });
	await toUI("realtimeUpdate", [["playerMovement"]]);
};

// The pick a team can make right now: the one on the clock if it's theirs, or
// the first of theirs that was skipped.
export const pickOf = (tid: number, order: DraftPick[]) =>
	order[0]?.tid === tid
		? order[0]
		: order.find((dp) => dp.tid === tid && dp.skipped);

// A GM's time is up, and the league goes on: they pick later.
export const skipPick = async (dpid: number) => {
	const dp = await idb.cache.draftPicks.get(dpid);
	if (!dp || dp.skipped) {
		return;
	}
	dp.skipped = true;
	await idb.cache.draftPicks.put(dp);
	await toUI("realtimeUpdate", [["playerMovement"]]);
	const t = g.get("teamInfoCache")[dp.tid];
	tellRoom({
		title: "Your pick was skipped",
		body: "You can still make it any time during the draft.",
		targetTids: [dp.tid],
		path: g.get("phase") === PHASE.FANTASY_DRAFT ? "fantasy_draft" : "draft",
		post: {
			title: `Pick ${helpers.draftSlot(dp.round, dp.pick)} skipped`,
			body: `The ${t?.region} ${t?.name} can still make it any time during the draft.`,
			color: dp.tid,
			teams: [dp.tid],
		},
	});
};

// ------------------------------------------------------------- THE LOTTERY

export const lotteryAhead = async () =>
	g.get("phase") === PHASE.DRAFT_LOTTERY &&
	leadsToDraft() &&
	!NO_LOTTERY_DRAFT_TYPES.has(g.get("draftType")) &&
	!(await idb.merged.draftLotteryResults.get(g.get("season")));

// A lottery the league's server has held, for everybody to watch it drawn.
export type LotteryToShow = { season: number; picks: number };
let shower: ((lottery: LotteryToShow) => void) | undefined;
export const setLotteryShower = (show: typeof shower) => {
	shower = show;
};

// It's held once a season: what it does to the teams' chances adds up. (Asked
// for twice, that's its result.)
export const holdLottery = async () => {
	const season = g.get("season");
	const existing = await idb.merged.draftLotteryResults.get(season);
	if (existing) {
		return {
			result:
				existing as unknown as GenOrderResult<false>["draftLotteryResult"],
		};
	}
	const { draftLotteryResult: result } = (await genOrder(
		false,
	)) as unknown as GenOrderResult<false>;
	if (result) {
		shower?.({ season, picks: result.result.length });
	}
	return { result, isNew: true };
};
