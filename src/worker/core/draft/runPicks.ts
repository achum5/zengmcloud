import { DRAFT_BY_TEAM_OVR, PHASE, PLAYER } from "../../../common/constants.ts";
import afterPicks from "./afterPicks.ts";
import { canBeDrafted } from "./canBeDrafted.ts";
import getOrder from "./getOrder.ts";
import { selectPlayer } from "./selectPlayer.ts";
import { holdRoomForAdvance } from "../sync/advanceLease.ts";
import { idb } from "../../db/index.ts";
import { g, local, lock } from "../../util/index.ts";
import type {
	Conditions,
	Player,
	PlayerWithoutKey,
} from "../../../common/types.ts";
import { player, team } from "../index.ts";
import { last } from "../../../common/utils.ts";
import { choice } from "../../../common/random.ts";
import { prepareWholeRoster } from "../team/ovr.ts";
import {
	realisticTradesOn,
	smartBrainOn,
} from "../realisticFrontOffice/isOn.ts";
import { smartDraftChoice } from "../smartCpu/draft.ts";
import { draftMoment, draftPickLook } from "../smartCpu/market.ts";
import {
	afterPick as realisticFrontOfficeAfterPick,
	bestProspect as realisticFrontOfficeBestProspect,
} from "../realisticFrontOffice/draft.ts";

export const getTeamOvrDiffs = (
	teamPlayers: PlayerWithoutKey[],
	players: PlayerWithoutKey[],
) => {
	if (!DRAFT_BY_TEAM_OVR) {
		return [];
	}

	const teamPlayers2 = teamPlayers.map((p) => {
		const ratings = last(p.ratings);
		return {
			injury: p.injury,
			value: p.value,
			ratings: {
				ovr: player.fuzzRating(ratings.ovr, ratings.fuzz),
				ovrs: player.fuzzOvrs(ratings.ovrs, ratings.fuzz),
				pos: ratings.pos,
			},
		};
	});

	const prepared = prepareWholeRoster?.(teamPlayers2);
	const baseline =
		prepared?.baseline ??
		team.ovr(teamPlayers2, {
			wholeRoster: true,
		});

	return players.map((p) => {
		const ratings = last(p.ratings);
		const p2 = {
			injury: p.injury,
			value: p.value,
			ratings: {
				ovr: player.fuzzRating(ratings.ovr, ratings.fuzz),
				ovrs: player.fuzzOvrs(ratings.ovrs, ratings.fuzz),
				pos: ratings.pos,
			},
		};
		const newOvr =
			prepared?.withPlayer(p2) ??
			team.ovr([...teamPlayers2, p2], {
				wholeRoster: true,
			});

		return newOvr - baseline;
	});
};

/**
 * Simulate draft picks until it's the user's turn or the draft is over.
 *
 * This could be made faster by passing a transaction around, so all the writes for all the picks are done in one transaction. But when calling selectPlayer elsewhere (i.e. in testing or in response to the user's pick), it needs to be sure that the transaction is complete before continuing. So I would need to create a special case there to account for it. Given that this isn't really *that* slow now, that probably isn't worth the complexity. Although... team.rosterAutoSort does precisely this... so maybe it would be a good idea...
 *
 * @memberOf core.draft
 * @param {boolean} onlyOne If true, only do one pick. If false, do all picks until the user's next pick. Default false.
 * @return {Promise.[Array.<Object>, Array.<number>]} Resolves to an array of player IDs who were drafted during this function call, in order.
 */
const runPicks = async (
	action:
		| {
				type: "onePick";
				// The pick asked for, when it is a particular one: the one a
				// ready-up step was claimed for, or the one the page showed on the
				// clock. Made only if it is still the one up - never the pick after
				// it, which nobody asked for.
				dpid?: number;
		  }
		| {
				type: "untilYourNextPick" | "untilEnd";
		  }
		| {
				type: "untilPick";
				dpid: number;
		  },
	conditions?: Conditions,
) => {
	if (lock.get("drafting")) {
		return [];
	}

	const pids: number[] = [];
	let draftPicks: Awaited<ReturnType<typeof getOrder>> = [];

	await lock.set("drafting", true);
	try {
		draftPicks = await getOrder();

		if (
			action.type === "onePick" &&
			action.dpid !== undefined &&
			draftPicks[0]?.dpid !== action.dpid
		) {
			return pids;
		}

		const expansionDraft = g.get("expansionDraft");

		let playersAll: Player[];
		if (g.get("phase") === PHASE.FANTASY_DRAFT) {
			playersAll = await idb.cache.players.indexGetAll(
				"playersByTid",
				PLAYER.UNDRAFTED,
			);
		} else if (expansionDraft.phase === "draft") {
			playersAll = (
				await idb.cache.players.indexGetAll("playersByTid", [0, Infinity])
			).filter(canBeDrafted);
		} else {
			playersAll = (
				await idb.cache.players.indexGetAll("playersByDraftYearRetiredYear", [
					[g.get("season")],
					[g.get("season"), Infinity],
				])
			).filter(canBeDrafted);
		}
		playersAll.sort((a, b) => b.value - a.value);

		// Picks already put on the market while on the clock.
		const looked = new Set<number>();

		// This will actually draft "untilUserOrEnd"
		const autoSelectPlayer = async (): Promise<void> => {
			if (draftPicks[0]) {
				const expansionDraft2 = g.get("expansionDraft"); // Get again, might have changed
				if (
					expansionDraft2.phase === "draft" &&
					expansionDraft2.numPerTeam !== undefined
				) {
					// Keep logic in sync with draft.ts
					const tidsOverLimit: number[] = [];
					for (const [tidString, numPerTeam] of Object.entries(
						expansionDraft2.numPerTeamDrafted,
					)) {
						if (numPerTeam >= expansionDraft2.numPerTeam) {
							const tid = Number.parseInt(tidString);
							tidsOverLimit.push(tid);
						}
					}
					if (tidsOverLimit.length > 0) {
						playersAll = playersAll.filter(
							(p) => !tidsOverLimit.includes(p.tid),
						);
					}
				}

				// If there are no players, delete the rest of the picks and draft is done
				if (playersAll.length === 0) {
					for (const dp of draftPicks) {
						await idb.cache.draftPicks.delete(dp.dpid);
					}
					draftPicks = await getOrder();
					return;
				}

				const dp = draftPicks[0];

				const singleUserPickInSpectatorMode =
					g.get("spectator") && action.type === "onePick";
				const pauseForUserPick =
					g.get("userTids").includes(dp.tid) &&
					!local.autoPlayUntil &&
					!singleUserPickInSpectatorMode &&
					action.type !== "untilEnd" &&
					action.type !== "untilPick";

				const pauseForDpid =
					action.type === "untilPick" && dp.dpid === action.dpid;

				if (pauseForUserPick || pauseForDpid) {
					return;
				}

				// The smart CPU with Draft Trades on, once a pick: a market moment
				// among the CPU teams, any deal (smartCpu/market.ts draftMoment),
				// then the pick on the clock shopped to a CPU team that gains more
				// from it (draftPickLook) - made by whoever holds it after.
				if (
					smartBrainOn() &&
					g.get("smartCpuDraftTrades") &&
					g.get("phase") === PHASE.DRAFT &&
					!looked.has(dp.dpid)
				) {
					looked.add(dp.dpid);
					await holdRoomForAdvance();
					const dealt = (await draftMoment()).length > 0;
					// A deal may have moved the pick on the clock.
					const now = dealt ? (await getOrder())[0] : dp;
					if (
						(now && now.dpid === dp.dpid && (await draftPickLook(now))) ||
						dealt
					) {
						draftPicks = await getOrder();
						return autoSelectPlayer();
					}
				}

				draftPicks.shift();

				const teamPlayers = await idb.cache.players.indexGetAll(
					"playersByTid",
					dp.tid,
				);
				const teamOvrDiffs = getTeamOvrDiffs(teamPlayers, playersAll);

				const score = (p: Player, i: number) => {
					if (DRAFT_BY_TEAM_OVR) {
						return (teamOvrDiffs[i]! + 0.05 * p.value) ** 40;
					}

					return p.value ** 69;
				};
				/*let sum = 0;
			for (const p of playersAll) {
				sum += score(p);
			}
			for (let i = 0; i < playersAll.length; i++) {
				const p = playersAll[i];
				console.log(p.firstName, p.lastName, teamOvrDiffs[i], 0.05 * p.value, score(p) / sum);
			}
			console.log(sum);*/

				// (The room's busy mark renewed before a pick: the smart CPU's
				// choice can take a while - sync/advanceLease.ts.)
				await holdRoomForAdvance();
				// Realistic front offices take the prospect worth the most to them,
				// in a normal draft (vanilla+ drafts as stock does).
				// The smart CPU takes the prospect worth the most to the team by
				// its worth (smartCpu/draft.ts).
				const selection =
					(smartBrainOn() && g.get("phase") === PHASE.DRAFT
						? (await smartDraftChoice(dp, playersAll)).choice
						: realisticTradesOn() && g.get("phase") === PHASE.DRAFT
							? await realisticFrontOfficeBestProspect(dp, playersAll)
							: undefined) ?? choice(playersAll, score);

				const pid = selection.pid;
				await selectPlayer(dp, pid);
				pids.push(pid);
				if (realisticTradesOn() || smartBrainOn()) {
					await realisticFrontOfficeAfterPick();
				}
				playersAll = playersAll.filter((p) => p !== selection); // Delete from the list of undrafted players

				if (action.type !== "onePick") {
					return autoSelectPlayer();
				}
			}
		};

		await autoSelectPlayer();
	} finally {
		await lock.set("drafting", false);
	}

	// Called after either the draft is over or it's the user's pick
	await afterPicks(draftPicks.length === 0, conditions);
	return pids;
};

export default runPicks;
