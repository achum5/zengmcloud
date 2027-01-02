import { idb } from "../db/index.ts";
import { g, helpers } from "../util/index.ts";
import type { TradeTeams } from "../../common/types.ts";
import { tradeTeamsOf } from "../../common/hashSavedTrade.ts";
import {
	agreedTo,
	getOffers as getOffersBetweenGms,
	offerEndsAt,
} from "../core/trade/offers.ts";
import isUntradable from "../core/trade/isUntradable.ts";
import makeItWork from "../core/trade/makeItWork.ts";
import summary from "../core/trade/summary.ts";
import { thirdTeamSearch } from "../core/trade/thirdTeam.ts";
import { tradeSides } from "../../common/tradeSides.ts";
import { augmentOffers } from "./trade.ts";
import { shuffle, uniformSeed, choice } from "../../common/random.ts";
import { ValueChangeCalculator } from "../core/team/ValueChangeCalculator.ts";
import { orderBy } from "../../common/utils.ts";
import { defineView, keepType } from "../util/defineView.ts";
import { smartVanillaOn } from "../core/realisticFrontOffice/isOn.ts";
import {
	ownReadValuer,
	smartGuardOffer,
} from "../core/smartCpu/humanTrades.ts";

const getOffers = async (seed: number) => {
	const NUM_OFFERS = 5;
	const NUM_TRIES_PER_TEAM = 10;

	const userTid = g.get("userTid");

	// With the smart CPU on vanilla's rules, CPU teams only: not a league
	// mate's team, as if it were a CPU's.
	const notCpu = new Set(smartVanillaOn() ? g.get("userTids") : [userTid]);
	const teams = (await idb.cache.teams.getAll()).filter(
		(t) => !t.disabled && !notCpu.has(t.tid),
	);
	const cpuTids = teams
		.map((t) => t.tid)
		.filter((tid) => !g.get("userTids").includes(tid));
	shuffle(teams, seed);

	const players = orderBy(
		(await idb.cache.players.indexGetAll("playersByTid", userTid)).filter(
			(p) => !isUntradable(p).untradable,
		),
		"pid",
	);
	const draftPicks = await idb.cache.draftPicks.indexGetAll(
		"draftPicksByTid",
		userTid,
	);

	if (players.length === 0 && draftPicks.length === 0) {
		return [];
	}

	// What a team is asked about on its try: one of the user's players or
	// picks (good players more likely), or one of each.
	const ask = (tid: number, i: number) => {
		const seedBase = seed + NUM_TRIES_PER_TEAM * tid + i;
		const r = uniformSeed(seedBase);
		const pids: number[] = [];
		const dpids: number[] = [];

		if ((r < 0.7 || draftPicks.length === 0) && players.length > 0) {
			// Weight by player value - good player more likely to be in trade
			pids.push(choice(players, (p) => p.value, seedBase + 1).pid);
		} else if ((r < 0.85 || players.length === 0) && draftPicks.length > 0) {
			dpids.push(choice(draftPicks, undefined, seedBase + 2).dpid);
		} else {
			pids.push(choice(players, (p) => p.value, seedBase + 3).pid);
			dpids.push(choice(draftPicks, undefined, seedBase + 4).dpid);
		}
		return { pids, dpids };
	};

	// Don't do trades of just picks or for nothing, they're weird usually
	const notWeird = (teams: TradeTeams) => {
		const { gives, gets } = tradeSides(teams)[0]!;
		return (
			(gives.pids.length > 0 || gets.pids.length > 0) &&
			(gets.pids.length > 0 || gets.dpids.length > 0)
		);
	};

	const offers: TradeTeams[] = [];
	let numTeams = 0;

	// The smart CPU on vanilla's rules: only what the team would take by its
	// own read too (smartCpu/humanTrades.ts).
	const valueChangeCalculator = smartVanillaOn()
		? await ownReadValuer(new ValueChangeCalculator())
		: new ValueChangeCalculator();

	let withThirdTeam: Awaited<ReturnType<typeof thirdTeamSearch>> | undefined;
	for (const t of teams) {
		let withThird: TradeTeams | undefined;
		for (let i = 0; i < NUM_TRIES_PER_TEAM; i++) {
			const { pids, dpids } = ask(t.tid, i);

			const teams0: TradeTeams = [
				{
					dpids,
					dpidsExcluded: [],
					pids,
					pidsExcluded: [],
					tid: userTid,
				},
				{
					dpids: [],
					dpidsExcluded: [],
					pids: [],
					pidsExcluded: [],
					tid: t.tid,
				},
			];

			const teams = await makeItWork(teams0, {
				holdUserConstant: false,
				maxAssetsToAdd: 5,
				valueChangeCalculator,
			});

			if (!teams || !notWeird(teams)) {
				continue;
			}

			// The smart CPU on vanilla's rules: not an offer it would then turn
			// down (smartCpu/humanTrades.ts).
			if (
				smartVanillaOn() &&
				!(
					await smartGuardOffer(
						t.tid,
						userTid,
						{ pids: teams[1].pids, dpids: teams[1].dpids },
						{ pids: teams[0].pids, dpids: teams[0].dpids },
					)
				).ok
			) {
				continue;
			}

			const tradeSummary = await summary(teams);

			// Not one the salary cap allows: a third team may make it work
			if (tradeSummary.warning && !withThird) {
				const { pids, dpids } = teams[0];
				withThirdTeam ??= await thirdTeamSearch({
					tids: cpuTids,
					valuer: valueChangeCalculator,
				});
				[withThird] = (
					await withThirdTeam({
						buyers: [t.tid],
						offered: { pids, dpids },
						offers: [teams],
					})
				).filter(notWeird);
			}

			// Try to find a no warning one
			if (tradeSummary.warning && i < NUM_TRIES_PER_TEAM - 1) {
				continue;
			}

			offers.push(teams);
			numTeams += 1;
			break;
		}

		if (withThird) {
			offers.push(withThird);
		}

		if (numTeams >= NUM_OFFERS) {
			break;
		}
	}

	return augmentOffers(offers);
};

type AugmentedOffer = Awaited<ReturnType<typeof augmentOffers>>[number];

// offer.summary.teams[number].gets.trade only has basic player info, but offer.sides also has age, ratings, and stats, so add those to the summary for display
export const addInlinePlayerInfo = <T extends AugmentedOffer>(offer: T) => {
	const playersWithInfo = offer.sides.flatMap(({ players }) => players);
	const [first, second, ...others] = offer.summary.teams.map((t) => ({
		...t,
		gets: {
			...t.gets,
			trade: t.gets.trade.map((p) => {
				const p2 = playersWithInfo.find((p2) => p2.pid === p.pid);
				if (!p2) {
					// Should never happen, since summary and augmentOffers get players the same way
					throw new Error(`Player ${p.pid} not found for trade summary`);
				}

				return {
					...p,
					age: p2.age,
					ratings: p2.ratings,
					stats: p2.stats,
				};
			}),
		},
	}));

	return {
		...offer,
		summary: {
			...offer.summary,
			teams: [first!, second!, ...others] as const,
		},
	};
};

// What GMs have offered this one, and this one them, in a league whose server
// passes that on (core/trade/offers.ts). Newest first.
const getGmOffers = async () => {
	const userTid = g.get("userTid");
	const mine = (await getOffersBetweenGms())
		.map((offer) => ({
			hash: offer.hash,
			endsAt: offerEndsAt(offer),
			teams: tradeTeamsOf(offer.hash),
			yours: agreedTo(offer).includes(userTid),
		}))
		.filter(({ teams }) => teams.some(({ tid }) => tid === userTid))
		.reverse();
	const augmented = await augmentOffers(
		mine.map(({ teams }) => {
			// This one's first
			const [first, second, ...others] = [
				...teams.filter(({ tid }) => tid === userTid),
				...teams.filter(({ tid }) => tid !== userTid),
			];
			return [first!, second!, ...others];
		}),
	);
	return augmented.map((offer, i) => ({
		...addInlinePlayerInfo(offer),
		hash: mine[i]!.hash,
		endsAt: mine[i]!.endsAt,
		yours: mine[i]!.yours,
	}));
};

type AiOffers = {
	offers: ReturnType<typeof addInlinePlayerInfo<AugmentedOffer>>[];
	seed: number;
};

const getAiOffers = async (): Promise<AiOffers> => {
	const teamSeason = await idb.cache.teamSeasons.indexGet(
		"teamSeasonsByTidSeason",
		[g.get("userTid"), g.get("season")],
	);
	const gp = teamSeason ? helpers.getTeamSeasonGp(teamSeason) : 0;

	const NUM_GAMES_BEFORE_NEW_OFFERS = 10;

	const seed =
		Math.floor(gp / NUM_GAMES_BEFORE_NEW_OFFERS) +
		g.get("season") +
		g.get("phase") +
		g.get("tradeProposalsSeed");

	return {
		offers: (await getOffers(seed)).map((offer) => addInlinePlayerInfo(offer)),
		seed,
	};
};

export default defineView({
	id: "tradeProposals",
	keepPrevOutput: { ai: keepType<AiOffers>() },
	load: async ({ updateEvents, prevOutput }) => {
		const newAiOffers =
			updateEvents.has("firstRun") ||
			updateEvents.has("playerMovement") ||
			updateEvents.has("gameSim") ||
			updateEvents.has("newPhase") ||
			updateEvents.has("g.tradeProposalsSeed");

		if (newAiOffers || updateEvents.has("gameAttributes")) {
			return {
				ai: newAiOffers || !prevOutput.ai ? await getAiOffers() : prevOutput.ai,
				gmOffers: await getGmOffers(),
			};
		}
	},
});
