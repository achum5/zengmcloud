import { getContractSummaryOrThrow } from "../contract/index.ts";
import { idb } from "../../db/index.ts";
import { g, helpers, local } from "../../util/index.ts";
import value from "../player/value.ts";
import updateOvrMeanStd from "../player/updateOvrMeanStd.ts";
import { getNumPlayersTradedAwayNormalized } from "../player/getNumPlayersTradedAwayNormalized.ts";
import { finishedComponent } from "../player/moodComponents.ts";
import {
	TRADE_MOOD_THRESHOLD,
	TRADE_MOOD_WEIGHTS,
	tradeMoodRaw,
	type TradedAwayEntry,
	type TradeMoodInfo,
	type TradeMoodPlayer,
} from "../../../common/tradeMood.ts";
import { PHASE } from "../../../common/constants.ts";
import { findRatingsRow } from "../../util/findRatingsRow.ts";
import type { Phase, Player, TeamSeason } from "../../../common/types.ts";

// What trading a player away adds to his team's numPlayersTradedAway this
// season. Bad players barely count, and players who were just drafted were
// never really part of the team, so they don't count at all.
type ChargedPlayer = Parameters<typeof getContractSummaryOrThrow>[0] &
	Pick<Player, "draft" | "valueNoPot">;

export const tradedAwayCharge = (p: ChargedPlayer) => {
	if (
		helpers.justDrafted(
			{ draft: p.draft, contract: getContractSummaryOrThrow(p) },
			g.get("phase"),
			g.get("season"),
		)
	) {
		return 0;
	}
	return helpers.sigmoid(p.valueNoPot / 100, 30, 0.47);
};

// Takes a traded-away player's charge back off his old team's season (God
// Mode revert): the amount recorded at the trade when there is one, else his
// worth now (trades from before players were recorded).
export const takeBackCharge = (
	teamSeason: TeamSeason,
	p: ChargedPlayer,
	eid: number,
) => {
	let amount;
	const entries = teamSeason.tradedAway;
	if (entries) {
		let index = entries.findLastIndex(
			(entry) => entry.pid === p.pid && entry.eid === eid,
		);
		if (index < 0) {
			index = entries.findLastIndex((entry) => entry.pid === p.pid);
		}
		if (index >= 0) {
			amount = entries[index]!.value;
			entries.splice(index, 1);
		}
	}
	amount ??= tradedAwayCharge(p);
	teamSeason.numPlayersTradedAway = Math.max(
		0,
		teamSeason.numPlayersTradedAway - amount,
	);
};

// His charge as of a trade before players were recorded one by one: his
// value without potential from his ratings row then and his stats through
// then (as player.updateValues works it out), into tradedAwayCharge's curve.
const chargeThen = (
	p: Player,
	ratings: Player["ratings"][number],
	season: number,
	phase: Phase,
) => {
	const index = p.ratings.indexOf(ratings);
	const valueNoPot = value(
		{
			...p,
			ratings: p.ratings.slice(0, index + 1) as Player["ratings"],
			stats: p.stats.filter(
				(row) =>
					row.season < season ||
					(row.season === season && phase > PHASE.PLAYOFFS),
			),
		},
		{
			noPot: true,
			ovrMean: local.playerOvrMean,
			ovrStd: local.playerOvrStd,
		},
	);
	return helpers.sigmoid(valueNoPot / 100, 30, 0.47);
};

const moodFactor = (tid: number, moodTraits: Player["moodTraits"]) =>
	-finishedComponent("trades", -1, { moodTraits }, tid);

// Where a team stands on the trades part of its players' mood, and where it
// would stand after trading away pidsAway - worked out by the same code the
// mood and the trade use. With breakdown, also every player behind each
// season's total.
export const getTradeMood = async ({
	breakdown,
	pidsAway,
	tid,
	toTid,
}: {
	breakdown?: boolean;
	pidsAway: number[];
	tid: number;
	// Who the trade on screen sends them to, if it is known.
	toTid?: number;
}): Promise<TradeMoodInfo> => {
	const season = g.get("season");
	const teamSeasons = await idb.cache.teamSeasons.indexGetAll(
		"teamSeasonsByTidSeason",
		[
			[tid, season - 2],
			[tid, season],
		],
	);
	const current = teamSeasons.find((ts) => ts.season === season);

	const adding: TradedAwayEntry[] = [];
	for (const pid of pidsAway) {
		const p = await idb.cache.players.get(pid);
		if (p) {
			adding.push({
				pid,
				name: `${p.firstName} ${p.lastName}`,
				value: current ? tradedAwayCharge(p) : 0,
			});
		}
	}

	const added = adding.reduce((sum, entry) => sum + entry.value, 0);
	const teamSeasonsAfter = teamSeasons.map((ts) =>
		ts === current
			? {
					...ts,
					numPlayersTradedAway: ts.numPlayersTradedAway + added,
				}
			: ts,
	);

	const factor = moodFactor(tid, []);
	const factorLoyal = g.get("playerMoodTraits")
		? moodFactor(tid, ["L"])
		: undefined;

	// Trades count less each season, so what is there now is already enough to
	// know what the coming seasons' players will feel.
	const numbersIn = (inSeason: number) => {
		const before = getNumPlayersTradedAwayNormalized(teamSeasons, inSeason);
		const after = getNumPlayersTradedAwayNormalized(teamSeasonsAfter, inSeason);
		return {
			before,
			after,
			hitBefore: factor * tradeMoodRaw(before),
			hitAfter: factor * tradeMoodRaw(after),
		};
	};

	const info: TradeMoodInfo = {
		tid,
		...numbersIn(season),
		factor,
		factorLoyal,
		canRefuse: g.get("playersRefuseToNegotiate"),
		threshold: TRADE_MOOD_THRESHOLD,
		adding,
		charged: current !== undefined,
		years: TRADE_MOOD_WEIGHTS.map((_, ahead) => ({
			season: season + ahead,
			...numbersIn(season + ahead),
		})),
	};

	if (breakdown) {
		// For chargeThen
		await updateOvrMeanStd();

		info.addingPlayers = [];
		for (const entry of adding) {
			const p = await idb.cache.players.get(entry.pid);
			const ratings = p?.ratings.at(-1);
			info.addingPlayers.push({
				...entry,
				pos: ratings?.pos,
				ovr: ratings?.ovr,
				toTid,
			});
		}

		info.seasons = [];
		for (const i of TRADE_MOOD_WEIGHTS.keys()) {
			const s = season - i;
			const ts = teamSeasons.find((row) => row.season === s);
			const entries = ts?.tradedAway ?? [];
			const total = ts?.numPlayersTradedAway ?? 0;
			const recorded = entries.reduce((sum, entry) => sum + entry.value, 0);
			const earlierValue = total - recorded;

			// This season's trades: where each player went and what he was
			// then. Players not recorded one by one were traded away before
			// that was kept: each gets his share of what they added together,
			// in proportion to his charge worked out from his ratings then.
			const players: TradeMoodPlayer[] = [];
			const earlier: { row: TradeMoodPlayer; estimate: number }[] = [];
			const recordedEids = new Set(entries.map((entry) => entry.eid));
			const fromEvents = new Map<string, TradeMoodPlayer>();
			if (total > 0) {
				const events = await idb.merged.events.getAll({ season: s });
				for (const event of events) {
					if (event.type !== "trade" || !event.teams) {
						continue;
					}
					const j = event.tids.indexOf(tid);
					if (j < 0) {
						continue;
					}
					const k = j === 0 ? 1 : 0;
					// Each side's assets are what it received
					for (const asset of event.teams[k].assets) {
						if (!("pid" in asset)) {
							continue;
						}
						const p = await idb.merged.players.get(asset.pid);
						const ratings = p
							? findRatingsRow(
									p.ratings,
									asset.ratingsIndex,
									s,
									event.phase ?? PHASE.REGULAR_SEASON,
								)
							: undefined;
						const row: TradeMoodPlayer = {
							pid: asset.pid,
							name: asset.name,
							pos: ratings?.pos,
							ovr: ratings?.ovr,
							toTid: event.tids[k],
						};
						if (recordedEids.has(event.eid)) {
							fromEvents.set(`${event.eid}-${asset.pid}`, row);
						} else if (earlierValue > 1e-6) {
							const phase = event.phase ?? PHASE.REGULAR_SEASON;
							let estimate = 0;
							if (
								p &&
								ratings &&
								!helpers.justDrafted(
									{ draft: p.draft, contract: asset.contract },
									phase,
									s,
								)
							) {
								estimate = chargeThen(p, ratings, s, phase);
							}
							earlier.push({ row, estimate });
						}
					}
				}
			}
			const estimates = earlier.reduce(
				(sum, { estimate }) => sum + estimate,
				0,
			);
			for (const { row, estimate } of earlier) {
				players.push({
					...row,
					value:
						estimates > 0
							? (earlierValue * estimate) / estimates
							: earlierValue / earlier.length,
					estimated: true,
				});
			}
			for (const entry of entries) {
				const row = fromEvents.get(`${entry.eid}-${entry.pid}`);
				players.push({
					...(row ?? { pid: entry.pid, name: entry.name }),
					value: entry.value,
				});
			}

			info.seasons.push({
				season: s,
				total,
				players,
				earlierValue: Math.max(0, earlierValue),
			});
		}
	}

	return info;
};
