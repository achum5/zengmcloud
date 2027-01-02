import { getContractSummaryOrThrow } from "../contract/index.ts";
import { takeBackCharge, tradedAwayCharge } from "./tradeMood.ts";
import type { TradedAwayEntry } from "../../../common/tradeMood.ts";
import { destinationOf, isMultiTeam } from "../../../common/tradeSides.ts";
import { PHASE } from "../../../common/constants.ts";
import { player } from "../index.ts";
import { idb } from "../../db/index.ts";
import {
	g,
	helpers,
	lock,
	local,
	logEvent,
	toUI,
	updatePlayMenu,
} from "../../util/index.ts";
import type {
	DraftPick,
	EventBBGM,
	Player,
	Team,
	TeamSeason,
	TradeEventTeams,
	TradeTeams,
} from "../../../common/types.ts";
import { getTeammateJerseyNumbers } from "../player/genJerseyNumber.ts";
import {
	applyCalendarDays,
	currentDayCount,
} from "../game/refreshCalendarDays.ts";
import { recomputeLocalUITeamOvrs } from "../../util/recomputeLocalUITeamOvrs.ts";
import setGameAttributes from "../league/setGameAttributes.ts";

// A mark no other trade will have: what a shared league's ready-ups compare
// to know whether a person's trade came after them (sync/draftReady.ts). Not
// a count - two trades made at once on two devices would both write the same
// next number, and the second would go unseen.
const newTradeMark = () =>
	`${Date.now().toString(36)}${Math.random().toString(36).slice(2, 8)}`;

const processTrade = async (
	tradeTeams: TradeTeams,
	initialHash: string | undefined,
	// For AI-AI trades: the reasoning behind the deal, stamped onto the event so
	// trade history can be audited against intent.
	aiTrade?: {
		initiatorTid: number;
		tiers: [string, string];
		dv: number;
		motivation: string;
	},
	// Why each side made it, for its Trade Summary (smartCpu/tradeReasons.ts).
	reasons?: Extract<EventBBGM, { type: "trade" }>["reasons"],
) => {
	local.undoLog.invalidate("transaction");

	// (Its own copy, for the undo: the trade page's trade is emptied after it.)
	const rawTeams = structuredClone(tradeTeams);
	const [first, second, ...others] = rawTeams;
	const tids: [number, number, ...number[]] = [
		first.tid,
		second.tid,
		...others.map((t) => t.tid),
	];

	// What each team got.
	const teams: TradeEventTeams = [
		{
			assets: [],
		},
		{
			assets: [],
		},
		...others.map(() => ({ assets: [] })),
	];
	const assetsOf = (tid: number) => teams[tids.indexOf(tid)]!.assets;
	// Said only where it isn't the other team.
	const fromTid = (tid: number) => (isMultiTeam(tids) ? { fromTid: tid } : {});

	// Who and what each team gives up, and where to.
	const givenUp: { players: Player[]; to: Map<number, number> }[] = [];
	for (const t of rawTeams) {
		const players = await idb.merged.players.getAll({ pids: t.pids });
		if (players.length !== t.pids.length) {
			throw new Error("Invalid pid");
		}
		givenUp.push({
			players,
			to: new Map(
				t.pids.map((pid) => [pid, destinationOf(rawTeams, t, "pids", pid)]),
			),
		});
	}
	const waiting = new Set(givenUp.flatMap(({ players }) => players));
	const toOf = (p: Player, j: number) => givenUp[j]!.to.get(p.pid)!;

	const playerTransactionInfo = new Map<Player, { fromTid: number }>();

	const undoInfoPlayers = new Map<
		number,
		{
			jerseyNumber: string | undefined;
			ptModifier: number;
			rosterOrder: number;
		}
	>();
	type UndoInfoTeams = {
		depth?: Team["depth"];
	};
	// The players charged in this trade, to put its eid on once it is logged.
	const chargedEntries: TradedAwayEntry[][] = rawTeams.map(() => []);
	const chargedSeasons: (TeamSeason | undefined)[] = rawTeams.map(
		() => undefined,
	);
	const undoInfoTeams: UndoInfoTeams[] = [];

	for (const [j, t] of rawTeams.entries()) {
		const { players } = givenUp[j]!;

		let teamSeason;
		if (players.length > 0) {
			teamSeason = await idb.cache.teamSeasons.indexGet(
				"teamSeasonsBySeasonTid",
				[g.get("season"), t.tid],
			);
		}

		undoInfoTeams.push({ depth: (await idb.cache.teams.get(t.tid))?.depth });
		if (teamSeason) {
			chargedSeasons[j] = teamSeason;
		}

		const duringSeason = g.get("phase") <= PHASE.PLAYOFFS;
		const dayCount = players.length > 0 ? await currentDayCount() : undefined;

		const playersToSave = [];
		for (const p of players) {
			undoInfoPlayers.set(p.pid, {
				jerseyNumber: p.jerseyNumber,
				ptModifier: p.ptModifier,
				rosterOrder: p.rosterOrder,
			});

			p.tid = toOf(p, j);
			waiting.delete(p);

			// p.gamesUntilTradable = 14; // Don't make traded players untradable
			p.ptModifier = 1; // Reset

			// On the NBA calendar, an injury's games on his new team's schedule
			// (refreshCalendarDays.ts).
			applyCalendarDays(p, dayCount);

			if (duringSeason) {
				// If two players being traded for each other have the same jersey number, that shouldn't be treated as conflict and they should be able to keep their jersey numbers - that's what the part about who his new team gives up does.
				// Recompute this for every player, otherwise two incoming players could pick the same jersey number.
				const teamJerseyNumbers = await getTeammateJerseyNumbers(p.tid, [
					p.pid,
					...rawTeams.find(({ tid }) => tid === p.tid)!.pids,
				]);

				// Also add other traded players coming to his new team, if they haven't been processed yet, so their current number doesn't get stolen before they get processed
				for (const [j2, { players: players2 }] of givenUp.entries()) {
					for (const p2 of players2) {
						if (waiting.has(p2) && toOf(p2, j2) === p.tid) {
							const currentNumber = helpers.getJerseyNumber(p2);
							if (currentNumber !== undefined) {
								teamJerseyNumbers.push(currentNumber);
							}
						}
					}
				}

				player.setJerseyNumber(
					p,
					await player.genJerseyNumber(p, teamJerseyNumbers),
				);
			}

			playerTransactionInfo.set(p, { fromTid: t.tid });

			playersToSave.push(p);

			const contract = getContractSummaryOrThrow(p);
			assetsOf(p.tid).push({
				pid: p.pid,
				name: `${p.firstName} ${p.lastName}`,
				contract,
				ratingsIndex: p.ratings.length - 1,
				statsIndex: p.stats.length - (duringSeason ? 0 : 1), // Used to always have 1 subtracted from it until addStatsRow was removed. This is kind of weird - statsIndex references the first stats row for the new team for trades before the playoffs end, and the last stats row for the old team for trades after the playoffs. This logic is kept just to maintain backwards compatibility, it's handled in tradeSummary.ts too.
				...fromTid(t.tid),
			});

			// The trades part of every player's mood on the team that gave him up,
			// kept player by player for the trade screens' breakdown
			if (teamSeason) {
				const value = tradedAwayCharge(p);
				teamSeason.numPlayersTradedAway += value;
				if (value > 0) {
					const entry: TradedAwayEntry = {
						pid: p.pid,
						name: `${p.firstName} ${p.lastName}`,
						value,
					};
					teamSeason.tradedAway = [...(teamSeason.tradedAway ?? []), entry];
					chargedEntries[j]!.push(entry);
				}
			}
		}
		await idb.cache.players.putAll(playersToSave);

		if (teamSeason) {
			await idb.cache.teamSeasons.put(teamSeason);
		}

		const draftPicksToSave = [];
		for (const dpid of t.dpids) {
			const dp = await idb.cache.draftPicks.get(dpid);
			if (!dp) {
				throw new Error("Invalid dpid");
			}
			dp.tid = destinationOf(rawTeams, t, "dpids", dpid);
			draftPicksToSave.push(dp);

			assetsOf(dp.tid).push({
				dpid: dp.dpid,
				season: dp.season,
				round: dp.round,
				originalTid: dp.originalTid,
				...fromTid(t.tid),
			});
		}
		await idb.cache.draftPicks.putAll(draftPicksToSave);
	}

	// Need to reset roserOrder for other players on roster on undo
	const undoInfoOtherPlayers = new Map<
		number,
		{ tid: number; rosterOrder: number }
	>();
	for (const tid of tids) {
		const otherPlayers = (
			await idb.cache.players.indexGetAll("playersByTid", tid)
		).filter((p) => !undoInfoPlayers.has(p.pid));
		for (const p of otherPlayers) {
			undoInfoOtherPlayers.set(p.pid, {
				tid: p.tid,
				rosterOrder: p.rosterOrder,
			});
		}
	}

	let pidsEvent = rawTeams.flatMap((t) => t.pids);
	const dpidsEvent = rawTeams.flatMap((t) => t.dpids);

	let maxPlayerValue = -Infinity;
	let maxPid: number | undefined;
	for (const pid of pidsEvent) {
		const p = await idb.cache.players.get(pid);
		if (p && p.valueFuzz > maxPlayerValue) {
			maxPlayerValue = p.valueFuzz;
			maxPid = p.pid;
		}
	}

	// Make sure to show best player first, so his picture is shown in news feed
	if (maxPid !== undefined) {
		pidsEvent = [maxPid, ...pidsEvent.filter((pid) => pid !== maxPid)];
	}

	const eid = await logEvent({
		type: "trade",
		showNotification: false,
		pids: pidsEvent,
		dpids: dpidsEvent,
		tids,
		score: Math.round(helpers.bound(maxPlayerValue - 40, 0, Infinity)),
		teams,
		phase: g.get("phase"),
		aiTrade,
		reasons,
	});

	// A trade a person's team is in: a ready-up that asked to be taken back by
	// one stands no longer. In the trade's own change, so a league mate whose
	// league shows the trade sees the mark with it, never one without the other.
	const userTids = g.get("userTids");
	if (tids.some((tid) => userTids.includes(tid))) {
		await setGameAttributes({ userTradeMark: newTradeMark() });
	}

	// Can only do this now, after we know the eid
	for (const [j, teamSeason] of chargedSeasons.entries()) {
		if (teamSeason && chargedEntries[j]!.length > 0) {
			for (const entry of chargedEntries[j]!) {
				entry.eid = eid;
			}
			await idb.cache.teamSeasons.put(teamSeason);
		}
	}
	for (const [p, info] of playerTransactionInfo) {
		if (!p.transactions) {
			p.transactions = [];
		}
		p.transactions.push({
			season: g.get("season"),
			phase: g.get("phase"),
			tid: p.tid,
			type: "trade",
			fromTid: info.fromTid,
			eid,
		});
		await idb.cache.players.put(p);
	}

	// Views wait for a phase change to finish (lock.runView), so a trade made
	// during one - the smart CPU trades as offseason phases open
	// (phase/finalize.ts) - must not wait for the refresh: it would wait for the
	// phase change, and the phase change for it. The refresh runs once the phase
	// change is done.
	if (lock.get("newPhase")) {
		void toUI("realtimeUpdate", [["playerMovement"]]);
	} else {
		await toUI("realtimeUpdate", [["playerMovement"]]);
	}
	await recomputeLocalUITeamOvrs();

	// If draft pick was changed...
	if (g.get("phase") === PHASE.DRAFT) {
		await updatePlayMenu();
	}

	const savedTrade =
		initialHash !== undefined
			? await idb.cache.savedTrades.get(initialHash)
			: undefined;

	const undo = async () => {
		// Collect assets: where the trade took them, or it can't be undone
		const players: Player[][] = [];
		const draftPicks: DraftPick[][] = [];
		for (const t of rawTeams) {
			const playersBack = await idb.merged.players.getAll({ pids: t.pids });
			if (playersBack.length !== t.pids.length) {
				return false;
			}
			for (const p of playersBack) {
				if (p.tid !== destinationOf(rawTeams, t, "pids", p.pid)) {
					return false;
				}
			}
			players.push(playersBack);

			const picksBack: DraftPick[] = [];
			for (const dpid of t.dpids) {
				const dp = await idb.cache.draftPicks.get(dpid);
				if (!dp || dp.tid !== destinationOf(rawTeams, t, "dpids", dpid)) {
					return false;
				}
				picksBack.push(dp);
			}
			draftPicks.push(picksBack);
		}

		// Revert trade
		for (const [i, { tid }] of rawTeams.entries()) {
			for (const p of players[i]!) {
				p.tid = tid;

				p.transactions = p.transactions?.filter(
					(row) => row.type !== "trade" || row.eid !== eid,
				);

				const info = undoInfoPlayers.get(p.pid);
				if (info) {
					Object.assign(p, info);
				}
			}
			await idb.cache.players.putAll(players[i]!);

			for (const dp of draftPicks[i]!) {
				dp.tid = tid;
			}
			await idb.cache.draftPicks.putAll(draftPicks[i]!);
		}

		// Restore other various state

		for (const [pid, { tid, rosterOrder }] of undoInfoOtherPlayers) {
			const p = await idb.cache.players.get(pid);
			if (p?.tid === tid) {
				p.rosterOrder = rosterOrder;
				await idb.cache.players.put(p);
			}
		}

		await idb.cache.trade.put({
			rid: 0,
			teams: rawTeams,
		});

		if (savedTrade !== undefined) {
			await idb.cache.savedTrades.put(savedTrade);
		}

		for (const [i, tid] of tids.entries()) {
			const undoInfoTeam = undoInfoTeams[i]!;
			if (undoInfoTeam.depth) {
				const t = await idb.cache.teams.get(tid);
				if (t) {
					t.depth = undoInfoTeam.depth;
					await idb.cache.teams.put(t);
				}
			}
			// What this trade was charged with, and only that: the team can have
			// made another since.
			if (chargedEntries[i]!.length > 0) {
				const teamSeason = await idb.cache.teamSeasons.indexGet(
					"teamSeasonsBySeasonTid",
					[g.get("season"), tid],
				);
				if (teamSeason) {
					for (const { pid } of chargedEntries[i]!) {
						const p = players[i]!.find((p) => p.pid === pid)!;
						takeBackCharge(teamSeason, p, eid);
					}
					await idb.cache.teamSeasons.put(teamSeason);
				}
			}
		}

		await idb.cache.events.delete(eid);

		void toUI("realtimeUpdate", [["playerMovement", "undoTrade"]]);
		void recomputeLocalUITeamOvrs();

		return true;
	};

	return undo;
};

export default processTrade;
