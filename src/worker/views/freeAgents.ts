import { PHASE, PLAYER } from "../../common/constants.ts";
import type {
	FaDayResults,
	FlatContractInfo,
	MoodTrait,
	Phase,
	Player,
} from "../../common/types.ts";
import { defineView } from "../util/defineView.ts";
import { groupByUnique, orderBy } from "../../common/utils.ts";
import { player, team } from "../core/index.ts";
import {
	faBoardActive,
	faBoardKnown,
	faBoardShown,
	faResultsShown,
	getMyFaBoard,
	normalPrices,
} from "../core/sync/index.ts";
import { idb } from "../db/index.ts";
import { g } from "../util/index.ts";
import addFirstNameShort from "../util/addFirstNameShort.ts";
import { AbbrevsCache } from "../util/AbbrevsCache.ts";
import { bySport } from "../../common/sportFunctions.ts";
import type { RouteParams } from "../../ui/router/types.ts";
import { helpers } from "../util/index.ts";
import { validateSeason, validateTeam } from "../util/processInputs.ts";
import { recruitingBoard } from "../core/collegeLevel/recruitingBoard.ts";
import { isSchoolTid, sidOfTid, statsRowsAt } from "../../common/college.ts";

const processInputs = (params: RouteParams<"freeAgents">) => {
	// The college level's Recruiting (the Transfer Portal in its weeks), or
	// one school's (its team pages' Recruiting link).
	if (
		(params.type === "college" || params.team !== undefined) &&
		g.get("collegeLevel")
	) {
		const tid =
			params.team === undefined
				? undefined
				: validateTeam(params.team, [], true);
		return {
			college: true,
			season: "current" as const,
			type: "available" as const,
			teamSid:
				tid !== undefined && isSchoolTid(tid) ? sidOfTid(tid) : undefined,
		};
	}

	if (g.get("phase") === PHASE.RESIGN_PLAYERS) {
		return {
			redirectUrl: helpers.leagueUrl(["negotiation"]),
		};
	}

	let season: number | "current";
	if (params.season && params.season !== "current") {
		season = validateSeason(params.season);
	} else {
		season = "current";
	}

	let type: "available" | "signed" | "both";
	if (season !== "current") {
		// If this is a previous season, force type to be "both" because "available" will be none and "both" looks better when switching to current season than "signed"
		type = "both";
	} else if (params.type === "signed") {
		type = "signed";
	} else if (params.type === "both") {
		type = "both";
	} else {
		type = "available";
	}

	return {
		college: false,
		season,
		type,
		teamSid: undefined,
	};
};

// Call this after player.formatAll, with the raw player objects that were passed to player.formatAll. getContractAmount can override the contract amount used for each player's mood
export const addMood = async <T extends { pid: number }>(
	players: T[],
	playersRaw: Player[],
	getContract?: (p: T) => FlatContractInfo,
) => {
	const playersRawByPid = groupByUnique(playersRaw, "pid");

	const output: (T & {
		mood: Awaited<ReturnType<(typeof player)["moodInfos"]>>;
	})[] = [];
	for (const p of players) {
		const pRaw = playersRawByPid[p.pid];
		if (!pRaw) {
			throw new Error(`Raw player not found for pid ${p.pid}`);
		}

		output.push({
			...p,
			mood: await player.moodInfos(pRaw, {
				contract: getContract?.(p),
			}),
		});
	}

	return output;
};

export const FREE_AGENT_STATS = bySport({
	baseball: ["gp", "keyStats", "war"],
	basketball: ["min", "pts", "trb", "ast", "per"],
	football: ["gp", "keyStats", "av"],
	hockey: ["gp", "keyStats", "ops", "dps", "ps"],
} as const);

const isSeason = (
	freeAgencySeason: number,
	toCheck: {
		season: number;
		phase: Phase;
	},
) => {
	return (
		(toCheck.season === freeAgencySeason && toCheck.phase >= PHASE.PLAYOFFS) ||
		(toCheck.season === freeAgencySeason + 1 && toCheck.phase < PHASE.PLAYOFFS)
	);
};

export type FreeAgentTransaction = Extract<
	NonNullable<Player["transactions"]>[number],
	{ type: "freeAgent" }
>;

// Last team the player played a game for before becoming a free agent, from his stats rows, since releases and expired contracts are not stored as transactions. For a player who was already signed, only stats rows from before his signing are considered. Undefined if he never played a game, like an undrafted player.
const getPrevTeamStatsRow = (
	p: Player,
	freeAgentTransaction: FreeAgentTransaction | undefined,
) => {
	let prevStatsRow;
	// (Pro rows only: a college line's school is not a previous team.)
	for (const ps of statsRowsAt(p.stats, "pro")) {
		if (freeAgentTransaction) {
			const { season, phase, tid } = freeAgentTransaction;
			if (ps.season > season) {
				break;
			}

			// Signed during the regular season, so a row from that season might be from after the signing, either for the signing team or from the playoffs
			if (
				ps.season === season &&
				phase < PHASE.PLAYOFFS &&
				(ps.playoffs || ps.tid === tid)
			) {
				break;
			}
		}

		prevStatsRow = ps;
	}

	if (prevStatsRow) {
		return {
			season: prevStatsRow.season,
			tid: prevStatsRow.tid,
		};
	}
};

const getPlayers = async (
	season: number | "current",
	freeAgencySeason: number,
	type: "both" | "available" | "signed",
) => {
	let available: Player[] = [];
	let signed: Player[] = [];
	let user: Player[] = [];

	if (season === "current") {
		user = await idb.cache.players.indexGetAll(
			"playersByTid",
			g.get("userTid"),
		);

		if (type !== "signed") {
			available = await idb.cache.players.indexGetAll(
				"playersByTid",
				PLAYER.FREE_AGENT,
			);
		}

		if (type !== "available") {
			signed = await idb.cache.players.getAll();
		}

		if (type === "both") {
			// Ensure players don't appear both available and signed, like they were signed and then released again
			const availablePids = new Set(available.map((p) => p.pid));
			signed = signed.filter((p) => !availablePids.has(p.pid));
		}
	} else {
		if (type !== "available") {
			signed = await idb.merged.players.getAll({ activeSeason: season });
		}
	}

	const signedWithTransactions: {
		p: Player;
		freeAgentTransaction: FreeAgentTransaction;
	}[] = [];
	for (const p of signed) {
		const freeAgentTransaction = p.transactions?.findLast(
			(row): row is FreeAgentTransaction =>
				row.type === "freeAgent" && isSeason(freeAgencySeason, row),
		);
		if (freeAgentTransaction) {
			signedWithTransactions.push({ p, freeAgentTransaction });
		}
	}

	return {
		available,
		signed: signedWithTransactions,
		user,
	};
};

// Recruiting on a pro league's college level (collegeLevel/recruiting.ts):
// this season's high school class, or the transfer portal in the offseason,
// as Free Agents. A player's ask is his NIL a year, his mood is what his
// interest in your school is made of and his odds of picking it; the school
// you coach's NIL left is its cap space, its open scholarships its roster
// spots. Your list (where your weekly recruiting goes) is the board.
// teamSid: one school's (its team pages' link), read only unless it's yours.
const collegeFreeAgents = async (teamSid: number | undefined) => {
	const board = await recruitingBoard(undefined, teamSid);
	const { school, portal } = board;
	const season = g.get("season");
	const stats = portal ? FREE_AGENT_STATS : [];
	const players = board.recruits.map((r) => ({
		pid: r.pid,
		tid: r.tid,
		name: r.name,
		firstName: r.firstName,
		firstNameShort: undefined as string | undefined,
		lastName: r.lastName,
		age: r.age,
		injury: r.injury,
		watch: r.watch,
		jerseyNumber: undefined as string | undefined,
		draft: undefined,
		ratings: r.ratings,
		stats: (r.stats ?? {}) as Record<string, number>,
		// His NIL ask, a year.
		contract: { amount: r.ask / 1000, exp: season + 1 },
		mood: {
			user: {
				...(r.mood?.user ?? {
					components: {
						marketSize: 0,
						facilities: 0,
						teamPerformance: 0,
						hype: 0,
						loyalty: 0,
						trades: 0,
						playingTime: 0,
						rookieContract: 0,
						difficulty: 0,
						relatives: 0,
					},
					probWilling: 0,
					traits: [] as MoodTrait[],
					willing: true,
				}),
				contractAmount: r.ask,
			},
		},
		freeAgentType: "available" as const,
		recruit: r,
	}));

	return {
		college: true as const,
		capSpace: school ? (school.nilBudget - school.nilPledged) / 1000 : 0,
		challengeNoFreeAgents: false,
		faBoard: undefined,
		offerBoard: undefined,
		freeAgencySeason: season,
		numRosterSpots: school?.open ?? 0,
		payroll: school ? school.nilPledged / 1000 : 0,
		players,
		recruiting: {
			lastWeek: board.lastWeek,
			listCount: board.listCount,
			maxTargets: board.maxTargets,
			portal: board.portal,
			school: board.school,
			// The school whose recruiting this is (yours, or the one asked
			// for), and whether it was asked for (a team page).
			team: board.team,
			teamPage: teamSid !== undefined,
			// Following college, coaching no school.
			following: board.userSid === undefined,
			classSize: board.classSize,
			week: board.week,
		},
		season: "current" as const,
		stats,
		type: "available" as const,
	};
};

export default defineView({
	id: "freeAgents",
	processInputs,
	load: async ({
		inputs: { college, season, teamSid, type },
		updateEvents,
		prevInputs,
	}) => {
		if (college) {
			return await collegeFreeAgents(teamSid);
		}

		if (
			updateEvents.has("firstRun") ||
			season === "current" ||
			(updateEvents.has("newPhase") && g.get("phase") === PHASE.FREE_AGENCY) ||
			season !== prevInputs?.season ||
			type !== prevInputs?.type
		) {
			const userTid = g.get("userTid");

			let freeAgencySeason;
			if (season === "current") {
				if (g.get("phase") >= PHASE.PLAYOFFS) {
					freeAgencySeason = g.get("season");
				} else {
					freeAgencySeason = g.get("season") - 1;
				}
			} else {
				// Starting free agency in season, up until right before free agency in season + 1
				freeAgencySeason = season;
			}

			const payroll = await team.getPayroll(userTid);
			const playersByType = await getPlayers(season, freeAgencySeason, type);
			const capSpace = (g.get("salaryCap") - payroll) / 1000;

			const getPlayersFiltered = (players: Player[]) =>
				player.formatAll(players, {
					attrs: [
						"pid",
						"name",
						"firstName",
						"lastName",
						"tid",
						"age",
						"contract",
						"injury",
						"watch",
						"jerseyNumber",
						"draft",
					],
					ratings: ["ovr", "pot", "skills", "pos"],
					stats: FREE_AGENT_STATS,
					season: season === "current" ? g.get("season") : freeAgencySeason,
					showNoStats: true,
					showRookies: true,
					fuzz: true,
					oldStats: true,
					mergeStats: "totOnly",
				});

			const prevTeamStatsRowsByPid = new Map<
				number,
				ReturnType<typeof getPrevTeamStatsRow>
			>();
			for (const p of playersByType.available) {
				prevTeamStatsRowsByPid.set(p.pid, getPrevTeamStatsRow(p, undefined));
			}
			for (const { p, freeAgentTransaction } of playersByType.signed) {
				prevTeamStatsRowsByPid.set(
					p.pid,
					getPrevTeamStatsRow(p, freeAgentTransaction),
				);
			}

			const abbrevsCache = new AbbrevsCache();
			for (const statsRow of prevTeamStatsRowsByPid.values()) {
				if (statsRow) {
					abbrevsCache.add(statsRow.season, statsRow.tid);
				}
			}
			for (const { freeAgentTransaction } of playersByType.signed) {
				// + 1 because it should consider abbrevs from the next game actually played, which will be the following calendar year after free agency starts
				abbrevsCache.add(freeAgencySeason + 1, freeAgentTransaction.tid);
			}
			await abbrevsCache.load();

			const getPrevTeam = (pid: number) => {
				const statsRow = prevTeamStatsRowsByPid.get(pid);
				if (statsRow) {
					return {
						...statsRow,
						abbrev: abbrevsCache.get(statsRow.season, statsRow.tid),
					};
				}
			};

			const availablePlayers = (
				await addMood(
					await getPlayersFiltered(playersByType.available),
					playersByType.available,
				)
			).map((p) => ({
				...p,
				freeAgentType: "available" as const,
				prevTeam: getPrevTeam(p.pid),
			}));

			const signedByPid = groupByUnique(
				playersByType.signed,
				(row) => row.p.pid,
			);

			const signedPlayers = [];
			for (const p of await getPlayersFiltered(
				playersByType.signed.map((row) => row.p),
			)) {
				const row = signedByPid[p.pid];
				if (!row) {
					throw new Error(`Signed player not found for pid ${p.pid}`);
				}
				const eid = row.freeAgentTransaction.eid;
				const freeAgentTransaction: FreeAgentTransaction & {
					abbrev: string;
					// The day he signed, on the NBA calendar.
					date?: string;
				} = {
					...row.freeAgentTransaction,
					abbrev: abbrevsCache.get(
						freeAgencySeason + 1,
						row.freeAgentTransaction.tid,
					),
					date:
						eid === undefined
							? undefined
							: (await idb.merged.events.get(eid))?.date,
				};
				signedPlayers.push({
					...p,
					freeAgentType: "signed" as const,
					freeAgentTransaction,
					prevTeam: getPrevTeam(p.pid),
				});
			}

			let players = addFirstNameShort([...availablePlayers, ...signedPlayers]);

			// Apply contract
			for (const p of players) {
				if (p.freeAgentType === "available") {
					p.contract.amount = p.mood.user.contractAmount / 1000;
				} else {
					let event;
					if (p.freeAgentTransaction.eid !== undefined) {
						event = await idb.merged.events.get(p.freeAgentTransaction.eid);
					}
					if (event && event.type === "freeAgent" && event.contract) {
						p.contract = {
							amount: event.contract.amount / 1000,
							exp: event.contract.exp,
						};
					} else {
						p.contract = {
							amount: 0,
							exp: p.freeAgentTransaction.season,
						};
					}
				}
			}

			// Default sort, used for the compare players link
			players = orderBy(players, (p) => p.contract.amount, "desc");

			// Multiplayer free-agency board: this team's current ranks plus the most
			// recent day's resolution record (odds, rolls, winners).
			const boardActive = season === "current" && faBoardActive();
			let faBoard;
			// (In a league with a server of its own it's another board.)
			const shown = season === "current" ? await faBoardShown() : undefined;
			let offerBoard;
			if (shown) {
				const { wants } = shown;
				const ranked: Player[] = [];
				for (const pid of wants?.pids ?? []) {
					const p = await idb.cache.players.get(pid);
					if (p) {
						ranked.push(p);
					}
				}
				offerBoard = {
					wants,
					players: addFirstNameShort(
						await addMood(await getPlayersFiltered(ranked), ranked),
					),
					normal: normalPrices([...ranked, ...playersByType.available]),
					maxRosterSize: g.get("maxRosterSize"),
					results: await faResultsShown(),
				};
			} else if (boardActive) {
				let results: FaDayResults | undefined;
				try {
					const currentSeason = g.get("season");
					const all = [
						...(await idb.cache.faDayResults.getAll()),
						...((await (idb.league as any).getAll("faDayResults")) ?? []),
					] as FaDayResults[];
					for (const row of all) {
						if (
							row.season === currentSeason &&
							(!results || row.daysLeft < results.daysLeft)
						) {
							results = row;
						}
					}
				} catch {
					// No results yet.
				}
				// Drop board entries that are no longer free agents (signed yesterday,
				// by us or anyone else), so a dead pid never occupies a slot.
				const pids: number[] = [];
				for (const pid of getMyFaBoard()?.pids ?? []) {
					const boardP = await idb.cache.players.get(pid);
					if (boardP && boardP.tid === PLAYER.FREE_AGENT) {
						pids.push(pid);
					}
				}

				faBoard = {
					known: faBoardKnown(),
					numSlots: g.get("userTids").length,
					pids,
					// (Without any team's board - a day recorded before boards
					// stopped being kept has them: a board is that team's alone.)
					results: results && {
						key: results.key,
						season: results.season,
						daysLeft: results.daysLeft,
						items: results.items,
						at: results.at,
					},
				};
			}

			return {
				// (Said, not left out: what a view returns is laid over what the
				// page had, so coming from Recruiting it would still be there.)
				college: false as const,
				recruiting: undefined,
				capSpace,
				challengeNoFreeAgents: g.get("challengeNoFreeAgents"),
				faBoard,
				offerBoard,
				freeAgencySeason,
				numRosterSpots: g.get("maxRosterSize") - playersByType.user.length,
				payroll: payroll / 1000,
				players,
				season,
				stats: FREE_AGENT_STATS,
				type,
			};
		}
	},
});
