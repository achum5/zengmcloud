import { idb } from "../db/index.ts";
import { g, helpers, lock } from "../util/index.ts";
import dailySchedule from "../views/dailySchedule.ts";
import draftHistory from "../views/draftHistory.ts";
import history from "../views/history.ts";
import playoffSeries from "../views/playoffSeries.ts";
import rivalry from "../views/rivalry.ts";
import roster from "../views/roster.ts";
import standings from "../views/standings.ts";
import teamHistory from "../views/teamHistory.ts";
import tradeSummary from "../views/tradeSummary.ts";
import { getTeamInfoBySeason } from "../util/getTeamInfoBySeason.ts";
import { popoverLevel } from "./ratingsStatsPopoverInfo.ts";
import { getCommon } from "../views/player.ts";
import { PLAYER } from "../../common/constants.ts";
import { collegeClassLabel, isSchoolTid } from "../../common/college.ts";
import { season as seasonCore } from "../core/index.ts";
import { getLiveGate, liveScheduleRow } from "../util/liveGameGate.ts";
import { makeAbbrevsUnique, setTeamInfo } from "../views/gameLog.ts";
import { getTopPlayers, getUpcoming } from "../views/schedule.ts";
import { collegeScheduleShown } from "../core/collegeLevel/proDays.ts";
import { isCollegeGid } from "../../common/college.ts";
import { isAllStarTid } from "../../common/specialGames.ts";
import { processPlayerStats } from "../../common/processPlayerStats.ts";
import { orderBy } from "../../common/utils.ts";
import { bySport } from "../../common/sportFunctions.ts";
import type {
	LinkPreview,
	LinkPreviewBrand,
	LinkPreviewDayCard,
	LinkPreviewGame,
	LinkPreviewRivalryCard,
	LinkPreviewScore,
	LinkPreviewSeriesCard,
	LinkPreviewStandingsCard,
	LinkPreviewPlayer,
	LinkPreviewDraftCard,
	LinkPreviewFranchiseCard,
	LinkPreviewPlayerCard,
	LinkPreviewSeasonCard,
	LinkPreviewTarget,
	LinkPreviewTeam,
	LinkPreviewTeamCard,
	LinkPreviewTile,
	LinkPreviewTradeCard,
} from "../../common/linkPreview.ts";
import type { Game, Player } from "../../common/types.ts";
import { getCurrentContract } from "../../common/contracts.ts";
import { contractToSummary } from "../core/contract/index.ts";

// WHAT A LINK'S QUICK LOOK SHOWS (see ui/util/linkPreview.ts), worked out
// by the same code as the page it opens: a game's box score, or before
// tip-off its schedule row as the schedule pages have it (getUpcoming); a
// team's (or a school's) page, run as it runs when opened (views/roster.ts);
// a player's, as the ratings/stats popover has him.

const PLAYERS_PER_TEAM = 3;

// The game's best three on each side, by Game Score (basketball).
const gameLeaders = (players: any[]): LinkPreviewPlayer[] => {
	if (__SPORT !== "basketball") {
		return [];
	}
	return orderBy(
		players
			.filter((p) => p.min > 0)
			.map((p) => {
				const s = processPlayerStats(p, ["pts", "trb", "ast", "gmsc"]);
				return {
					player: {
						pid: p.pid,
						name: p.name,
						pos: p.pos,
						pts: s.pts,
						trb: s.trb,
						ast: s.ast,
					},
					gmsc: s.gmsc as number,
				};
			}),
		"gmsc",
		"desc",
	)
		.slice(0, PLAYERS_PER_TEAM)
		.map((row) => row.player);
};

const playedGame = async (game: Game): Promise<LinkPreviewGame> => {
	const allStars = isAllStarTid(game.teams[0].tid)
		? await idb.merged.allStars.get(game.season)
		: undefined;
	const teams = helpers.deepCopy(game.teams) as any[];
	for (const i of [0, 1] as const) {
		await setTeamInfo(teams[i], i, allStars, game);
	}
	makeAbbrevsUnique(teams as [any, any]);

	const overtime = helpers.overtimeText(game.overtimes, game.numPeriods);
	return {
		kind: "game",
		gid: game.gid,
		season: game.season,
		date: game.date,
		day: game.day,
		status: "final",
		overtime: overtime === "" ? undefined : overtime,
		numPeriods: game.numPeriods ?? 4,
		playoffs: game.playoffs,
		teams: teams.map((t): LinkPreviewTeam => ({
			tid: t.tid,
			abbrev: t.abbrev ?? "",
			region: t.region ?? "",
			name: t.name ?? "",
			imgURL: t.imgURL || undefined,
			imgURLSmall: t.imgURLSmall,
			colors: t.colors,
			won: t.won,
			lost: t.lost,
			tied: t.tied,
			otl: t.otl,
			playoffs: t.playoffs,
			rank: t.rank,
			pts: t.pts,
			ptsQtrs: t.ptsQtrs,
			players: gameLeaders(t.players),
		})) as [LinkPreviewTeam, LinkPreviewTeam],
		spread: game.spread,
	};
};

// Each side's three best by rating, with their averages, as the Daily
// Schedule's cards pick them (getTopPlayers).
const keyPlayers = async (
	tids: [number, number],
	day: number | undefined,
): Promise<[LinkPreviewPlayer[], LinkPreviewPlayer[]]> => {
	if (__SPORT !== "basketball" || tids.some((tid) => tid < 0)) {
		return [[], []];
	}
	const top = await getTopPlayers<any[]>(
		undefined,
		PLAYERS_PER_TEAM,
		day,
		tids,
	);
	if (top.type !== "byTid") {
		return [[], []];
	}
	const of = (tid: number) =>
		orderBy(top.playersByTid[tid] ?? [], (p: any) => p.ratings.ovr, "desc").map(
			(p: any): LinkPreviewPlayer => ({
				pid: p.pid,
				name: p.name,
				pos: p.ratings.pos,
				pts: p.stats.pts ?? 0,
				trb: p.stats.trb ?? 0,
				ast: p.stats.ast ?? 0,
				injury:
					p.injury.gamesRemaining > 0
						? {
								type: p.injury.type,
								// (Days on the calendar, as the roster's badge.)
								gamesRemaining:
									p.injury.daysRemaining ?? p.injury.gamesRemaining,
							}
						: undefined,
			}),
		);
	return [of(tids[0]), of(tids[1])];
};

// A team as a schedule row has it: its name and logo from the league's (a
// school's come with the row).
const branding = (t: {
	tid: number;
	branding?: {
		abbrev: string;
		region: string;
		name: string;
		imgURL?: string;
		imgURLSmall?: string;
	};
}) => {
	const info = t.branding ?? g.get("teamInfoCache")[t.tid];
	return {
		abbrev: info?.abbrev ?? "",
		region: info?.region ?? "",
		name: info?.name ?? "",
		imgURL: info?.imgURL || undefined,
		imgURLSmall: info?.imgURLSmall,
	};
};

const upcomingGame = async (
	row: {
		date?: string;
		day: number;
		gid: number;
		season: number;
		spread?: number;
		total?: number;
		national?: { network: string };
		teams: [any, any];
	},
	status: "live" | "upcoming",
): Promise<LinkPreviewGame> => {
	const players = await keyPlayers(
		[row.teams[0].tid, row.teams[1].tid],
		row.day,
	);
	const colors = await Promise.all(
		row.teams.map(
			async (t) => (await getTeamInfoBySeason(t.tid, row.season))?.colors,
		),
	);
	return {
		kind: "game",
		gid: row.gid,
		season: row.season,
		date: row.date,
		day: row.day,
		status,
		numPeriods: g.get("numPeriods"),
		playoffs: !!row.teams[0].playoffs || undefined,
		teams: row.teams.map((t, i): LinkPreviewTeam => ({
			tid: t.tid,
			...branding(t),
			colors: colors[i],
			won: t.won,
			lost: t.lost,
			tied: t.tied,
			otl: t.otl,
			playoffs: t.playoffs,
			rank: t.rank,
			players: players[i]!,
		})) as [LinkPreviewTeam, LinkPreviewTeam],
		spread: row.spread,
		total: row.total,
		network: row.national?.network,
	};
};

const gamePreview = async (
	gid: number,
): Promise<LinkPreviewGame | undefined> => {
	// Being played live in the room: as it stood at tip-off, no score.
	const gate = await getLiveGate();
	if (gate.hidden.has(gid)) {
		const live = gate.games.get(gid);
		return live ? upcomingGame(liveScheduleRow(live), "live") : undefined;
	}

	const game = await idb.merged.games.get(gid);
	if (game) {
		return playedGame(game);
	}

	// Still to come: its row as the schedule pages show it.
	const schedule = isCollegeGid(gid)
		? await collegeScheduleShown()
		: await seasonCore.getSchedule();
	const row = schedule.find((game) => game.gid === gid);
	// (Not the All-Star Game or the trade deadline's row.)
	if (!row || row.homeTid < 0 || row.awayTid < 0) {
		return undefined;
	}
	const upcoming = (
		await getUpcoming({ tid: row.homeTid, day: row.day, withTotals: true })
	).find((game) => game.gid === gid);
	return upcoming ? upcomingGame(upcoming, "upcoming") : undefined;
};

// THE PAGE A LINK OPENS, run as it is when opened (its own processInputs
// and load, from the link's own params), only peeked at: nothing on it is
// marked as seen. Its data, for a card to sum up.
const peekView = async <Inputs extends object>(
	view: {
		processInputs?: (params: any, ctxBBGM: unknown) => any;
		load: (args: any) => unknown;
	},
	params: Record<string, string | undefined>,
): Promise<{ inputs: Inputs; data: any } | undefined> => {
	const inputs = view.processInputs?.(params, undefined) ?? {};
	if (!inputs || "redirectUrl" in inputs) {
		return;
	}
	const data: any = await lock.runView(() =>
		view.load({
			inputs,
			updateEvents: new Set(["firstRun"]),
			prevInputs: undefined,
			prevOutput: {},
			conditions: { peek: true },
		}),
	);
	if (!data || data.errorMessage || data.redirectUrl) {
		return;
	}
	return { inputs, data };
};

// A team as a band shows it, that season.
const brandOf = async (tid: number, season: number) => {
	const info = await getTeamInfoBySeason(tid, season);
	return {
		tid,
		abbrev: info?.abbrev ?? "",
		region: info?.region ?? "",
		name: info?.name ?? "",
		imgURL: info?.imgURL || undefined,
		imgURLSmall: info?.imgURLSmall,
		colors: info?.colors,
	};
};

// A TEAM'S PAGE, its top.
const teamPreview = async (
	team: string,
	season: string | undefined,
): Promise<LinkPreviewTeamCard | undefined> => {
	const peeked = await peekView<{ tid: number; season: number }>(roster, {
		team,
		season,
	});
	if (!peeked?.data.t) {
		return;
	}
	const { inputs, data } = peeked;
	const { t, moreInfo } = data;
	const school = isSchoolTid(inputs.tid);
	const info = await getTeamInfoBySeason(inputs.tid, inputs.season);

	// The starting five: the first five of the lineup, or a past season's
	// five who played most (as the page has them, in that order).
	const players: LinkPreviewPlayer[] =
		__SPORT === "basketball"
			? (data.players as any[])
					.slice(0, g.get("numPlayersOnCourt"))
					.map((p) => ({
						pid: p.pid,
						name: p.name,
						pos: p.ratings.pos,
						ovr: p.ratings.ovr,
						pts: p.stats.pts ?? 0,
						trb: p.stats.trb ?? 0,
						ast: p.stats.ast ?? 0,
						injury:
							inputs.season === g.get("season") && p.injury.gamesRemaining > 0
								? {
										type: p.injury.type,
										gamesRemaining:
											p.injury.daysRemaining ?? p.injury.gamesRemaining,
									}
								: undefined,
					}))
			: [];

	const gp = t.stats?.gp ?? 0;
	return {
		kind: "team",
		tid: inputs.tid,
		season: inputs.season,
		abbrev: info?.abbrev ?? "",
		region: t.seasonAttrs.region ?? t.region ?? "",
		name: t.seasonAttrs.name ?? t.name ?? "",
		imgURL: t.seasonAttrs.imgURL || info?.imgURL || undefined,
		imgURLSmall: info?.imgURLSmall,
		colors: info?.colors,
		school,
		won: t.seasonAttrs.won,
		lost: t.seasonAttrs.lost,
		tied: t.seasonAttrs.tied,
		otl: t.seasonAttrs.otl,
		wonConf: t.seasonAttrs.wonConf,
		lostConf: t.seasonAttrs.lostConf,
		place: t.rank,
		conf: data.playoffsByConf
			? (data.conf?.abbrev ?? data.conf?.name ?? "conference")
			: "league",
		rank: data.collegeInfo?.top25Rank,
		roundsWonText: t.roundsWonText || undefined,
		pts:
			moreInfo?.pts ??
			(gp > 0 && t.stats.pts !== undefined
				? { value: t.stats.pts }
				: undefined),
		oppPts:
			moreInfo?.oppPts ??
			(gp > 0 && t.stats.oppPts !== undefined
				? { value: t.stats.oppPts }
				: undefined),
		mov:
			gp > 0 && t.stats.pts !== undefined
				? t.stats.pts - t.stats.oppPts
				: undefined,
		ovr: data.teamOvr?.type === "current" ? t.ovrCurrent : undefined,
		players,
	};
};

// What a player's card says under his line: his contract, his class, his
// draft.
const playerStatus = (p: Player, season: number) => {
	if (p.tid === PLAYER.RETIRED) {
		return "Retired";
	}
	if (p.tid === PLAYER.UNDRAFTED) {
		return `${p.draft.year} draft prospect`;
	}
	if (isSchoolTid(p.tid)) {
		return collegeClassLabel({ collegeYear0: p.school?.year0 }, season);
	}
	if (p.tid === PLAYER.FREE_AGENT) {
		return "Free agent";
	}
	// (His contract as the payroll has it.)
	const contract = p.tid >= 0 ? getCurrentContract(p) : undefined;
	if (contract) {
		const { amount, exp } = contractToSummary(contract);
		return `${helpers.formatCurrency(amount / 1000, "M")} thru ${exp}`;
	}
	return undefined;
};

// His draft in brief: "Drafted 2021 #20", "Drafted 2019 R2 #5", "Undrafted".
const draftBrief = (p: Player, season: number) => {
	if (
		p.tid === PLAYER.UNDRAFTED ||
		isSchoolTid(p.tid) ||
		p.tid === PLAYER.COLLEGE ||
		p.draft.year > season
	) {
		return;
	}
	if (p.draft.round > 0) {
		return `Drafted ${p.draft.year} ${p.draft.round > 1 ? `R${p.draft.round} ` : ""}#${p.draft.pick}`;
	}
	return "Undrafted";
};

// A PLAYER'S PAGE, its top, compact: his page's own loader (getCommon, the
// bio, ratings and stats the page shows) on the side his link opens on, the
// rows its ratings overview and Summary read, and his bio in brief.
const playerPreview = async (
	pid: number,
	side: "pro" | "college" | undefined,
): Promise<LinkPreviewPlayerCard | undefined> => {
	const raw = await idb.merged.players.get(pid);
	if (!raw) {
		return;
	}
	const common = await getCommon(
		pid,
		undefined,
		"player",
		popoverLevel(raw, side),
	);
	if (common.type === "error") {
		return;
	}
	const p: any = common.player;
	const season: number = p.ratings.at(-1)?.season ?? g.get("season");
	const team =
		p.tid >= 0 ? await getTeamInfoBySeason(p.tid, season) : undefined;

	// (Only what the Summary reads: its stats, and for a retired career its
	// best season's.)
	const summaryStats = [
		...new Set([
			...common.statSummary.flatMap((info) => info.stats as string[]),
			bySport({
				baseball: "war",
				basketball: "ws",
				football: "av",
				hockey: "ps",
			}),
		]),
	];
	const pick = (row: Record<string, any>, keys: string[]) => {
		const out: Record<string, any> = {};
		for (const key of keys) {
			if (row[key] !== undefined) {
				out[key] = row[key];
			}
		}
		return out;
	};

	const college =
		p.college &&
		p.college !== "None" &&
		!isSchoolTid(p.tid) &&
		p.tid !== PLAYER.COLLEGE
			? p.college
			: undefined;

	return {
		kind: "player",
		pid,
		season,
		name: p.name,
		jerseyNumber: p.jerseyNumber,
		pos: common.bestPos,
		age: p.age,
		hgt: p.hgt,
		weight: p.weight,
		tid: p.tid,
		abbrev: team?.abbrev ?? p.abbrev,
		imgURL: team?.imgURL,
		imgURLSmall: team?.imgURLSmall,
		colors: team?.colors,
		retired: common.retired,
		ratings: p.ratings,
		draftYear: p.draft?.year,
		proFrom: p.proRatingsFrom,
		stats: (p.stats as any[])
			.filter((row) => !row.playoffs)
			.map((row) => ({
				season: row.season,
				tid: row.tid,
				playoffs: row.playoffs,
				...pick(row, summaryStats),
			})),
		careerStats: pick(p.careerStats, ["gp", ...summaryStats]),
		statSummary: common.statSummary as any,
		bio: [playerStatus(raw, season), draftBrief(raw, season), college].filter(
			(x): x is string => x !== undefined,
		),
		skills: p.ratings.at(-1)?.skills ?? [],
		injury:
			raw.injury.gamesRemaining > 0
				? {
						type: raw.injury.type,
						gamesRemaining:
							(raw.injury as any).daysRemaining ?? raw.injury.gamesRemaining,
					}
				: undefined,
	};
};

// A SEASON'S SUMMARY: its champion and the finals, its top awards.
const seasonPreview = async (
	seasonParam: string | undefined,
	type: string | undefined,
	exact: boolean,
): Promise<LinkPreviewSeasonCard | undefined> => {
	const peeked = await peekView<{ season: number; college: boolean }>(history, {
		season: seasonParam,
		type,
	});
	if (!peeked || peeked.data.invalidSeason) {
		return;
	}
	const { data } = peeked;
	const season: number = data.season;
	// (A season's playoffs still going: not last season's summary.)
	if (exact && seasonParam !== undefined && String(season) !== seasonParam) {
		return;
	}

	let champ: LinkPreviewSeasonCard["champ"];
	let finals: LinkPreviewSeasonCard["finals"];
	if (data.champ) {
		const sa = data.champ.seasonAttrs;
		champ = {
			...(await brandOf(data.champ.tid, season)),
			record: helpers.formatTeamRecord({ ...sa, tid: data.champ.tid }),
		};
		if (!data.college) {
			const series = (await idb.merged.playoffSeries.get(season))?.series;
			const last = series?.at(-1)?.[0];
			if (last?.away) {
				const [us, them] =
					last.home.tid === champ.tid
						? [last.home, last.away]
						: [last.away, last.home];
				finals = {
					opp: (await brandOf(them.tid, season)).abbrev,
					won: us.won,
					lost: them.won,
				};
			}
		}
	}

	// Its first awards (MVP, DPOY, ROY... as the page lists them), and the
	// finals MVP.
	const tile = (award: any): LinkPreviewTile | undefined =>
		award.winner
			? {
					pid: award.winner.pid,
					label: (award.shortName || award.name).trim(),
					name: award.winner.name,
					sub: award.winner.stats?.abbrev,
				}
			: undefined;
	const awards = [
		...data.awards.individualAwards.slice(0, 3),
		...data.awards.individualAwardsPlayoffs.slice(0, 1),
	]
		.map(tile)
		.filter((x): x is LinkPreviewTile => x !== undefined);

	return {
		kind: "season",
		season,
		college: data.college,
		champ,
		finals,
		awards,
	};
};

// A DRAFT CLASS: its picks in order, the first big.
const draftPreview = async (
	seasonParam: string | undefined,
): Promise<LinkPreviewDraftCard | undefined> => {
	const peeked = await peekView<{ season: number }>(draftHistory, {
		season: seasonParam,
	});
	if (!peeked) {
		return;
	}
	const season = peeked.inputs.season;
	const drafted = orderBy(
		(peeked.data.players as any[]).filter((p) => p.draft.round >= 1),
		[(p) => p.draft.round, (p) => p.draft.pick],
	);
	const tiles = await Promise.all(
		drafted.slice(0, 6).map(async (p) => {
			const team = await brandOf(p.draft.tid, season);
			return {
				team,
				tile: {
					pid: p.pid,
					label: `#${p.draft.round > 1 ? `${p.draft.round}-` : ""}${p.draft.pick} ${team.abbrev}`,
					name: `${p.firstName} ${p.lastName}`,
					sub: [
						p.pos,
						p.currentOvr !== null && !g.get("challengeNoRatings")
							? `${p.currentOvr} ovr`
							: undefined,
					]
						.filter(Boolean)
						.join(" · "),
				} satisfies LinkPreviewTile,
			};
		}),
	);
	const first = tiles[0];
	return {
		kind: "draft",
		season,
		first: first ? { ...first.tile, team: first.team } : undefined,
		picks: tiles.slice(1).map((x) => x.tile),
		numPicks: drafted.length,
	};
};

// A TRADE: what each side got.
const tradePreview = async (
	eid: number,
): Promise<LinkPreviewTradeCard | undefined> => {
	const peeked = await peekView(tradeSummary, { eid: String(eid) });
	if (!peeked) {
		return;
	}
	const { data } = peeked;
	const season: number = data.season;
	const assetTile = (asset: any): LinkPreviewTile => {
		if (asset.type === "player" || asset.type === "realizedPick") {
			return {
				pid: asset.pid,
				label:
					asset.type === "realizedPick"
						? `${asset.season} ${helpers.ordinal(asset.round)} round pick${asset.abbrev ? ` (${asset.abbrev})` : ""}`
						: "",
				name: asset.name,
				sub: [
					asset.pos,
					!g.get("challengeNoRatings") ? `${asset.ovr} ovr` : undefined,
					`${asset.age} yo`,
				]
					.filter(Boolean)
					.join(" · "),
			};
		}
		if (asset.type === "deletedPlayer") {
			return { label: "", name: asset.name };
		}
		return {
			label: "",
			name: `${asset.season} ${helpers.ordinal(asset.round)} round pick${asset.abbrev ? ` (${asset.abbrev})` : ""}`,
		};
	};
	const teams = await Promise.all(
		(data.teams as any[]).map(async (t) => ({
			...(await brandOf(t.tid, season)),
			assets: (t.assets as any[]).map(assetTile),
		})),
	);
	return {
		kind: "trade",
		season,
		date: data.date,
		teams: teams as LinkPreviewTradeCard["teams"],
	};
};

// A FRANCHISE'S HISTORY: all time, and its best men by their value there.
const franchisePreview = async (
	team: string,
): Promise<LinkPreviewFranchiseCard | undefined> => {
	const peeked = await peekView<{ tid: number }>(teamHistory, { team });
	if (!peeked) {
		return;
	}
	const { data } = peeked;
	const season = g.get("season");
	const value = (p: any): number =>
		bySport({
			baseball: p.careerStats.war,
			basketball: p.careerStats.ewa,
			football: p.careerStats.av,
			hockey: p.careerStats.ps,
		}) ?? p.careerStats.gp;
	const players = orderBy(data.players as any[], value, "desc")
		.slice(0, 5)
		.map((p): LinkPreviewTile => ({
			pid: p.pid,
			label: p.pos,
			name: p.name ?? `${p.firstName} ${p.lastName}`,
			sub: p.lastYr ? `thru ${p.lastYr}` : undefined,
		}));
	return {
		kind: "franchise",
		team: await brandOf(peeked.inputs.tid, season),
		season,
		won: data.totalWon,
		lost: data.totalLost,
		tied: data.totalTied,
		otl: data.totalOtl,
		numSeasons: data.history.length,
		playoffs: data.playoffAppearances,
		finals: data.finalsAppearances,
		titles: data.championships,
		lastTitle: data.lastChampionship,
		players,
	};
};

// A game on one line, away first, as the schedule pages read it: from a box
// score's row (played) or a schedule row (to come; live: being played).
const scoreLine = async (
	game: {
		gid?: number;
		teams: { tid: number; pts?: number }[];
		overtimes?: number;
		numPeriods?: number;
		live?: boolean;
	},
	season: number,
	played: boolean,
	label?: string,
): Promise<LinkPreviewScore> => {
	const [home, away] = game.teams as [
		{ tid: number; pts?: number },
		{ tid: number; pts?: number },
	];
	const side = async (t: { tid: number; pts?: number }, opp: typeof t) => ({
		...(await brandOf(t.tid, season)),
		...(played ? { pts: t.pts, won: (t.pts ?? 0) > (opp.pts ?? 0) } : {}),
	});
	const overtime =
		played && game.overtimes !== undefined && game.numPeriods !== undefined
			? helpers.overtimeText(game.overtimes, game.numPeriods)
			: "";
	return {
		gid: game.gid,
		teams: [await side(away, home), await side(home, away)],
		overtime: overtime === "" ? undefined : overtime,
		when: !played && game.live ? "Live" : undefined,
		label,
	};
};

const DAY_GAMES = 8;

// A night: the Daily Schedule's own (views/dailySchedule.ts), its games.
const dayPreview = async (
	target: Extract<LinkPreviewTarget, { kind: "day" }>,
): Promise<LinkPreviewDayCard | undefined> => {
	const peeked = await peekView<{ season: number }>(dailySchedule, {
		season: target.season,
		day: target.day,
		cid: target.cid,
		type: target.type,
	});
	if (!peeked || peeked.data.day === undefined) {
		return;
	}
	const { data } = peeked;
	const season: number = data.season;
	const completed = data.completed as Game[];
	const upcoming = data.upcoming as {
		gid: number;
		teams: { tid: number }[];
		live?: boolean;
	}[];
	// Games being played first, then the scores, then the games to come.
	const live = upcoming.filter((game) => game.live);
	const toCome = upcoming.filter((game) => !game.live);
	const rows = [
		...live.map((game) => ({ game, played: false })),
		...completed.map((game) => ({ game, played: true })),
		...toCome.map((game) => ({ game, played: false })),
	].slice(0, DAY_GAMES);
	const games: LinkPreviewScore[] = [];
	for (const { game, played } of rows) {
		games.push(await scoreLine(game, season, played));
	}
	const night = (data.nights as { day: number; playoffs: boolean }[]).find(
		(night) => night.day === data.day,
	);
	return {
		kind: "day",
		season,
		day: data.day,
		date: data.date,
		playoffs: !!night?.playoffs,
		games,
		numGames: completed.length + upcoming.length,
	};
};

// A playoff series: its page's own (views/playoffSeries.ts), summed up.
const seriesPreview = async (
	target: Extract<LinkPreviewTarget, { kind: "series" }>,
): Promise<LinkPreviewSeriesCard | undefined> => {
	const peeked = await peekView(playoffSeries, {
		season: target.season,
		team: target.team,
		opp: target.opp,
	});
	if (!peeked) {
		return;
	}
	const { data } = peeked;
	const season: number = data.season;
	const teams = (await Promise.all(
		(data.teams as any[]).map(async (t) => ({
			...(await brandOf(t.tid, season)),
			seed: t.seed,
			won: t.won,
			record:
				t.record && t.record.won !== undefined
					? helpers.formatRecord(t.record)
					: undefined,
		})),
	)) as LinkPreviewSeriesCard["teams"];
	const games: LinkPreviewScore[] = [];
	for (const game of data.playedGames as (Game & { gameNum: number })[]) {
		games.push(await scoreLine(game, season, true, `G${game.gameNum}`));
	}
	for (const game of data.upcoming as {
		gameNum: number;
		hostTid: number;
		ifNecessary: boolean;
	}[]) {
		const visitor = teams.find((t) => t.tid !== game.hostTid)!;
		const line = await scoreLine(
			{ teams: [{ tid: game.hostTid }, { tid: visitor.tid }] },
			season,
			false,
			`G${game.gameNum}`,
		);
		line.when = game.ifNecessary ? "If needed" : undefined;
		games.push(line);
	}
	const players = teams.map((t) =>
		orderBy(
			(data.players as any[]).filter((p) => p.tid === t.tid && p.gp > 0),
			(p) => p.pts / p.gp,
			"desc",
		)
			.slice(0, 2)
			.map((p): LinkPreviewPlayer => ({
				pid: p.pid,
				name: p.name,
				pos: p.pos,
				pts: p.pts / p.gp,
				trb: (p.orb + p.drb) / p.gp,
				ast: p.ast / p.gp,
			})),
	) as LinkPreviewSeriesCard["players"];
	return {
		kind: "series",
		season,
		label: data.label,
		numGamesToWin: data.numGamesToWin,
		teams,
		games,
		players,
	};
};

const RIVALRY_GAMES = 3;

// Two teams all time: the Rivalry page's own (views/rivalry.ts), summed up.
const rivalryPreview = async (
	target: Extract<LinkPreviewTarget, { kind: "rivalry" }>,
): Promise<LinkPreviewRivalryCard | undefined> => {
	const peeked = await peekView<{ tid: number; opp: number }>(rivalry, {
		team: target.team,
		opp: target.opp,
	});
	if (!peeked) {
		return;
	}
	const { data, inputs } = peeked;
	const season = g.get("season");
	let won = 0;
	let lost = 0;
	let tied = 0;
	for (const row of data.seasons as {
		won: number;
		lost: number;
		tied: number;
	}[]) {
		won += row.won;
		lost += row.lost;
		tied += row.tied;
	}
	const meetings = data.meetings as { winnerTid: number | undefined }[];
	const seriesWon = (tid: number) =>
		meetings.filter((meeting) => meeting.winnerTid === tid).length;
	const teams = [
		{
			...(await brandOf(inputs.tid, season)),
			won,
			seriesWon: seriesWon(inputs.tid),
		},
		{
			...(await brandOf(inputs.opp, season)),
			won: lost,
			seriesWon: seriesWon(inputs.opp),
		},
	] as LinkPreviewRivalryCard["teams"];
	const games: LinkPreviewScore[] = [];
	for (const game of (
		data.recent as {
			gid: number;
			season: number;
			playoffs: boolean;
			overtimes: number;
			numPeriods: number;
			teams: { tid: number; pts: number }[];
		}[]
	).slice(0, RIVALRY_GAMES)) {
		const line = await scoreLine(game, game.season, true, String(game.season));
		if (game.playoffs) {
			line.when = line.overtime ? `${line.overtime}, playoffs` : "Playoffs";
		}
		games.push(line);
	}
	return {
		kind: "rivalry",
		season,
		college: !!data.college,
		teams,
		tied,
		numSeries: meetings.length,
		games,
	};
};

const STANDINGS_TEAMS = 8;

// A season's standings: the Standings page's own (views/standings.ts), the
// top of each conference (or the league, with no conferences in play).
const standingsPreview = async (
	target: Extract<LinkPreviewTarget, { kind: "standings" }>,
): Promise<LinkPreviewStandingsCard | undefined> => {
	const peeked = await peekView<{ season: number; conf?: number }>(standings, {
		season: target.season,
		type: target.type,
		conf: target.conf,
	});
	if (!peeked) {
		return;
	}
	const { data, inputs } = peeked;
	const season: number = data.season;
	const byConf = data.type !== "league" && data.playoffsByConf !== false;
	const groups = byConf ? data.rankingGroups.conf : data.rankingGroups.league;
	const names: string[] = byConf
		? (data.confs as { name: string }[]).map((conf) => conf.name)
		: ["League"];
	const out: LinkPreviewStandingsCard["groups"] = [];
	for (const [i, group] of (groups as any[][]).entries()) {
		if (inputs.conf !== undefined && data.confs[i]?.cid !== inputs.conf) {
			continue;
		}
		const teams = [];
		for (const t of group.slice(0, STANDINGS_TEAMS)) {
			const brand: LinkPreviewBrand = await brandOf(t.tid, season);
			const gb = byConf ? t.gb.conf : t.gb.league;
			teams.push({
				...brand,
				rank: byConf ? t.rank.conf : t.rank.league,
				record: helpers.formatRecord(t.seasonAttrs),
				gb: gb === undefined || gb === 0 ? undefined : String(gb),
			});
		}
		out.push({ name: names[i] ?? "", teams, numTeams: group.length });
	}
	if (out.length === 0) {
		return;
	}
	return { kind: "standings", season, groups: out.slice(0, 2) };
};

export const linkPreview = async (
	target: LinkPreviewTarget,
): Promise<LinkPreview | undefined> => {
	try {
		if (target.kind === "game") {
			return await gamePreview(target.gid);
		}
		if (target.kind === "team") {
			return await teamPreview(target.team, target.season);
		}
		if (target.kind === "player") {
			return await playerPreview(target.pid, target.level);
		}
		if (target.kind === "season") {
			return await seasonPreview(target.season, target.type, !!target.exact);
		}
		if (target.kind === "draft") {
			return await draftPreview(target.season);
		}
		if (target.kind === "trade") {
			return await tradePreview(target.eid);
		}
		if (target.kind === "franchise") {
			return await franchisePreview(target.team);
		}
		if (target.kind === "day") {
			return await dayPreview(target);
		}
		if (target.kind === "series") {
			return await seriesPreview(target);
		}
		if (target.kind === "rivalry") {
			return await rivalryPreview(target);
		}
		if (target.kind === "standings") {
			return await standingsPreview(target);
		}
	} catch (error) {
		// (A quick look is never worth an error: the link still opens.)
		console.error("Link preview failed", error);
	}
	return undefined;
};
