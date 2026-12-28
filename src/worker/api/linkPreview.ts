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
import { knownFor } from "../util/knownFor.ts";
import { popoverLevel } from "./ratingsStatsPopoverInfo.ts";
import { collegeLine } from "../util/proCollege.ts";
import { getCommon } from "../views/player.ts";
import { PLAYER } from "../../common/constants.ts";
import { collegeClassLabel, isSchoolTid } from "../../common/college.ts";
import { season as seasonCore } from "../core/index.ts";
import { getGamesToTip } from "../core/game/clockDay.ts";
import { getAutoPlayPreview } from "../core/sync/autoPlayDays.ts";
import { isLiveGameUp, liveBoxAt } from "../core/sync/connect.ts";
import { getLiveGate, liveScheduleRow } from "../util/liveGameGate.ts";
import { makeAbbrevsUnique, setTeamInfo } from "../views/gameLog.ts";
import { getUpcoming } from "../views/schedule.ts";
import { seasonMeetings } from "../views/seasonMeetings.ts";
import { rosterOf } from "../util/rosterOf.ts";
import { lineupSlotOrder } from "../../common/lineupSlots.ts";
import { player, team } from "../core/index.ts";
import type { SeriesTeamTotals } from "../views/playoffSeries.ts";
import { collegeScheduleShown } from "../core/collegeLevel/proDays.ts";
import { isCollegeGid } from "../../common/college.ts";
import { isAllStarTid } from "../../common/specialGames.ts";
import { orderBy } from "../../common/utils.ts";
import { bySport } from "../../common/sportFunctions.ts";
import { GAME_BOX_ROWS } from "../../common/linkPreview.ts";
import type {
	LinkPreview,
	LinkPreviewAutoPlayCard,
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
	LinkPreviewTradeCard,
} from "../../common/linkPreview.ts";
import type { Game, LiveBox, NationalTag, Player } from "../../common/types.ts";
import { getCurrentContract } from "../../common/contracts.ts";
import { contractToSummary } from "../core/contract/index.ts";

// WHAT A LINK'S QUICK LOOK SHOWS (see ui/util/linkPreview.ts), worked out
// by the same code as the page it opens: a game's box score, or before
// tip-off its schedule row as the schedule pages have it (getUpcoming); a
// team's (or a school's) page, run as it runs when opened (views/roster.ts);
// a player's, as the ratings/stats popover has him.

// A played game's side, as its box score has it: the rows of its best by Game
// Score (the box score's first column), and its totals - all but the players.
const boxOf = (t: any) => {
	if (__SPORT !== "basketball") {
		return {};
	}
	const { players } = t;
	return {
		box: orderBy(
			(players as any[]).filter((p) => p.min > 0),
			(p) => helpers.gameScore(p),
			"desc",
		)
			.slice(0, GAME_BOX_ROWS)
			.map(({ pid, name, pos, injury, skills, jerseyNumber, ...stats }) => ({
				pid,
				name,
				pos,
				...stats,
			})),
		// (What the Four Factors read.)
		totals: Object.fromEntries(
			["fg", "fga", "tp", "tpa", "ft", "fta", "orb", "drb", "tov"].map(
				(stat) => [stat, t[stat]],
			),
		),
	};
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
			players: [],
			...boxOf(t),
		})) as [LinkPreviewTeam, LinkPreviewTeam],
		spread: game.spread,
	};
};

// Each side's starting five going in: its healthy men in its lineup's order
// (rosterOrder, as the game sim takes them), shown 1 to 5 (lineupSlotOrder),
// with their ratings and averages.
const startersOf = async (tid: number): Promise<LinkPreviewPlayer[]> => {
	if (__SPORT !== "basketball" || tid < 0) {
		return [];
	}
	const roster = orderBy(
		(await rosterOf(tid)).filter((p) => p.injury.gamesRemaining === 0),
		(p) => p.rosterOrder,
	).slice(0, g.get("numPlayersOnCourt"));
	const players = await player.formatAll(roster, {
		attrs: ["pid", "name", "injury"],
		ratings: ["ovr", "pos"],
		season: g.get("season"),
		stats: ["pts", "trb", "ast", "per"],
		showNoStats: true,
		showRookies: true,
		tid,
		fuzz: true,
		level: isSchoolTid(tid) ? "college" : "pro",
	});
	return lineupSlotOrder(
		players.map((p: any): LinkPreviewPlayer => ({
			pid: p.pid,
			name: p.name,
			pos: p.ratings.pos,
			ovr: p.ratings.ovr,
			pts: p.stats.pts ?? 0,
			trb: p.stats.trb ?? 0,
			ast: p.stats.ast ?? 0,
			per: p.stats.per ?? 0,
		})),
		(p) => p.pos,
	);
};

// An upcoming game's two teams' seasons, per game, and their regular season
// against each other: the Playoff Series page's Team stats and Regular
// season, for these two (home first).
const MATCHUP_STATS = [
	"gp",
	"pts",
	"fg",
	"fga",
	"tp",
	"tpa",
	"ft",
	"fta",
	"orb",
	"drb",
	"ast",
	"tov",
	"stl",
	"blk",
] as const;

const matchupOf = async (
	season: number,
	homeTid: number,
	awayTid: number,
): Promise<LinkPreviewGame["matchup"]> => {
	if (__SPORT !== "basketball") {
		return undefined;
	}
	const totals = await Promise.all(
		[homeTid, awayTid].map(async (tid) => {
			const [t] = await team.getFormattedAll({
				attrs: ["tid"],
				stats: [...MATCHUP_STATS],
				season,
				tid,
				statType: "totals",
			});
			const stats = t?.stats as Record<string, number> | undefined;
			return stats && (stats.gp ?? 0) > 0
				? ({ tid, ...stats } as unknown as SeriesTeamTotals)
				: undefined;
		}),
	);
	const gate = await getLiveGate();
	return {
		totals,
		...(await seasonMeetings(season, homeTid, awayTid, gate.hidden)),
	};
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
		national?: NationalTag;
		teams: [any, any];
	},
	status: "live" | "upcoming",
	// (Under way: its box score in place of the men and seasons going in.)
	liveBox?: LiveBox,
): Promise<LinkPreviewGame> => {
	const players = liveBox
		? []
		: await Promise.all(
				row.teams.map((t: { tid: number }) => startersOf(t.tid)),
			);
	const matchup = liveBox
		? undefined
		: await matchupOf(row.season, row.teams[0].tid, row.teams[1].tid);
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
			players: players[i] ?? [],
		})) as [LinkPreviewTeam, LinkPreviewTeam],
		spread: row.spread,
		total: row.total,
		national: row.national,
		liveBox,
		matchup,
	};
};

const gamePreview = async (
	gid: number,
): Promise<LinkPreviewGame | undefined> => {
	// Being played live in the room: as it stood at tip-off, with its box
	// score as of the score in the header.
	const gate = await getLiveGate();
	if (gate.hidden.has(gid) || isLiveGameUp(gid)) {
		const live = gate.games.get(gid) ?? (await idb.merged.games.get(gid));
		return live
			? upcomingGame(liveScheduleRow(live), "live", liveBoxAt({ gid }))
			: undefined;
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
		numTeams: moreInfo?.numTeams,
		mov:
			gp > 0 && t.stats.pts !== undefined
				? t.stats.pts - t.stats.oppPts
				: undefined,
		avgAge: t.seasonAttrs.avgAge,
		ovr: data.teamOvr?.type === "current" ? t.ovr : undefined,
		ovrCurrent: data.teamOvr?.type === "current" ? t.ovrCurrent : undefined,
		payroll: data.payroll,
		players: data.players,
		stats: data.stats,
		numPlayersOnCourt: data.numPlayersOnCourt,
	};
};

// What a player's card says under his line: his contract or where he is.
// (A school player's class is identity, up on his band's top line.)
const playerStatus = (p: Player, season: number) => {
	if (p.tid === PLAYER.RETIRED) {
		return "Retired";
	}
	if (p.tid === PLAYER.UNDRAFTED) {
		return `${p.draft.year} draft prospect`;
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

// His draft in brief: "Drafted 2021 R1 P20", "Drafted 2019 R2 P5", "Undrafted".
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
		return `Drafted ${p.draft.year} ${helpers.draftSlot(p.draft.round, p.draft.pick)}`;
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

	const line = collegeLine(p);
	const college =
		line !== "" &&
		line !== "None" &&
		!isSchoolTid(p.tid) &&
		p.tid !== PLAYER.COLLEGE
			? line
			: undefined;

	// (Retired: his face in the team he is known for, not his last.)
	const level = popoverLevel(raw, side);
	const known = common.retired ? knownFor(raw, level) : undefined;

	return {
		kind: "player",
		pid,
		season: known?.season ?? season,
		name: p.name,
		jerseyNumber: p.jerseyNumber,
		pos: common.bestPos,
		classYear: isSchoolTid(raw.tid)
			? collegeClassLabel({ collegeYear0: raw.school?.year0 }, season) ||
				undefined
			: undefined,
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
		revealed: p.revealedThrough,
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

	return {
		kind: "season",
		season,
		college: data.college,
		champ,
		finals,
		summary: { awards: data.awards, champ: data.champ, confs: data.confs },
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
	const firstPick = drafted[0];
	const first = firstPick
		? {
				team: await brandOf(firstPick.draft.tid, season),
				pid: firstPick.pid,
				label: helpers.draftSlot(firstPick.draft.round, firstPick.draft.pick),
				name: `${firstPick.firstName} ${firstPick.lastName}`,
				sub: [
					firstPick.pos,
					firstPick.currentOvr !== null && !g.get("challengeNoRatings")
						? `${firstPick.currentOvr} ovr`
						: undefined,
				]
					.filter(Boolean)
					.join(" · "),
			}
		: undefined;
	if (first) {
		first.label += ` ${first.team.abbrev}`;
	}
	const { data } = peeked;
	return {
		kind: "draft",
		season,
		first,
		numPicks: drafted.length,
		players: data.players,
		stats: data.stats,
		summaryStat: data.summaryStat,
		teamsByTid: data.teamsByTid,
	};
};

// A TRADE: its page's two sides, each with its team's colors.
const tradePreview = async (
	eid: number,
): Promise<LinkPreviewTradeCard | undefined> => {
	const peeked = await peekView(tradeSummary, { eid: String(eid) });
	if (!peeked) {
		return;
	}
	const { data } = peeked;
	const season: number = data.season;
	const teams = await Promise.all(
		(data.teams as any[]).map(async (t) => ({
			...t,
			...(await brandOf(t.tid, season)),
		})),
	);
	return {
		kind: "trade",
		season,
		phase: data.phase,
		date: data.date,
		stat: data.stat,
		teams: teams as LinkPreviewTradeCard["teams"],
	};
};

// A FRANCHISE'S HISTORY: the top of its page.
const FRANCHISE_SEASONS = 8;
const FRANCHISE_PLAYERS = 5;
const franchisePreview = async (
	team: string,
): Promise<LinkPreviewFranchiseCard | undefined> => {
	const peeked = await peekView<{ tid: number }>(teamHistory, { team });
	if (!peeked) {
		return;
	}
	const { data } = peeked;
	const season = g.get("season");
	return {
		kind: "franchise",
		team: await brandOf(peeked.inputs.tid, season),
		season,
		page: {
			bestRecord: data.bestRecord,
			championships: data.championships,
			finalsAppearances: data.finalsAppearances,
			playoffAppearances: data.playoffAppearances,
			totalLost: data.totalLost,
			totalOtl: data.totalOtl,
			totalTied: data.totalTied,
			totalWinp: data.totalWinp,
			totalWon: data.totalWon,
			worstRecord: data.worstRecord,
			school: data.school,
			numSeasons: data.history.length,
			history: data.history.slice(0, FRANCHISE_SEASONS),
			// (As its Players table first sorts them: by its first stat.)
			players: orderBy(
				data.players as any[],
				(p) => p.careerStats[data.stats[0]] ?? 0,
				"desc",
			).slice(0, FRANCHISE_PLAYERS),
			stats: data.stats,
			tid: data.tid,
		},
	};
};

// A game on one line, away first, as the schedule pages read it: from a box
// score's row (played) or a schedule row (to come; live: being played).
type ScoreSide = {
	tid: number;
	pts?: number;
	won?: number;
	lost?: number;
	tied?: number;
	otl?: number;
	playoffs?: { won: number };
};

const scoreLine = async (
	game: {
		gid?: number;
		teams: ScoreSide[];
		overtimes?: number;
		numPeriods?: number;
		live?: boolean;
	},
	season: number,
	played: boolean,
	label?: string,
): Promise<LinkPreviewScore> => {
	const [home, away] = game.teams as [ScoreSide, ScoreSide];
	// (Its record as the game has it - none in a playoff series, whose games
	// say where it stands.)
	const record = (t: ScoreSide) =>
		t.won !== undefined && t.lost !== undefined && !t.playoffs
			? helpers.formatRecord({ ...t, won: t.won, lost: t.lost })
			: undefined;
	const side = async (t: ScoreSide, opp: ScoreSide) => ({
		...(await brandOf(t.tid, season)),
		...(played ? { pts: t.pts, won: (t.pts ?? 0) > (opp.pts ?? 0) } : {}),
		record: label === undefined ? record(t) : undefined,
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

// (Every game of a pro night; a college night's first this many.)
const DAY_GAMES = 20;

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
		performers: data.hub.performers,
		...(data.college
			? { schools: data.schools, userSchoolTid: data.userSchoolTid }
			: {}),
	};
};

// Auto play: the days its schedule has to play, as its page asks for them,
// and the games of the first still to tip. (No records: last night's games can
// still be live, their results not out yet.)
const autoPlayPreview = async (): Promise<LinkPreviewAutoPlayCard> => {
	const preview = await getAutoPlayPreview();
	const games: LinkPreviewAutoPlayCard["games"] = [];
	for (const { gid, homeTid, awayTid, tip, atTip } of await getGamesToTip(
		preview.upcomingDays[0],
	)) {
		games.push({
			...(await scoreLine(
				{ gid, teams: [{ tid: homeTid }, { tid: awayTid }] },
				preview.season,
				false,
			)),
			tip,
			atTip,
		});
	}
	return { kind: "autoPlay", preview, games };
};

// A playoff series: its page's own (views/playoffSeries.ts), summed up.
type SeriesPage = LinkPreviewSeriesCard["page"];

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
	return {
		kind: "series",
		season,
		label: data.label,
		numGamesToWin: data.numGamesToWin,
		teams,
		games,
		page: {
			players: (data.players as SeriesPage["players"]).filter((p) => p.gp > 0),
			teams: data.teams,
			totals: data.totals,
		},
	};
};

const RIVALRY_GAMES = 5;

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
	return {
		kind: "rivalry",
		season,
		college: !!data.college,
		teams,
		tied,
		numSeries: meetings.length,
		page: {
			college: data.college,
			meetings: data.meetings,
			recent: data.recent.slice(0, RIVALRY_GAMES),
			seasons: data.seasons,
			teams: data.teams,
		},
	};
};

// A SEASON'S STANDINGS: each conference's whole table (or the league's), as
// the page ranks it.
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
	const byConf = data.type !== "league" && data.playoffsByConf !== false;
	const groups = byConf ? data.rankingGroups.conf : data.rankingGroups.league;
	const names: string[] = byConf
		? (data.confs as { name: string }[]).map((conf) => conf.name)
		: ["League"];
	const out: LinkPreviewStandingsCard["groups"] = [];
	for (const [i, teams] of (groups as any[][]).entries()) {
		if (inputs.conf !== undefined && data.confs[i]?.cid !== inputs.conf) {
			continue;
		}
		out.push({ name: names[i] ?? "", teams });
	}
	if (out.length === 0) {
		return;
	}
	return {
		kind: "standings",
		season: data.season,
		groups: out.slice(0, 2),
		page: {
			maxPlayoffSeed: data.maxPlayoffSeed,
			maxPlayoffSeedNoPlayIn: data.maxPlayoffSeedNoPlayIn,
			otl: data.otl,
			playoffsByConf: byConf ? data.playoffsByConf : false,
			pointsFormula: data.pointsFormula,
			ties: data.ties,
			type: data.type,
			usePts: data.usePts,
		},
	};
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
		if (target.kind === "autoPlay") {
			return await autoPlayPreview();
		}
	} catch (error) {
		// (A quick look is never worth an error: the link still opens.)
		console.error("Link preview failed", error);
	}
	return undefined;
};
