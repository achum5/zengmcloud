import { schoolPollsShown } from "../core/collegeLevel/ranks.ts";
import { getLiveShown } from "../util/liveGameShown.ts";
import { idb } from "../db/index.ts";
import { g, helpers } from "../util/index.ts";
import { PHASE } from "../../common/constants.ts";
import { isSchoolTid, schoolTid, sidOfTid } from "../../common/college.ts";
import type { Player } from "../../common/types.ts";
import { rosterOf } from "../util/rosterOf.ts";
import { userSidOf } from "../core/collegeLevel/userSidHistory.ts";
import { getSchoolSeasons } from "../core/collegeLevel/read.ts";
import {
	schoolRoundsWonPage,
	schoolRoundsWonText,
} from "../util/schoolRoundsWon.ts";
import { player, season, team } from "../core/index.ts";
import { orderBy } from "../../common/utils.ts";
import { getHistoryTeam } from "./teamHistory.ts";
import { getPlayoffsByConfBySeason } from "./frivolitiesTeamSeasons.ts";
import { defineView } from "../util/defineView.ts";
import { getTeamOvrOverride } from "../util/delayedTeamOvrs.ts";
import type { RouteParams } from "../../ui/router/types.ts";
import { collegeLevelOn } from "../core/collegeLevel/season.ts";
import { collegeLevelPlayers } from "../core/collegeLevel/players.ts";
import { collegeCarouselState } from "../util/collegeCarouselState.ts";
import {
	bottomSchools,
	coachMoveError,
	firstPick,
	lastCoachedSid,
	MAX_APPLICATIONS,
} from "../core/collegeLevel/carousel.ts";
import {
	expectations,
	goalsAt,
	nilBudgetOf,
} from "../core/collegeLevel/athleticDirector.ts";

export const getTeamOvr = async (tid: number) => {
	const playersAll = await idb.cache.players.indexGetAll("playersByTid", tid);
	const players = await player.formatAll(playersAll, {
		attrs: ["injury", "value"],
		ratings: ["ovr", "ovrs", "pos"],
		season: g.get("season"),
		fuzz: true,
		// Feeds team.ovr, never a screen.
		coarsenRatings: false,
	});
	return team.ovr(players);
};

// The recruits each school has signed for next season (where a team shows
// its draft picks), by tid.
const signedRecruits = async () => {
	const season = g.get("season");
	const bySchool = new Map<number, Player[]>();
	for (const p of await collegeLevelPlayers()) {
		if (p.school && p.school.exit === undefined && p.school.year0 > season) {
			const tid = schoolTid(p.school.sid);
			bySchool.set(tid, [...(bySchool.get(tid) ?? []), p]);
		}
	}
	return (tid: number) =>
		orderBy(
			(bySchool.get(tid) ?? []).map((p) => ({
				pid: p.pid,
				name: `${p.firstName} ${p.lastName}`,
				pos: p.ratings.at(-1)?.pos ?? "",
				stars: p.school?.stars ?? p.collegeStars ?? 0,
				transfer: (p.school?.from?.length ?? 0) > 0,
			})),
			["stars", "name"],
			["desc", "asc"],
		);
};

const addHistoryAndPicksAndPlayers = async <T extends { tid: number }>(
	teams: T[],
	// The college level's school picker: schools' seasons are pro rows, the
	// schools coached from this device the user's, signed recruits where
	// draft picks go.
	college = false,
) => {
	const teamsAugmented = [];

	const playoffsByConfBySeason = await getPlayoffsByConfBySeason();
	const recruitsOf = college ? await signedRecruits() : undefined;
	// (A game still being played live isn't in a record yet.)
	const liveShown = await getLiveShown();
	for (const t of teams) {
		const teamSeasons = (
			await idb.merged.teamSeasons.getAll({ tid: t.tid })
		).map((ts) => (liveShown ? liveShown.teamSeason(ts) : ts));

		const historyTotal = getHistoryTeam(teamSeasons, playoffsByConfBySeason);
		const historyUser = getHistoryTeam(
			teamSeasons.filter((teamSeason) =>
				isSchoolTid(teamSeason.tid)
					? userSidOf(teamSeason.season) === sidOfTid(teamSeason.tid)
					: g.get("userTid", teamSeason.season) === teamSeason.tid,
			),
			playoffsByConfBySeason,
		);

		const draftPicksRaw = college
			? []
			: await idb.merged.draftPicks.getAll({ tid: t.tid });

		const draftPicks = await Promise.all(
			draftPicksRaw.map(async (dp) => {
				return {
					...dp,
					desc: await helpers.pickDesc(dp),
				};
			}),
		);

		// (A school's: its players this season.)
		const playersRaw = await rosterOf(t.tid);
		const players = orderBy(
			await player.formatAll(playersRaw, {
				attrs: ["pid", "firstName", "lastName", "age", "watch", "value"],
				ratings: ["ovr", "pot", "pos", "skills"],
				season: g.get("season"),
				fuzz: true,
			}),
			"value",
			"desc",
		).slice(0, 5);

		teamsAugmented.push({
			...t,
			total: {
				won: historyTotal.totalWon,
				lost: historyTotal.totalLost,
				tied: historyTotal.totalTied,
				otl: historyTotal.totalOtl,
				winp: historyTotal.totalWinp,
				finalsAppearances: historyTotal.finalsAppearances,
				championships: historyTotal.championships,
				lastChampionship: historyTotal.lastChampionship,
			},
			user: {
				won: historyUser.totalWon,
				lost: historyUser.totalLost,
				tied: historyUser.totalTied,
				otl: historyUser.totalOtl,
				winp: historyUser.totalWinp,
				finalsAppearances: historyUser.finalsAppearances,
				championships: historyUser.championships,
				lastChampionship: historyUser.lastChampionship,
			},
			draftPicks,
			recruits: recruitsOf ? recruitsOf(t.tid) : [],
			players,
		});
	}

	return teamsAugmented;
};

// The coaching carousel's jobs: the schools that would hire him today, and the
// ones he can apply for, as he'd want to know them.
const jobRows = async (
	teams: {
		tid: number;
		cid: number;
		region: string;
		name: string;
		abbrev: string;
		imgURL?: string;
		imgURLSmall?: string;
		prestige: number;
		prestigeRank: number;
		roundsWonText: string;
		seasonAttrs: { won: number; lost: number; winp: number };
	}[],
) => {
	const carousel = g.get("collegeCarousel")!;
	const expected = await expectations(g.get("season") + 1);
	const interest = new Map(
		(carousel.openings ?? []).map((row) => [row.sid, row.interest]),
	);
	const conf = new Map(
		(g.get("collegeConfs") ?? []).map((conf) => [conf.cid, conf.abbrev]),
	);
	const rows = [];
	for (const t of teams) {
		const sid = sidOfTid(t.tid);
		const offer = carousel.offers.includes(sid);
		if (!offer && !interest.has(sid)) {
			continue;
		}
		const s = await idb.cache.schools.get(sid);
		rows.push({
			sid,
			tid: t.tid,
			region: t.region,
			name: t.name,
			abbrev: t.abbrev,
			imgURL: t.imgURLSmall ?? t.imgURL,
			conf: conf.get(t.cid) ?? "",
			prestige: t.prestige,
			prestigeRank: t.prestigeRank,
			won: t.seasonAttrs.won,
			lost: t.seasonAttrs.lost,
			winp: t.seasonAttrs.winp,
			roundsWonText: t.roundsWonText,
			nilBudget: s ? nilBudgetOf(s) : 0,
			goal: goalsAt(expected, t.prestige).wins,
			offer,
			interest: interest.get(sid),
			applied: !!carousel.applied?.includes(sid),
		});
	}
	return {
		rows: orderBy(rows, "prestige", "desc"),
		numApplied: carousel.applied?.length ?? 0,
		maxApplications: MAX_APPLICATIONS,
	};
};

// The college level's school picker: every school no one in the league
// coaches, as the pro page shows teams - this season's record and
// tournament run, its Top 25 rank, prestige (a school's standing, where a
// team has its population), its history and top players, and the recruits
// it has signed where a team's draft picks go. No team ratings (schools'
// are on their own scale) and no rules on when a coach may switch.
const newSchool = async <
	T extends {
		tid: number;
		region: string;
		name: string;
		abbrev: string;
		cid: number;
		imgURL?: string;
		imgURLSmall?: string;
		prestige?: number;
		seasonAttrs: {
			lost: number;
			playoffRoundsWon: number;
			winp: number;
			won: number;
		};
	},
>(
	teamsAll: T[],
	userTid: number | undefined,
	coached: Set<number>,
) => {
	const liveShown = await getLiveShown();
	const schoolSeasons = new Map(
		(await getSchoolSeasons(g.get("season"))).map((ss) => [
			ss.tid,
			liveShown ? liveShown.teamSeason(ss) : ss,
		]),
	);
	const prestigeRank = new Map(
		orderBy(teamsAll, (t) => t.prestige ?? 0, "desc").map((t, i) => [
			t.tid,
			i + 1,
		]),
	);
	// Every school, to follow or to coach (Alex 12-08: Coach and Follow
	// switched here any time): a coach with a school coaches another only on
	// an offer (the coaching carousel, collegeLevel/carousel.ts) or in God
	// Mode, one with none only the worst few (carousel.ts coachMoveError).
	const carousel = collegeCarouselState();
	// Coaching no school: every school, to follow (or coach, where no one
	// does), like a spectator's Switch Team (Alex 12-06).
	const follow = userTid === undefined;
	const list = orderBy(teamsAll, ["region", "name", "tid"]);
	// The schools Coach takes: no one else's, and as the carousel allows.
	const coachTids: number[] = [];
	const bottom = await bottomSchools();
	for (const t of list) {
		if (
			t.tid !== userTid &&
			!coached.has(t.tid) &&
			(await coachMoveError(sidOfTid(t.tid), bottom)) === undefined
		) {
			coachTids.push(t.tid);
		}
	}
	// With no school and no God Mode, the few that would hire him (BBGM's 5
	// worst), listed first.
	const hiring = userTid === undefined && !g.get("godMode") && !firstPick();
	const teams = list.map((t) => {
		const ss = schoolSeasons.get(t.tid);
		return {
			...t,
			ovr: 0,
			ovrDelayed: undefined as number | undefined,
			prestige: Math.round(t.prestige ?? 0),
			prestigeRank: prestigeRank.get(t.tid)!,
			rank: ss?.rank,
			roundsWonText: ss ? schoolRoundsWonText(ss) : "",
			roundsWonPage: ss ? schoolRoundsWonPage(ss) : undefined,
		};
	});

	// (The school followed now, else the top-ranked one.)
	const followSid = g.get("followSid");
	const topSid = schoolPollsShown(liveShown)?.weeks.at(-1)?.sids[0];
	const followTid = !follow
		? userTid
		: followSid !== undefined && g.get("schoolInfoCache")[followSid]
			? schoolTid(followSid)
			: topSid !== undefined
				? schoolTid(topSid)
				: orderBy(teamsAll, (t) => t.prestige ?? 0, "desc")[0]?.tid;

	return {
		college: true as const,
		carousel,
		jobs: carousel === undefined ? undefined : await jobRows(teams),
		follow,
		followTid,
		followed: follow && followSid !== undefined,
		// (Schools someone else coaches: followed only.)
		coachedTids: [...coached].filter((tid) => tid !== userTid),
		coachTids,
		hiringTids: hiring ? coachTids : [],
		// Coaching no school after coaching one: his to go back to.
		lastCoachedTid: (() => {
			const sid = lastCoachedSid();
			return sid === undefined ? undefined : schoolTid(sid);
		})(),
		confs: (g.get("collegeConfs") ?? []).map((conf) => ({
			cid: conf.cid,
			name: conf.name,
		})),
		disabled: false,
		expansion: false,
		numActiveTeams: teamsAll.length,
		otherTeamsWantToHire: false,
		schoolUserTid: userTid,
		teamOvr: { type: "hidden" as const },
		teams: await addHistoryAndPicksAndPlayers(teams, true),
	};
};

export default defineView({
	id: "newTeam",
	// "college": a pro league's college level's school picker.
	processInputs: (params: RouteParams<"newTeam">) => ({
		college: params.type === "college",
	}),
	load: async ({ inputs, updateEvents }) => {
		// A pro league's college level's school picker: the schools as the
		// teams (schools read as teams). (365 of them: read again only when
		// something changes the picture.)
		const college = inputs.college && collegeLevelOn();
		if (
			college &&
			!updateEvents.has("firstRun") &&
			!updateEvents.has("gameAttributes") &&
			!updateEvents.has("newPhase")
		) {
			return;
		}
		// The school this device's user coaches, and every school someone in
		// the league coaches (none of them on offer).
		const userSid = g.get("userSid");
		const userTid = college
			? userSid === undefined
				? undefined
				: schoolTid(userSid)
			: g.get("userTid");
		const coached = new Set(
			(g.get("collegeUserSids") ?? []).map((sid) => schoolTid(sid)),
		);

		// When switching teams, the "leagues" update event is sent out, so we want to ignore that because otherwise the UI flickers before redirecting
		if (!updateEvents.has("leagues")) {
			const rawTeams = await team.getFormattedAll({
				liveShown: await getLiveShown(),
				attrs: [
					"tid",
					"region",
					"name",
					"pop",
					"imgURL",
					"imgURLSmall",
					"cid",
					"abbrev",
					"prestige",
				],
				seasonAttrs: [
					"winp",
					"won",
					"lost",
					"tied",
					"otl",
					"season",
					"playoffRoundsWon",
					"revenue",
				],
				season: g.get("season"),
				active: true,
				addDummySeason: true,
				college,
			});

			const teamsAll = helpers.addPopRank(rawTeams);

			if (college) {
				return newSchool(teamsAll, userTid, coached);
			}

			const numActiveTeams = teamsAll.length;

			const expansionDraft = g.get("expansionDraft");
			const expansion =
				g.get("phase") === PHASE.EXPANSION_DRAFT &&
				expansionDraft.phase === "protection" &&
				expansionDraft.allowSwitchTeam;
			const expansionTids =
				expansionDraft.phase === "protection"
					? expansionDraft.expansionTids
					: []; // TypeScript bullshit
			const otherTeamsWantToHire = g.get("otherTeamsWantToHire");

			const t = await idb.cache.teams.get(g.get("userTid"));
			const disabled = t ? t.disabled : false;

			// Remove user's team (no re-hiring immediately after firing)
			let teams = teamsAll.filter((t) => t.tid !== g.get("userTid"));

			if (expansion) {
				// User team will always be first, cause expansion teams are at the end of the teams list
				teams = teams.filter((t) => expansionTids.includes(t.tid));
			} else if (
				g.get("college") &&
				(otherTeamsWantToHire || !g.get("godMode"))
			) {
				// College jobs: schools a step up when you're wanted, a step down when
				// you've been fired. Deterministic, so the list doesn't change on
				// reload.
				const prestige =
					(await idb.cache.teams.get(g.get("userTid")))?.prestige ?? 30;
				const teamPrestige = new Map(
					(await idb.cache.teams.getAll()).map((t2) => [
						t2.tid,
						t2.prestige ?? 30,
					]),
				);
				const prestigeOf = (tid: number) => teamPrestige.get(tid) ?? 30;
				const candidates = teams.filter((t2) =>
					otherTeamsWantToHire
						? prestigeOf(t2.tid) >= prestige - 10 &&
							prestigeOf(t2.tid) <= prestige + 25
						: prestigeOf(t2.tid) <= prestige - 10,
				);
				teams = orderBy(
					candidates.length >= 5 ? candidates : teams,
					(t2) => (t2.tid * 7919 + g.get("season")) % 101,
					"asc",
				).slice(0, 5);
			} else if (otherTeamsWantToHire) {
				// Deterministic random selection of teams
				teams = orderBy(teams, (t) => t.seasonAttrs.revenue % 10, "asc").slice(
					0,
					5,
				);
			} else if (!g.get("godMode")) {
				// If not in god mode, user must have been fired or team folded

				// Only get option of 5 worst
				teams = orderBy(teams, (t) => t.seasonAttrs.winp, "asc").slice(0, 5);
			}

			let orderedTeams = orderBy(teams, ["region", "name", "tid"]);
			if ((expansion && !g.get("gameOver")) || otherTeamsWantToHire) {
				// User team first!
				const userTeam = teamsAll.find((t) => t.tid === g.get("userTid"));
				if (userTeam) {
					orderedTeams = [
						userTeam,
						...orderedTeams.filter((t) => t !== userTeam),
					];
				}
			}

			const numPlayoffRounds = g.get("numGamesPlayoffSeries", "current").length;

			const playoffsByConf = await season.getPlayoffsByConf(g.get("season"));

			const teamsWithOvr = orderedTeams.map((t) => ({
				...t,
				// (A school's Top 25 rank and prestige rank.)
				rank: undefined as number | undefined,
				prestigeRank: undefined as number | undefined,
				ovr: 0,
				roundsWonPage: undefined as string | undefined,
				roundsWonText: helpers.roundsWonText({
					playoffRoundsWon: t.seasonAttrs.playoffRoundsWon,
					numPlayoffRounds,
					playoffsByConf,
				}),
			}));
			for (const t of teamsWithOvr) {
				t.ovr = await getTeamOvr(t.tid);
			}

			// "Team Ratings Delay": picking a team is a current-rating screen, so when
			// today's number is withheld it gets the newest one that isn't.
			const { display: teamOvr, ovrs: delayedOvrs } =
				await getTeamOvrOverride();
			const teamsWithDelayed = teamsWithOvr.map((t) => ({
				...t,
				ovrDelayed: delayedOvrs.get(t.tid),
			}));

			const finalTeams = await addHistoryAndPicksAndPlayers(teamsWithDelayed);

			return {
				college: false as const,
				carousel: undefined,
				jobs: undefined,
				follow: false,
				followTid: undefined,
				followed: false,
				coachTids: [] as number[],
				hiringTids: [] as number[],
				lastCoachedTid: undefined as number | undefined,
				coachedTids: [] as number[],
				schoolUserTid: undefined,
				confs: g.get("confs"),
				disabled,
				expansion,
				numActiveTeams,
				otherTeamsWantToHire,
				teamOvr,
				teams: finalTeams,
			};
		}
	},
});
