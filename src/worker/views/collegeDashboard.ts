import { schoolTid, schoolUrlPart, sidOfTid } from "../../common/college.ts";
import { schoolLogo } from "../../common/collegeLogo.ts";
import { idb } from "../db/index.ts";
import { g, helpers } from "../util/index.ts";
import { COLLEGE_ROUNDS_FROM_END } from "../util/helpers.ts";
import addFirstNameShort from "../util/addFirstNameShort.ts";
import { nilBudgetOf } from "../core/collegeLevel/stay.ts";
import {
	getSchools,
	getSchoolSeasons,
	getSchoolTeamStats,
	sumSchoolStats,
} from "../core/collegeLevel/read.ts";
import { processEvents, schoolTeams } from "./news.ts";
import rosterView from "./roster.ts";
import leadersView from "./leaders.ts";
import { collegePlayoffs } from "./playoffs.ts";
import { orderConference } from "./collegeShared.ts";
import {
	SCHOOL_TOURNEY_ROUNDS,
	schoolRoundsWonText,
} from "../util/schoolRoundsWon.ts";

// The college level's dashboard (/dashboard/college): BBGM's league
// dashboard for the school this device's user coaches - its record and place
// in its conference, team and league leaders, team stats, finances (NIL in
// place of salaries), its starting lineup, its conference standings, its
// latest tournament game and the college headlines - in the shape the pro
// dashboard's data takes, so the same page draws it.

const LEADER_STATS = ["pts", "trb", "ast"] as const;
const NUM_EVENTS = 8;
// As the pro dashboard: up to 16 schools, always the user's.
const NUM_TEAMS_TO_SHOW = 16;

const sum = (x: Record<string, number> | undefined) =>
	x ? Object.values(x).reduce((a, b) => a + b, 0) : 0;

// The school's latest game in this season's tournaments (national, the
// second one, its conference's), as the pro dashboard shows the user's
// latest playoff series.
const latestTourneyGame = async (season: number, tid: number, cid: number) => {
	const live = g.get("collegePostseason");
	if (live?.season !== season) {
		return;
	}
	const { tournaments } = await collegePlayoffs(season);
	type Series = NonNullable<
		(typeof tournaments)[number]["series"][number][number]
	>;
	const has = (series: Series | undefined): series is Series =>
		!!series &&
		!!series.away &&
		(series.home.tid === tid || series.away.tid === tid);

	// National: newest round first (round 0 is the opening round, its byes
	// not games).
	const national = tournaments.find((row) => row.kind === "ncaa");
	if (national) {
		for (let r = national.series.length - 1; r >= 0; r--) {
			const series = (national.series[r] ?? []).find(has);
			if (series) {
				return {
					series,
					title:
						r === 0
							? `${national.name} opening round`
							: helpers.upperCaseFirstLetter(
									COLLEGE_ROUNDS_FROM_END[SCHOOL_TOURNEY_ROUNDS - r]!,
								),
				};
			}
		}
	}
	for (const bracket of [
		tournaments.find((row) => row.kind === "nit"),
		tournaments.find((row) => row.kind === "confTourney" && row.cid === cid),
	]) {
		if (!bracket) {
			continue;
		}
		for (let r = bracket.series.length - 1; r >= 0; r--) {
			const series = (bracket.series[r] ?? []).find(has);
			if (series) {
				return { series, title: bracket.name };
			}
		}
	}
};

export const collegeDashboard = async (sid: number) => {
	const season = g.get("season");
	const tid = schoolTid(sid);
	const schools = await getSchools();
	const school = schools.get(sid)!;
	const schoolSeasons = await getSchoolSeasons(season);
	const ss = schoolSeasons.find((row) => sidOfTid(row.tid) === sid);
	const cid = ss?.cid ?? school.cid;
	const collegeConf = (g.get("collegeConfs") ?? []).find((c) => c.cid === cid);
	const conf = collegeConf
		? {
				cid: collegeConf.cid,
				name: collegeConf.name,
				abbrev: collegeConf.abbrev,
				imgURL: collegeConf.imgURL,
			}
		: undefined;

	// Inbox: the same messages as the pro dashboard's.
	const messages = (await idb.merged.messages.getAll({ limit: 2 }))
		.reverse()
		.map((message) => ({
			mid: message.mid,
			read: message.read,
			year: message.year,
			from: message.from,
		}));

	// Record, and a tournament run in place of a playoff run.
	const roundsWonText = ss ? schoolRoundsWonText(ss) : "";
	const playoffRoundsWon =
		roundsWonText !== "" ? Math.max(0, ss!.playoffRoundsWon) : -1;

	// Conference standings, ordered as the college standings page orders
	// them.
	const regionOf = (sid2: number) => schools.get(sid2)?.region ?? "";
	const ordered = orderConference(
		schoolSeasons.filter((row) => row.cid === cid),
		regionOf,
	);
	let confOrAllTeams = ordered.map(({ row, gb }, i) => {
		const s = schools.get(sidOfTid(row.tid));
		const imgURL = s ? schoolLogo(s) : undefined;
		return {
			tid: row.tid,
			seasonAttrs: {
				cid,
				won: row.won,
				lost: row.lost,
				tied: 0,
				otl: 0,
				pts: 0,
				abbrev: s?.abbrev ?? "",
				region: s?.region ?? "",
				clinchedPlayoffs: undefined,
				imgURL,
				imgURLSmall: s?.imgURLSmall,
			},
			rank: i + 1,
			gb,
		};
	});
	const rank =
		confOrAllTeams.findIndex((t) => t.tid === tid) + 1 ||
		confOrAllTeams.length + 1;
	let seenUser = false;
	confOrAllTeams = confOrAllTeams.filter((t) => {
		if (t.tid === tid) {
			seenUser = true;
			return true;
		}
		return seenUser ? t.rank <= NUM_TEAMS_TO_SHOW : t.rank < NUM_TEAMS_TO_SHOW;
	});

	// Team stats per game, ranked among all schools.
	// (Its team stats rows, as a pro team's.)
	const schoolTeamStats = await getSchoolTeamStats(season);
	const perGame = (row: (typeof schoolSeasons)[number]) => {
		const stats = sumSchoolStats(schoolTeamStats.get(sidOfTid(row.tid)));
		const gp = stats.gp!;
		const of = (x: number | undefined) => (gp > 0 ? (x ?? 0) / gp : 0);
		return {
			pts: of(stats.pts),
			oppPts: of(stats.oppPts),
			trb: of((stats.orb ?? 0) + (stats.drb ?? 0)),
			ast: of(stats.ast),
		};
	};
	const allPerGame = schoolSeasons.map((row) => ({
		sid: sidOfTid(row.tid),
		stats: perGame(row),
	}));
	const teamStats = (
		[
			["Points", "pts"],
			["Allowed", "oppPts"],
			["Rebounds", "trb"],
			["Assists", "ast"],
		] as const
	).map(([name, stat]) => {
		const value = ss ? perGame(ss)[stat] : 0;
		const better = allPerGame.filter((row) =>
			stat === "oppPts" ? row.stats[stat] < value : row.stats[stat] > value,
		).length;
		return { name, rank: better + 1, stat, value };
	});

	// Finances: the school's season so far; NIL where a pro team has
	// salaries.
	const revenue = sum(ss?.revenues);
	const att = ss?.gpHome ? (ss.att ?? 0) / ss.gpHome : 0;

	// Players: the school's roster (its lineup, starters first, for a school
	// someone coaches) and the college leaders.
	const roster: any = await rosterView.load({
		inputs: { season, tid, playoffs: "regularSeason" },
		updateEvents: new Set(["firstRun"]),
		prevInputs: undefined,
		prevOutput: {},
		conditions: {} as any,
	});
	const players: any[] = roster?.players ?? [];
	const payroll = players.reduce((total, p) => total + (p.nil ?? 0), 0);
	const numPlayersOnCourt = g.get("numPlayersOnCourt");
	const starters = players.slice(0, Math.max(5, numPlayersOnCourt));

	const teamLeaders = LEADER_STATS.map((stat) => {
		const best = players.toSorted(
			(a, b) => (b.stats[stat] ?? 0) - (a.stats[stat] ?? 0),
		)[0];
		return {
			firstName: best?.firstName ?? "",
			firstNameShort: best?.firstNameShort ?? "",
			lastName: best?.lastName ?? "",
			pid: best?.pid ?? 0,
			stat,
			value: best?.stats[stat] ?? 0,
		};
	});

	// League leaders as the college League Leaders page has them (the same
	// minimums to qualify), the top one of each.
	const leadersData = await leadersView.load({
		inputs: {
			college: true,
			season,
			playoffs: "regularSeason",
			statType: "perGame",
		},
		updateEvents: new Set(["firstRun"]),
		prevInputs: undefined,
		prevOutput: {},
		conditions: {} as any,
	});
	const categories = leadersData ? leadersData.categories : [];
	const leagueLeaders = addFirstNameShort(
		LEADER_STATS.map((stat) => {
			const leader = categories.find((cat) => cat.stat === stat)?.leaders[0];
			return {
				abbrev: leader?.abbrev ?? school.abbrev,
				firstName: leader?.firstName ?? "",
				lastName: leader?.lastName ?? "",
				pid: leader?.pid ?? 0,
				stat,
				tid: leader?.tid ?? tid,
				value: leader?.stat ?? 0,
			};
		}),
	);

	const tourney = await latestTourneyGame(season, tid, cid);

	// Headlines: the college news (signings, transfers, awards, feats).
	const eventsAll = await idb.merged.events.getAll({ season });
	eventsAll.reverse();
	const events = await processEvents(eventsAll, {
		college: true,
		limit: NUM_EVENTS,
	});
	if (events.length < NUM_EVENTS) {
		const eventsAll2 = await idb.merged.events.getAll({ season: season - 1 });
		eventsAll2.reverse();
		events.push(
			...(await processEvents(eventsAll2, {
				college: true,
				limit: NUM_EVENTS - events.length,
			})),
		);
	}

	return {
		college: true as const,
		collegeDash: {
			tid,
			urlPart: schoolUrlPart(school),
			nilBudget: nilBudgetOf(school),
		},
		messages,
		region: school.region,
		name: school.name,
		conf,
		won: ss?.won ?? 0,
		lost: ss?.lost ?? 0,
		tied: 0,
		otl: 0,
		cash: ss?.cash ?? 0,
		playoffRoundsWon,
		roundsWonText: helpers.upperCaseFirstLetter(roundsWonText),
		payroll,
		// (The October college mode's box, not this level's.)
		collegeCoachExp: undefined,
		collegeNilBudget: undefined,
		collegePrestige: undefined,
		collegeSeat: undefined,
		att,
		rank,
		// Millions, as a pro team's.
		revenue: revenue / 1000,
		profit: (revenue - sum(ss?.expenses)) / 1000,
		teamStats,
		events,
		teams: await schoolTeams(),
		recapNight: undefined,
		leagueLeaders,
		numPlayersOnCourt,
		teamLeaders,
		starters,
		startersStats: ["gp", "min", "pts", "trb", "ast", "per"] as const,
		numGamesToWinSeries: 1,
		series: tourney
			? { ...tourney.series, away: tourney.series.away }
			: undefined,
		seriesTitle: tourney?.title ?? "",
		showPlayoffSeries: !!tourney,
		confOrAllTeams,
		maxPlayoffSeed: 0,
		maxPlayoffSeedNoPlayIn: 0,
		// ("Nth in <conference>", as a league whose playoffs go by conference.)
		playoffsByConf: (g.get("collegeConfs") ?? []).length as number | false,
		pointsFormula: "",
		usePts: false,
		social: undefined,
		calendar: undefined,
	};
};
