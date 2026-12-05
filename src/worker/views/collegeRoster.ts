import { sidOfTid } from "../../common/college.ts";
import { schoolLogo } from "../../common/collegeLogo.ts";
import { PLAYER } from "../../common/constants.ts";
import type { Player } from "../../common/types.ts";
import { coarsenPlayerForDisplay } from "../../common/coarsenRating.ts";
import { player, team } from "../core/index.ts";
import { idb } from "../db/index.ts";
import { g } from "../util/index.ts";
import { lineupOrder, playingTimeOf } from "../core/collegeLevel/lineup.ts";
import {
	promiseFor,
	promiseLabel,
	promiseLine,
	promiseOnTrack,
} from "../core/collegeLevel/promises.ts";
import { isCoachedSchool } from "../core/collegeLevel/stay.ts";
import { ROSTER_MAX } from "../core/collegeLevel/recruiting.ts";
import addFirstNameShort from "../util/addFirstNameShort.ts";
import {
	getSchools,
	getSchoolSeason,
	getSchoolSeasons,
	getSchoolStats,
	getSchoolTeamStats,
	sumSchoolStats,
} from "../core/collegeLevel/read.ts";
import { collegePerOf, orderConference } from "./collegeShared.ts";

// A school on the pro roster page: its players, record and place in its
// conference, in the shape the page takes for a team.

const ATTRS = [
	"pid",
	"name",
	"tid",
	"draft",
	"firstName",
	"lastName",
	"age",
	"born",
	"contract",
	"injury",
	"watch",
	"hof",
	"value",
	"awards",
	"note",
] as const;

const RATINGS = [
	"ovr",
	"pot",
	"dovr",
	"dpot",
	"skills",
	"pos",
	"ovrs",
] as const;

export const STATS = ["gp", "min", "pts", "trb", "ast", "per"] as const;

const acquiredText = (
	p: Player,
	schools: Map<number, { region: string; name: string }>,
) => {
	const ps = p.school!;
	const from = ps.from?.at(-1);
	if (from !== undefined) {
		const s = schools.get(from);
		return `Transferred from ${s ? `${s.region} ${s.name}` : "another school"} in ${ps.joined ?? ps.year0}`;
	}
	if (ps.recruited) {
		return `Signed out of high school in ${ps.year0}${ps.stars ? ` (${ps.stars}★)` : ""}`;
	}
	return `Joined in ${ps.year0}`;
};

export const schoolRoster = async ({
	season,
	tid,
}: {
	season: number;
	tid: number;
}) => {
	const sid = sidOfTid(tid);
	const schools = await getSchools();
	const school = schools.get(sid);
	if (!school) {
		return { errorMessage: "Invalid team ID." };
	}
	const current = season === g.get("season");
	// The school this device's user coaches: he sets its lineup.
	const editable =
		current && g.get("userSid") === sid && isCoachedSchool(school);

	const statRows = await getSchoolStats(sid, season);
	const statsByPid = new Map(statRows.map((row) => [row.pid, row]));

	let playersAll: Player[];
	if (current) {
		playersAll = (
			await idb.cache.players.indexGetAll("playersByTid", PLAYER.COLLEGE)
		).filter(
			// Not next season's signees.
			(p) => p.school?.sid === sid && p.school.year0 <= season,
		);
	} else {
		playersAll = await idb.merged.players.getAll({
			pids: [...statsByPid.keys()],
		});
	}

	const formatted = await player.formatAll(playersAll, {
		attrs: ATTRS,
		ratings: RATINGS,
		season,
		showNoStats: true,
		showRookies: true,
		fuzz: true,
		coarsenRatings: false,
	});
	const rawByPid = new Map(playersAll.map((p) => [p.pid, p]));
	const perOf = await collegePerOf(season);

	const players: any[] = formatted.map((p) => {
		const row = statsByPid.get(p.pid);
		const gp = row?.gp ?? 0;
		const per = (x: number | undefined) => (gp > 0 ? (x ?? 0) / gp : 0);
		const raw = rawByPid.get(p.pid);
		return {
			...p,
			// Still at this school: its "tid", so the page marks him as on the
			// team still.
			tid: raw?.tid === PLAYER.COLLEGE && raw.school?.sid === sid ? tid : p.tid,
			collegeYear0: raw?.school?.year0,
			// NIL this season (thousands), as a pro's contract.
			nil: raw?.school?.nil,
			// How he got here, the pro page's Acquired column.
			latestTransaction: raw?.school ? acquiredText(raw, schools) : "",
			canRelease: false,
			ptModifier: editable ? playingTimeOf(school, p.pid) : 1,
			untradable: true,
			stats: {
				gp,
				min: per(row?.min),
				pts: per(row?.pts),
				trb: per((row?.orb ?? 0) + (row?.drb ?? 0)),
				ast: per(row?.ast),
				per: row ? perOf(row) : 0,
				yearsWithTeam: undefined,
				jerseyNumber: undefined,
			},
		};
	});

	if (editable) {
		// The lineup as the sim takes it: the starters first.
		const order = new Map(
			lineupOrder(
				playersAll.filter((p) => p.tid === PLAYER.COLLEGE),
				school,
			).map((p, i) => [p.pid, i]),
		);
		players.sort(
			(a, b) => (order.get(a.pid) ?? 999) - (order.get(b.pid) ?? 999),
		);
	} else {
		// The season's regulars first, as a past pro roster lists them;
		// before a game is played, the best players.
		players.sort(
			(a, b) =>
				b.stats.gp * b.stats.min - a.stats.gp * a.stats.min ||
				b.ratings.ovr - a.ratings.ovr,
		);
	}

	// Promises made for this season, and how they stand.
	const promises = [];
	if (editable) {
		for (const p of playersAll) {
			const promise = promiseFor(p, season);
			if (!promise) {
				continue;
			}
			const line = await promiseLine(p.pid, season);
			promises.push({
				pid: p.pid,
				name: `${p.firstName} ${p.lastName}`,
				label: promiseLabel(promise),
				progress:
					promise.type === "starter"
						? `${line.gs} of ${line.gp} starts`
						: `${line.mpg.toFixed(1)} mpg`,
				onTrack: line.gp === 0 || promiseOnTrack(promise, line),
			});
		}
	}

	for (const p of players) {
		p.awards = p.awards.filter(
			(award: Player["awards"][number]) => award.season === season,
		);
	}

	const ss = await getSchoolSeason(sid, season);
	const confs = g.get("collegeConfs") ?? [];
	const conf = confs.find((c) => c.cid === (ss?.cid ?? school.cid));

	let rank: number | undefined;
	let gb = 0;
	if (ss) {
		const confRows = (await getSchoolSeasons(season)).filter(
			(row) => row.cid === ss.cid,
		);
		const ordered = orderConference(
			confRows,
			(sid2) => schools.get(sid2)?.region ?? "",
		);
		const i = ordered.findIndex(({ row }) => sidOfTid(row.tid) === sid);
		if (i >= 0) {
			rank = i + 1;
			gb = ordered[i]!.gb;
			if (i === 0 && ordered[1]) {
				gb = -ordered[1].gb;
			}
		}
	}

	const avgAge = team.avgAge(players);
	// Its team stats rows, as a pro team's.
	const points = sumSchoolStats((await getSchoolTeamStats(season)).get(sid));
	const t = {
		tid,
		region: school.region,
		name: school.name,
		keepRosterSorted: !editable || !school.lineup,
		playThroughInjuries: [0, 0] as [number, number],
		seasonAttrs: {
			cid: ss?.cid ?? school.cid,
			profit: 0,
			won: ss?.won ?? 0,
			lost: ss?.lost ?? 0,
			tied: 0,
			otl: 0,
			playoffRoundsWon: -1,
			imgURL: schoolLogo(school),
			region: school.region,
			name: school.name,
			avgAge,
			note: ss?.note,
		},
		// Per game, as the page takes them.
		stats: {
			pts: points.gp > 0 ? points.pts / points.gp : 0,
			oppPts: points.gp > 0 ? points.oppPts / points.gp : 0,
			gp: points.gp,
		},
		ovr: team.ovr(players),
		ovrCurrent: team.ovr(players),
		ovrDelayed: undefined,
		roundsWonText: "",
		gb,
		rank,
	};

	return {
		collegeInfo: {
			prestige: Math.round(school.prestige),
			top25Rank: ss?.rank,
			lineup: editable,
			promises,
		},
		conf: conf
			? { cid: conf.cid, name: conf.name, abbrev: conf.abbrev }
			: undefined,
		editable,
		moreInfo: undefined,
		maxRosterSize: current ? ROSTER_MAX : players.length,
		numPlayersOnCourt: g.get("numPlayersOnCourt"),
		luxuryTaxAmount: undefined,
		minPayrollAmount: undefined,
		// NIL paid this season, as a pro team's payroll.
		payroll: current
			? players.reduce((sum, p) => sum + (p.nil ?? 0), 0)
			: undefined,
		playoffs: "regularSeason" as const,
		// "Nth in <conference>".
		playoffsByConf: true,
		players: addFirstNameShort(
			g.get("hideRatingsOnesDigit")
				? players.map((p) =>
						coarsenPlayerForDisplay(
							p,
							RATINGS,
							g.get("hideRatingsOnesDigitExceptProspects"),
						),
					)
				: players,
		),
		season,
		showSpectatorWarning: false,
		showRelease: false,
		social: undefined,
		showTradeFor: false,
		showTradingBlock: false,
		stats: STATS,
		t,
		// (Pro team ratings mean nothing for college rosters.)
		teamOvr: { type: "hidden" as const },
		tid,
		usePts: false,
	};
};
