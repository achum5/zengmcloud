import { idb } from "../../db/index.ts";
import teamOvr from "../team/ovr.ts";
import { RATINGS } from "../../../common/constants.ts";
import { pregameLineupSynergyFromPlayers } from "../GameSim.basketball/synergy.ts";
import {
	getActualPlayThroughInjuries,
	getPlayThroughLimits,
} from "../game/loadTeams.ts";
import type { LiveShown, PlayThroughPlan } from "../../../common/types.ts";
import { rosterAtTipoff } from "../team/rosterAtTipoff.ts";
import {
	BASKETBALL_PLAYOFF_OVR_SLOPE,
	BASKETBALL_PLAYOFF_SYNERGY_COEF,
	BASKETBALL_PLAYOFF_SYNERGY_OVR_SLOPE,
	BASKETBALL_SYNERGY_COEF,
	BASKETBALL_SYNERGY_OVR_SLOPE,
} from "../../../common/getGameSpread.ts";
import type { SpreadBiasEntry } from "../../util/getTeamSpreadBias.ts";
import { player } from "../index.ts";
import { g } from "../../util/index.ts";
import { defaultGameAttributes } from "../../../common/defaultGameAttributes.ts";
import { defaultInjuries } from "../../util/defaultInjuries.ts";
import type { HurtRisk } from "../../../common/futuresDoubt.ts";
import { injuryLengths } from "../smartCpu/playThroughOdds.ts";
import { SLOT_MINUTES } from "../realisticFrontOffice/strength.ts";

// EACH TEAM'S STRENGTH ON THE GAME LINES' OWN SCALE. Points of margin against
// a league-average team on a neutral floor, read exactly the way a game's
// spread is: team overall and lineup synergy at the measured coefficients
// (getGameSpread), plus the per-team form correction the lines carry
// (getTeamSpreadBias). So a team the board makes a 6-point favourite tonight
// is the same team, at the same strength, in its title price and its win
// total.
//
// Injuries count for the days they last: the regular season is the team
// averaged over the days it has left (each man back when his injury is up),
// the playoffs the team as it will be when they start.

const SAMPLES = 24;

export type FuturesRating = {
	// Regular-season games.
	season: number;
	// Playoff games: the playoff formula plus what the engine's own playoff
	// games have shown about the team (playoffStrength.ts).
	playoffs: number;
};

type Strength = { ovr: number; synergy: number | undefined };

export const getLinesModelRatings = async ({
	teams,
	season,
	daysLeft,
	inPlayoffs,
	spreadBiases,
	playoffEdges,
	lengthFactor,
	liveShown,
}: {
	teams: {
		tid: number;
		playThroughInjuries: [number, number];
		playThroughPlan?: PlayThroughPlan;
	}[];
	season: number;
	// Games still being played live left out: nobody hurt in one yet.
	liveShown?: LiveShown;
	daysLeft: number;
	inPlayoffs: boolean;
	spreadBiases: Map<number, SpreadBiasEntry>;
	// What the engine has shown about each team in playoff games, beyond the
	// playoff formula (playoffEngineEdges).
	playoffEdges: Map<number, number>;
	lengthFactor: number;
}): Promise<Map<number, FuturesRating>> => {
	const ratings = [
		"ovr",
		"pos",
		"ovrs",
		...(__SPORT === "basketball" ? RATINGS : []),
	] as const;
	const days = Math.max(1, Math.round(daysLeft));
	const step = Math.max(1, Math.ceil(days / SAMPLES));

	const regular = new Map<number, Strength>();
	const playoff = new Map<number, Strength>();
	for (const t of teams) {
		const roster = await idb.cache.players.indexGetAll("playersByTid", t.tid);
		const raw = await rosterAtTipoff(
			t.tid,
			liveShown ? roster.map((p) => liveShown.player(p)) : roster,
		);
		const formatted = (await player.formatAll(raw, {
			// (pid: the smart CPU's play-through calls are by player.)
			attrs: ["pid", "tid", "injury", "value"],
			ratings,
			stats: ["season", "tid"],
			season,
			showNoStats: true,
			showRookies: true,
			fuzz: false,
			coarsenRatings: false,
			tid: t.tid,
		})) as any[];
		const pti = getActualPlayThroughInjuries(t);
		const at = (numDaysInFuture: number, playoffs: boolean): Strength => {
			const playThroughInjuries: [number, number] = playoffs
				? [pti[1], pti[1]]
				: pti;
			// A smart CPU team's own call on each hurt man, as its games read
			// it (only while its plan is for these games).
			const limits = getPlayThroughLimits(t, playoffs);
			return {
				ovr: teamOvr(formatted, {
					accountForInjuredPlayers: {
						numDaysInFuture,
						playThroughInjuries,
						limits,
					},
					playoffs,
				}),
				synergy: pregameLineupSynergyFromPlayers(raw, {
					numDaysInFuture,
					playThroughInjuries,
					playoffs,
					limits,
				}),
			};
		};
		let ovrSum = 0;
		let synSum = 0;
		let n = 0;
		let synOk = true;
		for (let d = 0; d < days; d += step) {
			const s = at(d, inPlayoffs);
			ovrSum += s.ovr;
			if (s.synergy === undefined) {
				synOk = false;
			} else {
				synSum += s.synergy;
			}
			n += 1;
		}
		const mean: Strength = {
			ovr: ovrSum / n,
			synergy: synOk ? synSum / n : undefined,
		};
		regular.set(t.tid, mean);
		playoff.set(t.tid, inPlayoffs ? mean : at(days, true));
	}

	const relative = (
		strengths: Map<number, Strength>,
		playoffs: boolean,
	): Map<number, number> => {
		const list = [...strengths.values()];
		const meanOvr = list.reduce((s, x) => s + x.ovr, 0) / list.length;
		const withSyn = list.filter((x) => x.synergy !== undefined);
		const meanSyn =
			withSyn.length > 0
				? withSyn.reduce((s, x) => s + x.synergy!, 0) / withSyn.length
				: 0;
		const out = new Map<number, number>();
		for (const [tid, s] of strengths) {
			const margin =
				s.synergy !== undefined && withSyn.length === list.length
					? (playoffs
							? BASKETBALL_PLAYOFF_SYNERGY_OVR_SLOPE
							: BASKETBALL_SYNERGY_OVR_SLOPE) *
							(s.ovr - meanOvr) +
						(playoffs
							? BASKETBALL_PLAYOFF_SYNERGY_COEF
							: BASKETBALL_SYNERGY_COEF) *
							(s.synergy - meanSyn)
					: (playoffs ? BASKETBALL_PLAYOFF_OVR_SLOPE : 15 / 50) *
						(s.ovr - meanOvr);
			out.set(tid, margin * lengthFactor);
		}
		return out;
	};

	const reg = relative(regular, false);
	const po = relative(playoff, true);
	// The form correction is measured on the regular season's margins, and it
	// is for them: in a playoff game the engine's own measure of the team
	// (measured on playoff games, and on far more of them) takes its place.
	const meanOf = (value: (tid: number) => number) =>
		teams.reduce((s, t) => s + value(t.tid), 0) / Math.max(1, teams.length);
	const biasMean = meanOf((tid) => spreadBiases.get(tid)?.bias ?? 0);
	const edgeMean = meanOf((tid) => playoffEdges.get(tid) ?? 0);
	const out = new Map<number, FuturesRating>();
	for (const t of teams) {
		out.set(t.tid, {
			season:
				(reg.get(t.tid) ?? 0) + (spreadBiases.get(t.tid)?.bias ?? 0) - biasMean,
			playoffs:
				(po.get(t.tid) ?? 0) + (playoffEdges.get(t.tid) ?? 0) - edgeMean,
		});
	}
	return out;
};

// THE PLAYOFF BRACKET'S TEAMS, NIGHT BY NIGHT. Once the playoffs are on, the
// title and conference markets are a handful of series, and each game in them
// is played by the teams as they stand that night: a star out for Game 6 but
// back for Game 7 is two different games. So each bracket team gets its
// strength for every playoff day ahead (index 0 = tonight), read by the game
// lines' own pricer - the same overall and lineup synergy (fuzz, injuries
// healed forward, the smart CPU's and the user's play-through calls) and the
// same form correction - so two teams' numbers apart, plus home court, are the
// margin tonight's line quotes (before its half-point rounding), and a series
// priced off them can never disagree with its own next game - plus, as in
// getLinesModelRatings, what the engine's own playoff games have shown about
// each team (in place of the regular season's form correction).
//
// (They once read one number per team averaged over about six days a round
// still to play, the smart CPU's play-through calls ignored: a team that had
// just lost its star for the next few days kept most of him in its title
// price, and a 3-2 series down a road Game 6 priced the trailing side as if it
// were nearly even money to come back.)
export const bracketRatingsByDay = ({
	pricer,
	tids,
	numDays,
	calendarDaysPerDay,
	playoffEdges,
	lengthFactor,
}: {
	pricer: {
		strengthsByDay: (
			tid: number,
			numDays: number,
			calendarDaysPerDay: number,
		) => Strength[];
	};
	tids: number[];
	numDays: number;
	calendarDaysPerDay: number;
	playoffEdges: Map<number, number>;
	lengthFactor: number;
}): Map<number, number[]> => {
	const byTid = new Map(
		tids.map((tid) => [
			tid,
			pricer.strengthsByDay(tid, numDays, calendarDaysPerDay),
		]),
	);
	// As getGameSpread reads a game: the synergy model when both sides have a
	// lineup, the overall alone otherwise - here for the whole bracket at once.
	const withSynergy = [...byTid.values()].every(
		(days) => days.length > 0 && days.every((s) => s.synergy !== undefined),
	);
	const rate = (s: Strength) =>
		lengthFactor *
		(withSynergy
			? BASKETBALL_PLAYOFF_SYNERGY_OVR_SLOPE * s.ovr +
				BASKETBALL_PLAYOFF_SYNERGY_COEF * s.synergy!
			: BASKETBALL_PLAYOFF_OVR_SLOPE * s.ovr);
	const out = new Map<number, number[]>();
	for (const [tid, days] of byTid) {
		if (days.length > 0) {
			const edge = playoffEdges.get(tid) ?? 0;
			out.set(
				tid,
				days.map((s) => rate(s) + edge),
			);
		}
	}
	// Only the gaps matter; centred on tonight's bracket so a team missing a
	// row reads as an average one of them.
	const tonight = [...out.values()].map((days) => days[0]!);
	const centre =
		tonight.reduce((sum, x) => sum + x, 0) / Math.max(1, tonight.length);
	for (const days of out.values()) {
		for (let i = 0; i < days.length; i++) {
			days[i]! -= centre;
		}
	}
	return out;
};

// A healthy man's chance of being hurt, a minute he plays at the default
// injury rate (measured in the game's own sim, src/test/impact/playHurtLab:
// 0.00064; playing hurt it is half as much again - smartCpu/playThrough.ts).
const HURT_PER_MINUTE = 0.00064;
// The men whose injuries a bracket team's price carries: its rotation.
const HURT_MEN = 10;
// The most days left a hurt man is priced at one by one (a team's call to
// play a man through is never longer).
const HURT_MAX_LEFT = 12;

// THE INJURIES STILL TO COME, for each bracket team (see futuresDoubt.ts):
// every man in its rotation can be hurt in any game he plays, at the
// engine's own rate (the league's injury rate, his age, his minutes by his
// place in the pecking order - as the sim and the smart CPU's play-through
// model read them), for as long as the engine's injury table keeps him out;
// and what that costs the team, read by the game lines' own pricer on the
// same scale as bracketRatingsByDay - out, or playing through at his team's
// call with so many days left. Read on the team as it will be `numDays`
// playoff days out, everyone already hurt as healed as he'll be by then.
export const bracketHurtRisks = ({
	pricer,
	tids,
	numDays,
	calendarDaysPerDay,
	lengthFactor,
}: {
	pricer: {
		hurtStrengths: (
			tid: number,
			atDay: number,
			calendarDaysPerDay: number,
			count: number,
			maxLeft: number,
		) =>
			| {
					healthy: Strength;
					men: { age: number; place: number; byLeft: Strength[] }[];
			  }
			| undefined;
	};
	tids: number[];
	numDays: number;
	calendarDaysPerDay: number;
	lengthFactor: number;
}): Map<number, HurtRisk[]> => {
	const atDay = Math.max(0, numDays - 1);
	const byTid = new Map(
		tids.map((tid) => [
			tid,
			pricer.hurtStrengths(
				tid,
				atDay,
				calendarDaysPerDay,
				HURT_MEN,
				HURT_MAX_LEFT,
			),
		]),
	);
	const withSynergy = [...byTid.values()].every(
		(team) =>
			team !== undefined &&
			team.healthy.synergy !== undefined &&
			team.men.every((man) => man.byLeft.every((s) => s.synergy !== undefined)),
	);
	const rate = (s: Strength) =>
		lengthFactor *
		(withSynergy
			? BASKETBALL_PLAYOFF_SYNERGY_OVR_SLOPE * s.ovr +
				BASKETBALL_PLAYOFF_SYNERGY_COEF * s.synergy!
			: BASKETBALL_PLAYOFF_OVR_SLOPE * s.ovr);
	const lengths = injuryLengths(g.get("injuries") ?? defaultInjuries);
	const gameMinutes = g.get("numPeriods") * g.get("quarterLength");
	const leagueRate = g.get("injuryRate") / defaultGameAttributes.injuryRate;
	const out = new Map<number, HurtRisk[]>();
	for (const [tid, team] of byTid) {
		if (!team) {
			continue;
		}
		const healthy = rate(team.healthy);
		const risks: HurtRisk[] = [];
		for (const man of team.men) {
			const minutes = (SLOT_MINUTES[man.place] ?? 0) * gameMinutes;
			const hazard =
				HURT_PER_MINUTE *
				leagueRate *
				1.03 ** (Math.min(50, man.age) - 26) *
				minutes;
			if (hazard <= 0 || man.byLeft.length === 0) {
				continue;
			}
			risks.push({
				hazard,
				lengths,
				drop: [0, ...man.byLeft.map((s) => rate(s) - healthy)],
			});
		}
		out.set(tid, risks);
	}
	return out;
};
