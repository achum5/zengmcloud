import {
	draftStockText,
	isCollegeEvent,
	sidOfTid,
} from "../../common/college.ts";
import { pollRanks } from "../../common/collegeTypes.ts";
import type { EventBBGM } from "../../common/types.ts";
import { idb } from "../db/index.ts";
import g from "./g.ts";
import helpers from "./helpers.ts";

// The text of a college level move (core/collegeLevel/events.ts), which the
// log keeps without it - thousands a season - for formatEventText.

// (A school in the news this season: "No. 5" before it while it's ranked,
// as the papers write it - common/collegeTypes.ts pollRanks.)
const rankText = (rank: number | undefined) =>
	rank !== undefined ? `No. ${rank} ` : "";

const schoolLink = (tid: number, season: number) => {
	const s = g.get("schoolInfoCache")[sidOfTid(tid)];
	if (!s) {
		return "???";
	}
	const rank =
		season === g.get("season")
			? pollRanks(g.get("schoolPolls"), season).get(sidOfTid(tid))
			: undefined;
	return `${rankText(rank)}<a href="${helpers.leagueUrl([
		"roster",
		`${s.abbrev}_${tid}`,
		season,
	])}">${s.region} ${s.name}</a>`;
};

const nilText = (nil: number | undefined) => {
	if (!nil) {
		return "";
	}
	return nil >= 1000
		? ` ($${(nil / 1000).toFixed(1)}M NIL)`
		: ` ($${Math.round(nil)}k NIL)`;
};

export const collegeEventText = async (event: EventBBGM) => {
	if (!isCollegeEvent(event) || !("college" in event)) {
		return;
	}
	const info = event.college ?? { pos: "" };
	const school = (i: number) => {
		const tid = event.tids?.[i];
		return tid === undefined ? "???" : schoolLink(tid, event.season);
	};
	const pid = event.pids?.[0];
	const p = pid === undefined ? undefined : await idb.merged.players.get(pid);
	const player = p
		? `<a href="${helpers.leagueUrl(["player", p.pid])}">${p.firstName} ${p.lastName}</a>`
		: "???";
	if (event.type === "collegeTransfer") {
		return `The ${school(0)} signed ${info.pos} ${player}, a transfer from the ${school(1)}${nilText(info.nil)}.`;
	}
	if (event.type === "collegeRealign") {
		const confName = (cid: number | undefined) =>
			g.get("collegeConfs")?.find((c) => c.cid === cid)?.name ?? "???";
		return `The ${school(0)} left the ${confName(info.confs?.[0])} for the ${confName(info.confs?.[1])}.`;
	}
	if (event.type === "collegeAward") {
		// (The pros' award news: "Name (ABBREV) won the ... award.")
		const tid = event.tids?.[0];
		const s =
			tid === undefined ? undefined : g.get("schoolInfoCache")[sidOfTid(tid)];
		const abbrev = s
			? `<a href="${helpers.leagueUrl(["roster", `${s.abbrev}_${tid}`, event.season])}">${s.abbrev}</a>`
			: "???";
		return info.team
			? `${player} (${abbrev}) made the ${info.award}.`
			: `${player} (${abbrev}) won the ${info.award} award.`;
	}
	if (event.type === "collegeHallOfFame") {
		// (The pros' Hall of Fame news, player/retire.ts.)
		return `${player} was inducted into the <a href="${helpers.leagueUrl([
			"hall_of_fame",
			"college",
		])}">College Hall of Fame</a>.`;
	}
	if (event.type === "collegeFeat" && info.feat) {
		// (The pros' feat news, checkStatisticalFeat.ts.)
		const { feat } = info;
		const tid = event.tids?.[0];
		const s =
			tid === undefined ? undefined : g.get("schoolInfoCache")[sidOfTid(tid)];
		const opp = g.get("schoolInfoCache")[sidOfTid(feat.oppTid)];
		const parts = Object.entries(feat.parts).map(([stat, value]) =>
			value === 1 && stat.endsWith("s")
				? `${"aeiou".includes(stat[0]!) ? "an" : "a"} ${stat.slice(0, -1)}`
				: `${value} ${stat}`,
		);
		let partsText = "";
		for (const [k, part] of parts.entries()) {
			if (parts.length > 1 && k === parts.length - 1) {
				partsText += " and ";
			}
			partsText += part;
			if (parts.length > 2 && k < parts.length - 2) {
				partsText += ", ";
			}
		}
		const gameUrl = helpers.leagueUrl([
			"game_log",
			s ? `${s.abbrev}_${tid}` : "special",
			event.season,
			feat.gid,
		]);
		return `${player} had <a href="${gameUrl}">${partsText}</a> in ${
			feat.score.startsWith("8") ? "an" : "a"
		} ${feat.score} ${feat.won ? "win over" : "loss to"} the ${rankText(
			feat.oppRank,
		)}${opp ? `${opp.region} ${opp.name}` : "???"}.`;
	}
	if (event.type === "collegeDeclared") {
		if (info.draft === "declared") {
			return `${info.pos} ${player} of the ${school(0)} declared for the draft.`;
		}
		if (info.draft === "testing") {
			return `${info.pos} ${player} of the ${school(0)} declared for the draft, keeping his college eligibility.`;
		}
		if (info.draft === "combine") {
			const stock =
				info.pick !== undefined
					? draftStockText(
							info.pick,
							g.get("numActiveTeams"),
							g.get("numDraftRounds"),
						)
					: undefined;
			if (stock === undefined) {
				return `${info.pos} ${player} of the ${school(0)} went through the draft combine.`;
			}
			return `${info.pos} ${player} of the ${school(0)} heard at the draft combine that he projects to go ${stock === "undrafted" ? stock : `in the ${stock}`}.`;
		}
		if (info.draft === "withdrew") {
			return `${info.pos} ${player} of the ${school(0)} withdrew from the draft.`;
		}
		return `The ${school(0)} lost ${info.pos} ${player} to the draft.`;
	}
	const stars = info.stars ?? 0;
	return `The ${school(0)} signed ${stars > 0 ? `${stars}-star ` : ""}recruit ${info.pos} ${player}${nilText(info.nil)}.`;
};
