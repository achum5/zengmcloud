import { isCollegeEvent, sidOfTid } from "../../common/college.ts";
import type { EventBBGM } from "../../common/types.ts";
import { idb } from "../db/index.ts";
import g from "./g.ts";
import helpers from "./helpers.ts";

// The text of a college level move (core/collegeLevel/events.ts), which the
// log keeps without it - thousands a season - for formatEventText.

const schoolLink = (tid: number, season: number) => {
	const s = g.get("schoolInfoCache")[sidOfTid(tid)];
	if (!s) {
		return "???";
	}
	return `<a href="${helpers.leagueUrl([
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
	if (event.type === "collegeDeclared") {
		return `The ${school(0)} lost ${info.pos} ${player} to the draft.`;
	}
	const stars = info.stars ?? 0;
	return `The ${school(0)} signed ${stars > 0 ? `${stars}-star ` : ""}recruit ${info.pos} ${player}${nilText(info.nil)}.`;
};
