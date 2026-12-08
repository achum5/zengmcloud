import { draftStockText, sidOfTid } from "../../common/college.ts";
import { pollRanks } from "../../common/collegeTypes.ts";
import type { EventBBGM, LegacyCollegeEventInfo } from "../../common/types.ts";
import { idb } from "../db/index.ts";
import g from "./g.ts";
import helpers from "./helpers.ts";

// The words of the college level's news. Its events are BBGM's own types
// with school tids (common/college.ts isCollegeEvent): a school's signings
// are "freeAgent" events kept without their text, as the pros' are, written
// here when shown (formatEventText.ts); its draft moves, awards, feats,
// Hall of Fame inductions and conference moves have their text written in
// when logged, from these. An older build kept them all without their text
// (a `college` payload): theirs is written here too.

// (A school in the news this season: "No. 5" before it while it's ranked,
// as the papers write it - common/collegeTypes.ts pollRanks.)
const rankText = (rank: number | undefined) =>
	rank !== undefined ? `No. ${rank} ` : "";

export const schoolLink = (tid: number, season: number) => {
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

// "DUKE", linked, as the pros' award news names a team.
export const schoolAbbrevLink = (tid: number, season: number) => {
	const s = g.get("schoolInfoCache")[sidOfTid(tid)];
	return s
		? `<a href="${helpers.leagueUrl(["roster", `${s.abbrev}_${tid}`, season])}">${s.abbrev}</a>`
		: "???";
};

export const playerNameLink = (pid: number, name: string) =>
	`<a href="${helpers.leagueUrl(["player", pid])}">${name}</a>`;

export const playerLink = (p: {
	pid: number;
	firstName: string;
	lastName: string;
}) => playerNameLink(p.pid, `${p.firstName} ${p.lastName}`);

// NIL a year (thousands) as BBGM writes money: "$1.2M", "$450k".
export const nilMoney = (nil: number) =>
	nil >= 1000 ? `$${(nil / 1000).toFixed(1)}M` : `$${Math.round(nil)}k`;

// A deal: " for $450k NIL through 2028" (no NIL, just the season).
const dealText = (nil: number | undefined, exp: number | undefined) =>
	`${nil ? ` for ${nilMoney(nil)} NIL` : ""}${exp !== undefined ? ` through ${exp}` : ""}`;

export type DraftMove = "declared" | "testing" | "combine" | "withdrew";

// He declared for the draft (going pro, or testing the waters), heard where
// he stands at the combine, withdrew at the deadline, or left for the draft
// (no move).
export const draftMoveText = ({
	pos,
	player,
	school,
	draft,
	pick,
}: {
	pos: string;
	player: string;
	school: string;
	draft?: DraftMove;
	pick?: number;
}) => {
	if (draft === "declared") {
		return `${pos} ${player} of the ${school} declared for the draft.`;
	}
	if (draft === "testing") {
		return `${pos} ${player} of the ${school} declared for the draft, keeping his college eligibility.`;
	}
	if (draft === "combine") {
		const stock =
			pick !== undefined
				? draftStockText(pick, g.get("numActiveTeams"), g.get("numDraftRounds"))
				: undefined;
		if (stock === undefined) {
			return `${pos} ${player} of the ${school} went through the draft combine.`;
		}
		return `${pos} ${player} of the ${school} heard at the draft combine that he projects to go ${stock === "undrafted" ? stock : `in the ${stock}`}.`;
	}
	if (draft === "withdrew") {
		return `${pos} ${player} of the ${school} withdrew from the draft.`;
	}
	return `The ${school} lost ${pos} ${player} to the draft.`;
};

// The pros' award news: "Name (ABBREV) won the ... award."
export const awardText = (
	player: string,
	abbrev: string,
	award: string,
	team?: boolean,
) =>
	team
		? `${player} (${abbrev}) made the ${award}.`
		: `${player} (${abbrev}) won the ${award} award.`;

// The pros' Hall of Fame news (player/retire.ts).
export const hallOfFameText = (player: string) =>
	`${player} was inducted into the <a href="${helpers.leagueUrl([
		"hall_of_fame",
		"college",
	])}">College Hall of Fame</a>.`;

export type CollegeFeat = {
	gid: number;
	oppTid: number;
	// The other school's Top 25 rank going in.
	oppRank?: number;
	score: string;
	won: boolean;
	parts: Record<string, number>;
};

// The pros' feat news (checkStatisticalFeat.ts): "X had 46 points and 12
// rebounds in a 98-85 win over the ...".
export const featText = (
	player: string,
	tid: number,
	season: number,
	feat: CollegeFeat,
) => {
	const s = g.get("schoolInfoCache")[sidOfTid(tid)];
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
		season,
		feat.gid,
	]);
	return `${player} had <a href="${gameUrl}">${partsText}</a> in ${
		feat.score.startsWith("8") ? "an" : "a"
	} ${feat.score} ${feat.won ? "win over" : "loss to"} the ${rankText(
		feat.oppRank,
	)}${opp ? `${opp.region} ${opp.name}` : "???"}.`;
};

const confName = (cid: number | undefined) =>
	g.get("collegeConfs")?.find((c) => c.cid === cid)?.name ?? "???";

export const realignText = (school: string, from: number, to: number) =>
	`The ${school} left the ${confName(from)} for the ${confName(to)}.`;

const playerOf = async (pid: number | undefined) => {
	const p = pid === undefined ? undefined : await idb.merged.players.get(pid);
	return p ? playerLink(p) : "???";
};

// A school's signing or re-signing, kept without its text as a pro's is: a
// recruit, a walk-on, a transfer from the school in its second tid, or a
// returning player's new NIL deal ("reSigned"). As BBGM writes a contract:
// "for $1.2M NIL through 2028" (NIL deals run a season at a time).
export const schoolSigningText = async (
	event: Extract<EventBBGM, { type: "freeAgent" | "reSigned" }>,
) => {
	const info = event.college ?? { pos: "" };
	const player = `${info.pos ? `${info.pos} ` : ""}${await playerOf(event.pids[0])}`;
	const school = schoolLink(event.tids[0], event.season);
	const deal = dealText(info.nil, info.exp);
	if (event.type === "reSigned") {
		return `The ${school} re-signed ${player}${deal}.`;
	}
	const from = event.tids[1];
	if (from !== undefined) {
		return `The ${school} signed ${player}, a transfer from the ${schoolLink(from, event.season)}${deal ? `,${deal}` : ""}.`;
	}
	if (info.walkOn) {
		return `The ${school} signed walk-on ${player}${deal}.`;
	}
	const stars = info.stars ?? 0;
	return `The ${school} signed ${stars > 0 ? `${stars}-star ` : ""}recruit ${player}${deal}.`;
};

// A player leaving his school for the transfer portal (stay.ts), let go by
// it (portal.ts, team/checkRosterSizes.ts), or out of the portal with no
// school to go to: his career over.
export type PortalMove = "entered" | "released" | "unsigned";

export const portalMoveText = ({
	pos,
	player,
	school,
	move,
}: {
	pos: string;
	player: string;
	school: string;
	move: PortalMove;
}) => {
	const who = `${pos ? `${pos} ` : ""}${player}`;
	if (move === "released") {
		return `The ${school} released ${who}.`;
	}
	if (move === "unsigned") {
		return `${who}, a transfer from the ${school}, found no school in the transfer portal and left college basketball.`;
	}
	return `${who} of the ${school} entered the transfer portal.`;
};

// An older build's college news (no text, its `college` payload), by its
// type now (db/connectLeague.ts version 105, common/college.ts
// eventOfLegacyCollege).
export const legacyCollegeEventText = async (event: EventBBGM) => {
	if (event.text || !("college" in event) || !event.college) {
		return;
	}
	const info = event.college as LegacyCollegeEventInfo;
	const tid = event.tids?.[0];
	const school = tid === undefined ? "???" : schoolLink(tid, event.season);
	if (event.type === "collegeRealign") {
		return realignText(school, info.confs?.[0] ?? -1, info.confs?.[1] ?? -1);
	}
	const player = await playerOf(event.pids?.[0]);
	if (event.type === "award") {
		return awardText(
			player,
			tid === undefined ? "???" : schoolAbbrevLink(tid, event.season),
			info.award ?? "???",
			info.team,
		);
	}
	if (event.type === "hallOfFame") {
		return hallOfFameText(player);
	}
	if (event.type === "playerFeat" && info.feat && tid !== undefined) {
		return featText(player, tid, event.season, info.feat);
	}
	if (event.type === "draft") {
		return draftMoveText({
			pos: info.pos,
			player,
			school,
			draft: info.draft,
			pick: info.pick,
		});
	}
};
