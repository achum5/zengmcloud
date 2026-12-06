import { schoolTid, sidOfTid } from "../../../common/college.ts";
import { schoolRanksNow } from "./ranks.ts";
import type { Player, PlayerFeatWithoutKey } from "../../../common/types.ts";
import { helpers, logEvent } from "../../util/index.ts";
import { collegeFeatParts } from "./feats.ts";

// The college level's moves in the league's event log, for a school's
// Transactions and News pages and a player's page, like a team's signings
// and releases: recruits signed, transfers, players leaving for the draft.
// Their types start with "college", so no pro page lists them
// (common/college.ts isCollegeEvent). Statistical feats too. Thousands a season, so they're kept
// without their text, which formatEventText writes (util/collegeEventText.ts).

// News value, like a pro signing's: the best players are big news.
const scoreOf = (p: Player, stars?: number) => {
	if (stars !== undefined) {
		return stars >= 5 ? 20 : stars >= 4 ? 10 : 0;
	}
	return p.value >= 60 ? 20 : p.value >= 50 ? 10 : 0;
};

// A recruit or transfer signed (recruiting.ts signRecruit).
export const logSigned = async (
	p: Player,
	sid: number,
	transferFrom: number | undefined,
) => {
	const pos = p.ratings.at(-1)?.pos ?? "";
	const nil = p.school?.nil || undefined;
	if (transferFrom !== undefined) {
		await logEvent({
			type: "collegeTransfer",
			text: "",
			college: { pos, nil },
			showNotification: false,
			pids: [p.pid],
			tids: [schoolTid(sid), schoolTid(transferFrom)],
			score: scoreOf(p),
		});
		return;
	}
	const stars = p.school?.stars ?? 0;
	await logEvent({
		type: "collegeSigned",
		text: "",
		college: { pos, stars, nil },
		showNotification: false,
		pids: [p.pid],
		tids: [schoolTid(sid)],
		score: scoreOf(p, stars),
	});
};

// Left school for the draft (season.ts).
export const logDeclared = async (p: Player, sid: number) => {
	await logEvent({
		type: "collegeDeclared",
		text: "",
		college: { pos: p.ratings.at(-1)?.pos ?? "" },
		showNotification: false,
		pids: [p.pid],
		tids: [schoolTid(sid)],
		score: scoreOf(p),
	});
};

// An award won or a team made (awards.ts, postseason.ts, a god mode edit),
// as the pros' award news.
export const logAward = async (
	p: Player,
	sid: number,
	award: string,
	{ team = false, score }: { team?: boolean; score: number },
) => {
	await logEvent({
		type: "collegeAward",
		text: "",
		college: {
			pos: p.ratings.at(-1)?.pos ?? "",
			award,
			...(team ? { team: true as const } : {}),
		},
		showNotification: false,
		pids: [p.pid],
		tids: [schoolTid(sid)],
		score,
	});
};

// A statistical feat (feats.ts), as the pros' feat news: "X had 46 points
// and 12 rebounds in a 98-85 win over the ...". News value as the pros':
// half his game score, 10 more in the postseason.
// (The other school's rank going in: the latest poll's, as the game's own.)
const oppRankOf = (oppTid: number) => {
	const oppRank = schoolRanksNow().get(sidOfTid(oppTid));
	return oppRank !== undefined ? { oppRank } : {};
};

export const logFeat = async (feat: PlayerFeatWithoutKey) => {
	const stats = feat.stats as Parameters<typeof collegeFeatParts>[0];
	const score = Math.round(
		helpers.gameScore(feat.stats) / 2 + (feat.playoffs ? 10 : 0),
	);
	await logEvent({
		type: "collegeFeat",
		text: "",
		college: {
			pos: feat.pos,
			feat: {
				gid: feat.gid,
				oppTid: feat.oppTid,
				...oppRankOf(feat.oppTid),
				score: feat.score,
				won: feat.result === "W",
				parts: collegeFeatParts(stats),
			},
		},
		showNotification: false,
		pids: [feat.pid],
		tids: [feat.tid],
		score,
	});
};
