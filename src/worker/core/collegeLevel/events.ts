import { schoolTid, sidOfTid } from "../../../common/college.ts";
import { schoolRanksNow } from "./ranks.ts";
import type { Player, PlayerFeatWithoutKey } from "../../../common/types.ts";
import { idb } from "../../db/index.ts";
import { g, helpers, logEvent } from "../../util/index.ts";
import { collegeFeatParts } from "./feats.ts";
import { userSchoolTids } from "./shownSchool.ts";
import {
	awardText,
	featText,
	playerLink,
	playerNameLink,
	schoolAbbrevLink,
} from "../../util/collegeEventText.ts";

// The college level's award and feat news, as the pros' ("award",
// "playerFeat"), on its schools. (These two go once its awards and feats are
// made by BBGM's own code, which logs them.)

// An award won or a team made (awards.ts, postseason.ts, a god mode edit).
export const logAward = async (
	p: Player,
	sid: number,
	award: string,
	{ team = false, score }: { team?: boolean; score: number },
) => {
	const tid = schoolTid(sid);
	await logEvent({
		type: "award",
		text: awardText(
			playerLink(p),
			schoolAbbrevLink(tid, g.get("season")),
			award,
			team,
		),
		showNotification: userSchoolTids().has(tid),
		pids: [p.pid],
		tids: [tid],
		score,
	});
};

// A statistical feat (feats.ts). News value as the pros': half his game
// score, 10 more in the postseason. (The other school's rank going in: the
// latest poll's, as the game's own.)
export const logFeat = async (feat: PlayerFeatWithoutKey) => {
	const stats = feat.stats as Parameters<typeof collegeFeatParts>[0];
	const oppRank = schoolRanksNow().get(sidOfTid(feat.oppTid));
	const p = await idb.cache.players.get(feat.pid);
	const player = p ? playerLink(p) : playerNameLink(feat.pid, feat.name);
	await logEvent({
		type: "playerFeat",
		text: featText(player, feat.tid, feat.season, {
			gid: feat.gid,
			oppTid: feat.oppTid,
			...(oppRank !== undefined ? { oppRank } : {}),
			score: feat.score,
			won: feat.result === "W",
			parts: collegeFeatParts(stats),
		}),
		showNotification: userSchoolTids().has(feat.tid),
		pids: [feat.pid],
		tids: [feat.tid],
		score: Math.round(
			helpers.gameScore(feat.stats) / 2 + (feat.playoffs ? 10 : 0),
		),
	});
};
