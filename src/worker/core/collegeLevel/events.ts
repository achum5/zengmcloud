import { schoolTid } from "../../../common/college.ts";
import type {
	EventBBGM,
	Player,
	PlayerWithoutKey,
} from "../../../common/types.ts";
import { g, logEvent } from "../../util/index.ts";
import { formatEventText } from "../../util/formatEventText.ts";
import { userSchoolTids } from "./shownSchool.ts";
import {
	awardText,
	playerLink,
	portalMoveText,
	schoolAbbrevLink,
	schoolLink,
	type PortalMove,
} from "../../util/collegeEventText.ts";

// How big a move of his is: the best players' are big news, as their draft
// moves are (declare.ts logDraftMove).
export const moveScore = (p: { value: number }) =>
	p.value >= 60 ? 20 : p.value >= 50 ? 10 : 0;

type SchoolSigning = Omit<
	Extract<EventBBGM, { type: "freeAgent" | "reSigned" }>,
	"eid" | "season"
>;

// A school's signing or re-signing, as a pro's: kept without its text
// (util/collegeEventText.ts schoolSigningText writes it), with a heads-up for
// the school's people when asked.
export const logSchoolSigning = async (
	event: SchoolSigning,
	{ notify = false }: { notify?: boolean } = {},
) => {
	const full = { ...event, phase: g.get("phase") };
	const eid = await logEvent({ ...full, showNotification: false });
	const mine = userSchoolTids();
	if (notify && event.tids.some((tid) => mine.has(tid))) {
		await logEvent({
			type: event.type,
			text: await formatEventText({
				...full,
				eid,
				season: g.get("season"),
			}),
			showNotification: true,
			saveToDb: false,
			pids: event.pids,
			tids: event.tids,
		});
	}
	return eid;
};

// A recruit's news for the coach on this device (he picked a school, or is
// waiting on an offer): a heads-up, his name linked. Not saved: the
// recruiting page's digest keeps it, and his page his recruitment.
export const notifyRecruiting = async (
	p: Player,
	sid: number,
	line: string,
) => {
	if (g.get("userSid") !== sid) {
		return;
	}
	const name = `${p.firstName} ${p.lastName}`;
	await logEvent({
		type: "collegePortal",
		text: line.replace(name, () => playerLink(p)),
		showNotification: true,
		saveToDb: false,
		level: "college",
		pids: [p.pid],
		tids: [schoolTid(sid)],
	});
};

// A returning player's NIL deal (Stay or Leave, stay.ts), as
// a pro's re-signing: "The ... re-signed G ... for $450k NIL through 2028."
export const logReSigned = async (
	p: Player,
	sid: number,
	nil: number,
	exp: number,
) => {
	await logSchoolSigning({
		type: "reSigned",
		pids: [p.pid],
		tids: [schoolTid(sid)],
		score: moveScore(p),
		college: {
			pos: p.ratings.at(-1)?.pos ?? "",
			...(nil > 0 ? { nil } : {}),
			exp,
		},
	});
};

// A walk-on onto a school's roster (no NIL), for the season he joins.
export const logWalkOn = async (
	p: Player | PlayerWithoutKey,
	pid: number,
	sid: number,
	exp: number,
) => {
	await logSchoolSigning({
		type: "freeAgent",
		pids: [pid],
		tids: [schoolTid(sid)],
		score: 0,
		college: {
			pos: p.ratings.at(-1)?.pos ?? "",
			walkOn: true,
			exp,
		},
	});
};

// He left his school for the transfer portal, was let go by it ("release",
// the pros' word), or came out of the portal with no school: news of his
// school's, written in when logged as a draft move is.
export const logPortalMove = async (
	p: Player,
	sid: number,
	move: PortalMove,
) => {
	const tid = schoolTid(sid);
	await logEvent({
		type: move === "released" ? "release" : "collegePortal",
		text: portalMoveText({
			pos: p.ratings.at(-1)?.pos ?? "",
			player: playerLink(p),
			school: schoolLink(tid, g.get("season")),
			move,
		}),
		showNotification: move !== "unsigned" && userSchoolTids().has(tid),
		pids: [p.pid],
		tids: [tid],
		score: moveScore(p),
	});
};

// The college level's own awards' news, as the pros' ("award"), on its
// schools: the national and conference tournaments' Most Outstanding
// Players (postseason.ts), which BBGM has no award for. (The rest of its
// awards, its feats and its Hall of Fame are logged by BBGM's own code.)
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
