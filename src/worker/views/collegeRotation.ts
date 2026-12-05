import { sidOfTid } from "../../common/college.ts";
import { PLAYER } from "../../common/constants.ts";
import { sanitizeRotation } from "../../common/rotation.ts";
import { player } from "../core/index.ts";
import {
	generateRotation,
	type RotationCandidate,
} from "../core/team/generateRotation.ts";
import {
	COLLEGE_NUM_PERIODS,
	COLLEGE_PERIOD_LENGTH,
	lineupOrder,
	playingTimeOf,
	rotationOf,
} from "../core/collegeLevel/lineup.ts";
import { isCoachedSchool } from "../core/collegeLevel/stay.ts";
import { idb } from "../db/index.ts";
import { g } from "../util/index.ts";
import addFirstNameShort from "../util/addFirstNameShort.ts";
import { getLiveShown } from "../util/liveGameShown.ts";

// A school on the pro Rotation page (rotation.ts): its players in the order
// its games take them, and its coach's plan in halves of twenty minutes.
// Kept on the school, never on the players (collegeLevel/lineup.ts).
export const schoolRotation = async (abbrev: string, tid: number) => {
	const sid = sidOfTid(tid);
	const school = await idb.cache.schools.get(sid);
	if (!school) {
		return { errorMessage: "Invalid team ID." };
	}
	const enabled = g.get("rotationPlans");
	const numPeriods = COLLEGE_NUM_PERIODS;
	const periodLength = COLLEGE_PERIOD_LENGTH;
	const numPlayersOnCourt = 5;

	const editable =
		enabled &&
		!g.get("spectator") &&
		g.get("userSid") === sid &&
		isCoachedSchool(school);

	const playersRaw = lineupOrder(
		(
			await idb.cache.players.indexGetAll("playersByTid", PLAYER.COLLEGE)
		).filter(
			// Not next season's signees.
			(p) => p.school?.sid === sid && p.school.year0 <= g.get("season"),
		),
		school,
	);
	const order = new Map(playersRaw.map((p, i) => [p.pid, i]));
	const players = addFirstNameShort(
		await player.formatAll(playersRaw, {
			liveShown: await getLiveShown(),
			attrs: ["pid", "firstName", "lastName", "injury", "watch"],
			ratings: ["pos", "ovr", "skills"],
			season: g.get("season"),
			showNoStats: true,
			showRookies: true,
			fuzz: true,
		}),
	)
		.map((p) => ({
			...p,
			ptModifier: playingTimeOf(school, p.pid),
			rosterOrder: order.get(p.pid) ?? 999,
		}))
		.sort((a, b) => a.rosterOrder - b.rosterOrder);

	// Ranked as its games take them (the lineup on the roster page, best
	// first unless its coach set it), so the auto rotation starts its five.
	const candidates: RotationCandidate[] = players.map((p, i) => ({
		pid: p.pid,
		value: players.length - i,
		ptModifier: p.ptModifier,
		injured: p.injury.gamesRemaining > 0,
	}));
	const generated = generateRotation(candidates, {
		numPeriods,
		periodLength,
		numPlayersOnCourt,
	});

	const stored = sanitizeRotation(
		rotationOf(school),
		new Set(players.map((p) => p.pid)),
		numPeriods,
	);
	const auto = stored?.auto ?? true;

	return {
		abbrev,
		auto,
		editable,
		enabled,
		generated,
		numPeriods,
		numPlayersOnCourt,
		periodLength,
		players,
		stints:
			!auto && stored && stored.stints.length > 0 ? stored.stints : generated,
		tid,
	};
};
