import { getLiveShown } from "../util/liveGameShown.ts";
import { idb } from "../db/index.ts";
import { g } from "../util/index.ts";
import { defineView, type ViewArgs } from "../util/defineView.ts";
import type { RouteParams } from "../../ui/router/types.ts";
import { validateTeam } from "../util/processInputs.ts";
import { sanitizeRotation } from "../../common/rotation.ts";
import {
	generateRotation,
	type RotationCandidate,
} from "../core/team/generateRotation.ts";
import addFirstNameShort from "../util/addFirstNameShort.ts";
import { player } from "../core/index.ts";
import { isSchoolTid, sidOfTid } from "../../common/college.ts";
import {
	COLLEGE_NUM_PERIODS,
	COLLEGE_PERIOD_LENGTH,
	rotationOf,
} from "../core/collegeLevel/lineup.ts";
import { rosterOf, userSchool } from "../util/rosterOf.ts";

// THE ROTATION PAGE: a team's plan, and the men it is drawn from.
//
// What the page edits is the plan on the team row. What it shows is either
// that plan or, for a team that has left the rotation to the coach, the plan
// the coach would draw up today - so taking control starts from something
// sensible rather than a blank grid, and handing control back does not lose
// what was drawn.

const processInputs = (params: RouteParams<"rotation">) => {
	const tid = validateTeam(params.team, [], g.get("collegeLevel"));
	return {
		abbrev: isSchoolTid(tid)
			? (g.get("schoolInfoCache")?.[sidOfTid(tid)]?.abbrev ?? "???")
			: (g.get("teamInfoCache")[tid]?.abbrev ?? "???"),
		tid,
	};
};

const updateRotation = async ({
	inputs: { abbrev, tid },
	updateEvents,
	prevInputs,
}: ViewArgs<typeof processInputs>) => {
	if (
		updateEvents.has("firstRun") ||
		updateEvents.has("gameAttributes") ||
		updateEvents.has("playerMovement") ||
		updateEvents.has("team") ||
		tid !== prevInputs?.tid
	) {
		// A school: its games' two halves, and the plan its coach keeps on
		// the school (collegeLevel/lineup.ts).
		const school = isSchoolTid(tid);
		const enabled = g.get("rotationPlans");
		const numPeriods = school ? COLLEGE_NUM_PERIODS : g.get("numPeriods");
		const periodLength = school
			? COLLEGE_PERIOD_LENGTH
			: g.get("quarterLength");
		const numPlayersOnCourt = school ? 5 : g.get("numPlayersOnCourt");

		const editable =
			(school
				? (await userSchool(tid)) !== undefined
				: g.get("userTids").includes(tid)) &&
			!g.get("spectator") &&
			enabled;

		let rotation;
		if (school) {
			const s = await idb.cache.schools.get(sidOfTid(tid));
			if (!s) {
				return { errorMessage: "Invalid team ID." } as never;
			}
			rotation = rotationOf(s);
		} else {
			const t = await idb.cache.teams.get(tid);
			if (!t) {
				throw new Error("Invalid tid");
			}
			rotation = t.rotation;
		}

		const playersRaw = await rosterOf(tid);
		const players = addFirstNameShort(
			await player.formatAll(playersRaw, {
				liveShown: await getLiveShown(),
				attrs: [
					"pid",
					"firstName",
					"lastName",
					"injury",
					"ptModifier",
					"rosterOrder",
					"watch",
				],
				ratings: ["pos", "ovr", "skills"],
				stats: ["min", "gp", "jerseyNumber"],
				season: g.get("season"),
				showNoStats: true,
				showRookies: true,
				fuzz: true,
				level: school ? "college" : "pro",
			}),
		);
		players.sort((a, b) => a.rosterOrder - b.rosterOrder);

		// The coach's own ranking, which is what the sim substitutes by. Taken
		// from the raw rows because the display copies are fuzzed. (A school's
		// games go by its lineup, best first unless its coach set it.)
		const valueByPid = new Map(
			playersRaw.map((p) => [
				p.pid,
				school ? playersRaw.length - p.rosterOrder : p.valueNoPot,
			]),
		);
		const candidates: RotationCandidate[] = players.map((p) => ({
			pid: p.pid,
			value: valueByPid.get(p.pid) ?? 0,
			ptModifier: p.ptModifier,
			injured: p.injury.gamesRemaining > 0,
		}));

		const generated = generateRotation(candidates, {
			numPeriods,
			periodLength,
			numPlayersOnCourt,
		});

		const stored = sanitizeRotation(
			rotation,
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
			// A team on auto shows what the coach would do; a team in control
			// shows its own plan, seeded from the coach's when it has none yet.
			stints:
				!auto && stored && stored.stints.length > 0 ? stored.stints : generated,
			tid,
		};
	}
};

export default defineView({
	id: "rotation",
	processInputs,
	load: updateRotation,
});
