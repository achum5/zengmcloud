import { assert, test } from "vitest";
import { realTeamThen } from "./realTeamLineage.ts";

test("every franchise is, each season, the team the real players data says it was", async () => {
	const response = await fetch("/gen/real-player-data.json");
	const { scheduledEventsTeams } = (await response.json()) as {
		scheduledEventsTeams: any[];
	};

	const now = new Map<number, { srID: string; abbrev: string }>();
	const ids = new Map<number, Set<string>>();
	const starts: { tid: number; season: number; srID: string }[] = [];
	let checked = 0;
	const check = (tid: number, season: number) => {
		const team = now.get(tid)!;
		ids.set(tid, (ids.get(tid) ?? new Set()).add(team.srID));
		starts.push({ tid, season, srID: team.srID });
		assert.deepStrictEqual(realTeamThen(team.srID, season), team);
		checked += 1;
	};
	for (const { type, season, info } of scheduledEventsTeams) {
		if (type === "expansionDraft") {
			// (They play from the season after the draft.)
			for (const { tid, srID, abbrev } of info.teams) {
				now.set(tid, { srID, abbrev });
				check(tid, season + 1);
			}
		} else if (type === "teamInfo" && (info.srID || info.abbrev)) {
			const { srID, abbrev } = { ...now.get(info.tid)!, ...info };
			now.set(info.tid, { srID, abbrev });
			check(info.tid, season);
		}
	}
	assert.isAbove(checked, 60);

	// And from any of its teams to any other.
	for (const { tid, season, srID } of starts) {
		for (const id of ids.get(tid)!) {
			assert.strictEqual(realTeamThen(id, season)?.srID, srID);
		}
	}
});

test("a season before a franchise began, or a team that isn't real, is nothing", () => {
	assert.isUndefined(realTeamThen("MIA", 1980));
	assert.isUndefined(realTeamThen("XYZ", 2000));
});
