// The school lineups an older build kept on the school (School.lineup, the
// coach's pids starters first, and School.playingTime, ptModifier by pid),
// moved onto the players as BBGM keeps a team's: p.rosterOrder and
// p.ptModifier, with school.keepRosterSorted (version 101,
// collegeLevel/lineup.ts). Used by the database upgrade, league files and
// a league mate's checkpoint from an older build.

type LegacySchool = {
	sid: number;
	lineup?: number[];
	playingTime?: Record<number, number>;
	keepRosterSorted?: boolean;
};

type RosterPlayer = {
	pid: number;
	value: number;
	rosterOrder: number;
	ptModifier: number;
};

// Saved by an older build: every school since has keepRosterSorted.
export const isLegacySchoolLineup = (s: unknown) =>
	!!s &&
	typeof s === "object" &&
	("lineup" in s ||
		"playingTime" in s ||
		(s as LegacySchool).keepRosterSorted === undefined);

// Changes the school and its players (its roster) in place; returns the
// players that changed, for the caller to save.
export const moveLegacySchoolLineup = <P extends RosterPlayer>(
	s: LegacySchool,
	roster: P[],
): P[] => {
	if (!isLegacySchoolLineup(s)) {
		return [];
	}
	const lineup = s.lineup;
	const playingTime = s.playingTime ?? {};
	delete s.lineup;
	delete s.playingTime;
	s.keepRosterSorted ??= lineup === undefined;

	// The order its games took: the coach's, players new since then at the
	// end of the bench, best first (the old lineupOrder).
	const at = new Map((lineup ?? []).map((pid, i) => [pid, i]));
	const order = [...roster]
		.sort((a, b) => b.value - a.value)
		.map((p, i) => ({ p, key: at.get(p.pid) ?? 1000 + i }))
		.sort((a, b) => a.key - b.key)
		.map(({ p }) => p);

	const changed = new Set<P>();
	for (const [rosterOrder, p] of order.entries()) {
		if (p.rosterOrder !== rosterOrder) {
			p.rosterOrder = rosterOrder;
			changed.add(p);
		}
		const pt = playingTime[p.pid];
		if (typeof pt === "number" && p.ptModifier !== pt) {
			p.ptModifier = pt;
			changed.add(p);
		}
	}
	return [...changed];
};
