import { schoolInfoCacheOf, schoolTid } from "../../../common/college.ts";
import { realignText, schoolLink } from "../../util/collegeEventText.ts";
import type { CollegeConf, School } from "../../../common/collegeTypes.ts";
import { idb } from "../../db/index.ts";
import { g, logEvent } from "../../util/index.ts";
import { league } from "../index.ts";

// CONFERENCE REALIGNMENT (League Settings, collegeRealignment, off by
// default). Alex's pick (12-05): conferences grow and shrink. Every few
// seasons a rising school moves up to a better conference near it, which can
// grow to 18; a conference that loses schools fills back up from the level
// below (the lowest level, with nothing below it, keeps 8 a conference).
// Runs each preseason, before the schedule is made. A school's conference
// in past seasons stays on its season rows (SchoolSeason cid).

export const MAX_CONF_SIZE = 18;
const REFILL_TO = 12;
const MIN_LOWEST = 8;
// Chance a season that a level's best school below moves up into it.
const MOVE_UP_CHANCE = 0.3;

// Rough regions, so schools move to conferences near them.
const REGIONS: Record<string, string[]> = {
	west: [
		"WA",
		"OR",
		"CA",
		"NV",
		"ID",
		"MT",
		"WY",
		"UT",
		"CO",
		"AZ",
		"NM",
		"HI",
		"AK",
	],
	plains: ["TX", "OK", "KS", "NE", "SD", "ND"],
	midwest: ["MN", "IA", "MO", "WI", "IL", "IN", "MI", "OH"],
	south: ["AR", "LA", "MS", "AL", "TN", "KY"],
	southeast: ["GA", "FL", "SC", "NC", "VA", "WV"],
	northeast: [
		"PA",
		"NY",
		"NJ",
		"CT",
		"RI",
		"MA",
		"VT",
		"NH",
		"ME",
		"DE",
		"MD",
		"DC",
	],
};
const NEIGHBORS: Record<string, string[]> = {
	west: ["plains"],
	plains: ["west", "midwest", "south"],
	midwest: ["plains", "south", "northeast"],
	south: ["plains", "midwest", "southeast"],
	southeast: ["south", "northeast"],
	northeast: ["midwest", "southeast"],
};
const regionOfState = new Map<string, string>();
for (const [region, states] of Object.entries(REGIONS)) {
	for (const state of states) {
		regionOfState.set(state, region);
	}
}

// How near a conference is to a school, 0 (far) to 1 (all its schools in
// the same region).
const nearness = (s: School, members: School[]) => {
	if (members.length === 0) {
		return 0;
	}
	const region = regionOfState.get(s.state);
	if (region === undefined) {
		return 0;
	}
	let total = 0;
	for (const other of members) {
		const r = regionOfState.get(other.state);
		if (r === region) {
			total += 1;
		} else if (r !== undefined && NEIGHBORS[region]?.includes(r)) {
			total += 0.4;
		}
	}
	return total / members.length;
};

const quantile = (values: number[], q: number) => {
	const sorted = [...values].sort((a, b) => a - b);
	return sorted[Math.min(sorted.length - 1, Math.floor(q * sorted.length))]!;
};

// Whether a conference wants this school: it would be in the top half (the
// top quarter, once the conference has 14).
const wanted = (s: School, members: School[]) => {
	if (members.length >= MAX_CONF_SIZE) {
		return false;
	}
	const prestiges = members.map((m) => m.prestige);
	const bar = quantile(prestiges, members.length >= 14 ? 0.75 : 0.5);
	return s.prestige >= bar;
};

export type RealignMove = { sid: number; from: number; to: number };

// The moves for one offseason (pure, for tests): schools' cids are changed
// in place.
export const planRealignment = (
	schools: School[],
	confs: CollegeConf[],
	rand: () => number = Math.random,
): RealignMove[] => {
	const tierOf = new Map(confs.map((c) => [c.cid, c.tier]));
	const membersOf = (cid: number) => schools.filter((s) => s.cid === cid);
	const moved = new Set<number>();
	// The lowest level has nothing below to fill back up from, so its
	// conferences keep at least 8.
	const canSpare = (cid: number) =>
		tierOf.get(cid) !== 4 || membersOf(cid).length > MIN_LOWEST;
	const moves: RealignMove[] = [];
	const move = (s: School, to: number) => {
		moves.push({ sid: s.sid, from: s.cid, to });
		s.cid = to;
		moved.add(s.sid);
	};

	// The conference that takes a school, from these: the nearest that wants
	// it, a richer one breaking ties.
	const bestFor = (s: School, cids: number[]) => {
		let best: { cid: number; score: number } | undefined;
		for (const cid of cids) {
			const members = membersOf(cid);
			if (!wanted(s, members)) {
				continue;
			}
			const score =
				nearness(s, members) +
				members.reduce((sum, m) => sum + m.prestige, 0) / members.length / 1000;
			if (!best || score > best.score) {
				best = { cid, score };
			}
		}
		return best?.cid;
	};

	// Moving up: each level's best school from the level below, now and
	// then.
	for (const tier of [1, 2, 3] as const) {
		if (rand() >= MOVE_UP_CHANCE) {
			continue;
		}
		const upper = confs.filter((c) => c.tier === tier).map((c) => c.cid);
		const below = schools
			.filter((s) => tierOf.get(s.cid) === tier + 1 && !moved.has(s.sid))
			.sort((a, b) => b.prestige - a.prestige)
			.slice(0, 3);
		for (const s of below) {
			if (!canSpare(s.cid)) {
				continue;
			}
			const to = bestFor(s, upper);
			if (to !== undefined) {
				move(s, to);
				break;
			}
		}
	}

	// Filling back up, best levels first, so a conference that loses a
	// school to one that refilled can refill in turn. Only conferences that
	// lost schools this offseason, back to their size (big ones down to 12).
	const sizeBefore = new Map<number, number>();
	for (const m of moves) {
		if (!sizeBefore.has(m.from)) {
			sizeBefore.set(m.from, membersOf(m.from).length + 1);
		}
	}
	const sorted = [...confs].sort((a, b) => a.tier - b.tier);
	for (const conf of sorted) {
		let guard = 0;
		const before = sizeBefore.get(conf.cid);
		while (
			before !== undefined &&
			conf.tier < 4 &&
			membersOf(conf.cid).length < Math.min(before, REFILL_TO) &&
			guard < 5
		) {
			guard += 1;
			const members = membersOf(conf.cid);
			const fromTier = conf.tier + 1;
			let pick: { s: School; score: number } | undefined;
			for (const s of schools) {
				if (
					moved.has(s.sid) ||
					s.cid === conf.cid ||
					tierOf.get(s.cid) !== fromTier ||
					!canSpare(s.cid)
				) {
					continue;
				}
				// Near first, then the best program.
				const score = nearness(s, members) * 50 + s.prestige;
				if (!pick || score > pick.score) {
					pick = { s, score };
				}
			}
			if (!pick) {
				break;
			}
			if (sizeBefore.get(pick.s.cid) === undefined) {
				sizeBefore.set(pick.s.cid, membersOf(pick.s.cid).length);
			}
			move(pick.s, conf.cid);
		}
	}

	return moves;
};

export const realignConferences = async () => {
	if (!g.get("collegeRealignment")) {
		return;
	}
	const confs = (g.get("collegeConfs") ?? []).filter((conf) => !conf.retired);
	const schools = await idb.cache.schools.getAll();
	if (confs.length === 0 || schools.length === 0) {
		return;
	}
	const copies = schools.map((s) => ({ ...s }));
	const moves = planRealignment(copies, confs);
	const bySid = new Map(schools.map((s) => [s.sid, s]));
	for (const { sid, from, to } of moves) {
		const s = bySid.get(sid);
		if (!s) {
			continue;
		}
		s.cid = to;
		await idb.cache.schools.put(s);
		await logEvent({
			type: "collegeRealign",
			text: realignText(schoolLink(schoolTid(sid), g.get("season")), from, to),
			showNotification: false,
			tids: [schoolTid(sid)],
			score: 20,
		});
	}
	if (moves.length > 0) {
		// schoolInfoCache carries each school's cid.
		await league.setGameAttributes({
			schoolInfoCache: schoolInfoCacheOf(await idb.cache.schools.getAll()),
		});
	}
};
