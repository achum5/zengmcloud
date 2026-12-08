import {
	COLLEGE_SEASONS,
	isSchoolTid,
	SCHOOL_TID_OFFSET,
	sidOfTid,
} from "../../common/college.ts";
import { PHASE, PLAYER } from "../../common/constants.ts";
import type { Player } from "../../common/types.ts";
import { idb } from "../../worker/db/index.ts";
import { g } from "../../worker/util/index.ts";

// The college-pro audit's integrity check (2026-12-08): everyone in the
// database sorted by where he is, and anything that shouldn't be there
// (orphans, players stuck between levels, duplicate rows, growth). Read
// straight from the database after a flush, retired players too.

const bump = (o: Record<string, number>, k: string, n = 1) => {
	o[k] = (o[k] ?? 0) + n;
};

export const integrityCheck = async (label: string) => {
	await idb.cache.flush();
	const season = g.get("season");
	const phase = g.get("phase");
	const players = (await idb.league.getAll("players")) as Player[];
	const schools = new Set((await idb.cache.schools.getAll()).map((s) => s.sid));
	const pids = new Set(players.map((p) => p.pid));
	const counts: Record<string, number> = {};
	const issues: Record<string, number> = {};
	const examples: Record<string, unknown[]> = {};
	const issue = (k: string, p: Player, extra?: unknown) => {
		bump(issues, k);
		const list = (examples[k] ??= []);
		if (list.length < 3) {
			list.push({
				pid: p.pid,
				tid: p.tid,
				age: season - p.born.year,
				draft: p.draft.year,
				school: p.school
					? {
							sid: p.school.sid,
							year0: p.school.year0,
							exit: p.school.exit,
						}
					: undefined,
				recruit: p.recruit ? p.recruit.season : undefined,
				extra,
			});
		}
	};
	// Bytes of each top-level field, retired college-only players.
	const retiredCollegeBytes: Record<string, number> = {};
	let retiredCollegeN = 0;
	let retiredProBytes = 0;
	let retiredProN = 0;
	for (const p of players) {
		const proRows = p.stats.filter((r) => !isSchoolTid(r.tid));
		const collegeRows = p.stats.filter((r) => isSchoolTid(r.tid));
		// Where he is.
		let where: string;
		if (p.tid >= 0 && p.tid < SCHOOL_TID_OFFSET) {
			where = "pro";
		} else if (isSchoolTid(p.tid)) {
			where = "school";
		} else if (p.tid === PLAYER.COLLEGE) {
			where = p.recruit
				? p.recruit.transfer
					? "college:portal"
					: "college:recruit"
				: p.school
					? "college:signee"
					: "college:none";
		} else if (p.tid === PLAYER.UNDRAFTED) {
			const d = p.draft.year - season;
			where = `undrafted:${d}${p.school ? (p.school.exit ? ":leaver" : ":committed") : ""}`;
		} else if (p.tid === PLAYER.FREE_AGENT) {
			where = p.school ? "fa:exCollege" : "fa";
		} else if (p.tid === PLAYER.RETIRED) {
			const proCareer = proRows.length > 0;
			where = proCareer
				? "retired:pro"
				: p.school
					? "retired:collegeOnly"
					: "retired:none";
			const bytes = JSON.stringify(p).length;
			if (!proCareer && p.school) {
				retiredCollegeN += 1;
				for (const [k, v] of Object.entries(p)) {
					bump(retiredCollegeBytes, k, JSON.stringify(v ?? null).length);
				}
			} else {
				retiredProN += 1;
				retiredProBytes += bytes;
			}
		} else {
			where = `tid:${p.tid}`;
		}
		bump(counts, where);
		if (p.relatives.length > 0) {
			bump(counts, `relatives:${where.split(":")[0]}`);
		}

		// Orphans and limbo.
		if (isSchoolTid(p.tid)) {
			if (!schools.has(sidOfTid(p.tid))) {
				issue("onMissingSchool", p);
			}
			if (!p.school) {
				issue("schoolTidNoSchool", p);
			} else {
				if (p.school.sid !== sidOfTid(p.tid)) {
					issue("schoolTidSidMismatch", p);
				}
				if (p.school.exit !== undefined) {
					issue("schoolTidButExited", p);
				}
				const year = season - p.school.year0 + 1;
				if (year > COLLEGE_SEASONS) {
					issue("pastEligibilityOnRoster", p, year);
				}
				if (p.school.year0 > season) {
					issue("onRosterBeforeYear0", p);
				}
			}
			const age = season - p.born.year;
			if (age < 16 || age > 26) {
				issue("collegeAgeOdd", p, age);
			}
		}
		if (p.tid === PLAYER.COLLEGE && !p.recruit && !p.school) {
			issue("collegeLimbo", p);
		}
		if (p.tid === PLAYER.COLLEGE && p.recruit && p.recruit.season < season) {
			issue("staleRecruit", p, p.recruit.season);
		}
		if (
			p.tid === PLAYER.COLLEGE &&
			p.school &&
			!p.recruit &&
			p.school.year0 <= season &&
			phase >= PHASE.REGULAR_SEASON &&
			phase <= PHASE.PLAYOFFS
		) {
			issue("signeeNotPlaced", p);
		}
		if (
			p.tid === PLAYER.UNDRAFTED &&
			p.draft.year < season &&
			!(p.school && p.school.exit === undefined)
		) {
			issue("undraftedPastDraft", p);
		}
		if (p.tid === PLAYER.UNDRAFTED && p.draft.year < season - 1) {
			issue("undraftedVeryOld", p);
		}
		if (
			(p.tid >= 0 && p.tid < SCHOOL_TID_OFFSET) ||
			p.tid === PLAYER.FREE_AGENT
		) {
			if (p.school && p.school.exit === undefined) {
				issue("proButStillInSchool", p);
			}
			if (p.recruit) {
				issue("proWithRecruit", p);
			}
			if (p.stay) {
				issue("proWithStay", p);
			}
		}
		if (p.tid === PLAYER.RETIRED) {
			if (p.school && p.school.exit === undefined) {
				issue("retiredStillInSchool", p);
			}
			if (p.recruit) {
				issue("retiredWithRecruit", p);
			}
			if (
				p.school?.deathYear !== undefined &&
				p.school.deathYear < season &&
				typeof p.diedYear !== "number" &&
				proRows.length === 0
			) {
				issue("collegeDeathMissed", p);
			}
		}
		if (p.stay && phase >= PHASE.REGULAR_SEASON && phase <= PHASE.PLAYOFFS) {
			issue("stayInSeason", p, p.stay.season);
		}
		// College rows after he left school.
		if (p.school?.exit !== undefined) {
			const lastCollege = Math.max(
				-Infinity,
				...collegeRows.map((r) => r.season),
			);
			if (lastCollege > p.draft.year && p.school.exit !== "transfer") {
				issue("collegeRowsAfterExit", p, lastCollege);
			}
		}
		// Pro rows and college rows in the same season.
		const proSeasons = new Set(proRows.map((r) => r.season));
		if (collegeRows.some((r) => proSeasons.has(r.season))) {
			issue("proAndCollegeSameSeason", p);
		}
		// Duplicate stats rows: the same row twice in a row. (A player traded
		// away and back in one season has two rows for that team, as in BBGM.)
		let lastKey = "";
		for (const r of p.stats) {
			const k = `${r.season}:${r.tid}:${r.playoffs ? 1 : 0}`;
			if (k === lastKey) {
				issue("dupStatsRow", p, k);
				break;
			}
			lastKey = k;
		}
		// Ratings rows: one a season (BBGM keeps one).
		const rseasons = new Set<number>();
		for (const r of p.ratings) {
			if ((r as any).injuryIndex !== undefined) {
				continue;
			}
			if (rseasons.has(r.season)) {
				issue("dupRatingsSeason", p, r.season);
				break;
			}
			rseasons.add(r.season);
		}
		for (let i = 1; i < p.ratings.length; i++) {
			if (p.ratings[i]!.season < p.ratings[i - 1]!.season) {
				issue("ratingsOutOfOrder", p);
				break;
			}
		}
		// statsTids covers every row.
		const st = new Set(p.statsTids);
		if (p.stats.some((r) => !st.has(r.tid))) {
			issue("statsTidsMissing", p);
		}
		// Relatives that point nowhere.
		if (p.relatives.some((r) => !pids.has(r.pid))) {
			issue("relativeMissing", p);
		}
		// A college player's contracts (pros' deals only).
		if (
			(isSchoolTid(p.tid) || p.tid === PLAYER.COLLEGE) &&
			p.contracts?.length
		) {
			issue("collegeWithContracts", p, p.contracts.at(-1));
		}
		// Drafted by a team but draft year ahead.
		if (p.tid >= 0 && p.tid < SCHOOL_TID_OFFSET && p.draft.year > season) {
			issue("proDraftYearAhead", p);
		}
		// College awards on a player who never played college.
		if (
			collegeRows.length === 0 &&
			p.awards.some((a) => String(a.type).includes("College"))
		) {
			issue("collegeAwardNoCollegeRows", p);
		}
	}

	// Teams' rows.
	const teamSeasons = await idb.league.getAll("teamSeasons");
	const tsKeys = new Map<string, number>();
	for (const ts of teamSeasons) {
		const k = `${ts.tid}:${ts.season}`;
		tsKeys.set(k, (tsKeys.get(k) ?? 0) + 1);
		if (isSchoolTid(ts.tid) && !schools.has(sidOfTid(ts.tid))) {
			bump(issues, "teamSeasonMissingSchool");
		}
	}
	for (const n of tsKeys.values()) {
		if (n > 1) {
			bump(issues, "dupTeamSeason");
		}
	}
	const teamStats = await idb.league.getAll("teamStats");
	const tstKeys = new Map<string, number>();
	for (const ts of teamStats) {
		const k = `${ts.tid}:${ts.season}:${ts.playoffs ? 1 : 0}`;
		tstKeys.set(k, (tstKeys.get(k) ?? 0) + 1);
	}
	for (const n of tstKeys.values()) {
		if (n > 1) {
			bump(issues, "dupTeamStats");
		}
	}
	// Schedule rows left from past seasons.
	const schedule = await idb.league.getAll("schedule");
	const scheduleStale = schedule.filter(
		(row: any) => row.season !== undefined && row.season < season,
	).length;
	if (scheduleStale > 0) {
		bump(issues, "scheduleStale", scheduleStale);
	}
	// Events naming players who are gone.
	const events = await idb.league.getAll("events");
	let eventsMissingPid = 0;
	const eventsBySeason: Record<string, number> = {};
	for (const e of events) {
		bump(eventsBySeason, String(e.season));
		if (e.pids?.some((pid: number) => !pids.has(pid))) {
			eventsMissingPid += 1;
		}
	}
	if (eventsMissingPid > 0) {
		bump(issues, "eventsMissingPid", eventsMissingPid);
	}
	// Game attributes that grow.
	const gaSizes: Record<string, number> = {};
	for (const row of await idb.league.getAll("gameAttributes")) {
		const size = JSON.stringify(row.value ?? null).length;
		if (size > 2000) {
			gaSizes[row.key] = size;
		}
	}
	// Draft picks.
	const draftPicks = (await idb.league.getAll("draftPicks")).length;

	const topBytes = Object.fromEntries(
		Object.entries(retiredCollegeBytes)
			.sort((a, b) => b[1] - a[1])
			.slice(0, 12)
			.map(([k, v]) => [k, Math.round(v / Math.max(1, retiredCollegeN))]),
	);
	return {
		label,
		season,
		phase,
		players: players.length,
		counts,
		issues,
		examples,
		retiredCollege: {
			n: retiredCollegeN,
			avgBytesByField: topBytes,
		},
		retiredPro: {
			n: retiredProN,
			avgBytes: Math.round(retiredProBytes / Math.max(1, retiredProN)),
		},
		teamSeasons: teamSeasons.length,
		teamStats: teamStats.length,
		events: events.length,
		eventsThisSeason: eventsBySeason[String(season - 1)],
		gaSizes,
		draftPicks,
	};
};
