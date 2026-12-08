// Draft classes as a league with a college level makes them, without simming
// any college games: a high school class made the way recruiting makes one
// (genFreshman + calibrateClass), placed at schools the way recruiting does
// on average (the best at the biggest programs, more often than not),
// developed a season at a time with its school's coaching, its underclassmen
// declaring at the end of each season (turnOnDeclarers, the odds the game
// itself uses when it fills rosters at turn-on), then the class split as the
// draft splits it (splitLeavers) beside the overseas share
// (genPlayersWithoutSaving + pickOverseas).
//
// For realisticProspectsCalibration.test.ts (its college check). Every
// random step runs on its own seed, so two runs that differ only in how
// freshmen are reshaped draw the same players, schools and declarations.
// Its stock classes match played leagues' (realisticDraftClassesProbe.test.ts)
// closely - each skill's average within about 1, its pairings within 0.04 -
// though it pairs reshaped skills a little tighter than play does.

import { player } from "../../worker/core/index.ts";
import {
	calibrateClass,
	classSizeFor,
	FRESHMAN_AGE,
	makeSchools,
	pickWeighted,
	PROS_PER_CLASS,
} from "../../worker/core/collegeLevel/setup.ts";
import { turnOnDeclarers } from "../../worker/core/collegeLevel/declare.ts";
import {
	overseasTarget,
	pickOverseas,
	splitLeavers,
} from "../../worker/core/collegeLevel/draftClass.ts";
import genPlayersWithoutSaving from "../../worker/core/draft/genPlayersWithoutSaving.ts";
import { autoSchoolLevel } from "../../common/collegeBudget.ts";
import { COLLEGE_SEASONS } from "../../common/college.ts";
import { DEFAULT_LEVEL } from "../../common/budgetLevels.ts";
import { PLAYER } from "../../common/constants.ts";
import { g } from "../../worker/util/index.ts";
import type { PlayerWithoutKey } from "../../common/types.ts";

export const makeRng = (seed: number) => {
	let s = seed >>> 0;
	return () => {
		s = (s * 1_664_525 + 1_013_904_223) >>> 0;
		let t = s ^ (s >>> 15);
		t = Math.imul(t, 0x2c1b3c6d) >>> 0;
		t ^= t >>> 12;
		return (t >>> 0) / 4_294_967_296;
	};
};

// (Math.random swapped by hand, not with vi.spyOn: a spy keeps every call,
// and a class is millions of them - the calibration ran out of memory.)
export const withSeed = async <T>(seed: number, f: () => T | Promise<T>) => {
	const original = Math.random;
	Math.random = makeRng(seed);
	try {
		return await f();
	} finally {
		Math.random = original;
	}
};

// A freshman as genFreshman makes him, before his ratings are reshaped (if
// they are) and ovr/pot are worked out.
export const stockFreshman = async (year0: number) => {
	const name = await player.name();
	const p = player.generate(
		PLAYER.COLLEGE,
		FRESHMAN_AGE,
		year0 + COLLEGE_SEASONS - 1,
		false,
		0,
		name,
	);
	p.born.year = year0 - FRESHMAN_AGE;
	p.ratings[0].season = year0;
	p.college = "";
	return p;
};

export type Reshape = ((p: PlayerWithoutKey) => void) | undefined;

const valueOf = (p: PlayerWithoutKey) =>
	player.value(p, { ovrMean: 47, ovrStd: 10 });

export type CollegeClass = {
	// The draft class: college leavers, then the overseas share.
	players: PlayerWithoutKey[];
	// Each college leaver's class year when he left (1 = freshman).
	yearOf: Map<PlayerWithoutKey, number>;
	// The whole high school class, as freshmen (after calibrateClass).
	freshmen: PlayerWithoutKey[];
};

// One high school class followed through college to the draft. `reshape`
// is what genFreshman does to a freshman's ratings. The class's overseas
// share comes from genPlayersWithoutSaving, so it follows the league's
// realisticDraftProspects setting.
export const collegeDraftClass = async (
	seed: number,
	reshape: Reshape,
): Promise<CollegeClass> => {
	const year0 = g.get("season");
	const { schools } = makeSchools();
	const level = new Map(
		schools.map((s) => [s.sid, autoSchoolLevel(s.facilities)]),
	);
	const classSize = classSizeFor(schools.length);

	const freshmen: PlayerWithoutKey[] = await withSeed(seed, async () => {
		const out = [];
		for (let i = 0; i < classSize; i++) {
			out.push(await stockFreshman(year0));
		}
		return out;
	});
	for (const [i, p] of freshmen.entries()) {
		await withSeed(seed * 7919 + i, async () => {
			reshape?.(p);
			await player.develop(p, 0);
		});
	}
	await withSeed(seed + 1, () => calibrateClass(freshmen, PROS_PER_CLASS()));

	// Placed by how good they were as seniors in high school (recruiting.ts:
	// by value, a little noise; exp(prestige / 15) over open spots).
	const sidOf = new Map<PlayerWithoutKey, number>();
	await withSeed(seed + 2, () => {
		const open = new Map(schools.map((s) => [s.sid, 4]));
		const ranked = freshmen.toSorted((a, b) => b.value - a.value);
		for (const p of ranked) {
			const choices = schools.filter((s) => open.get(s.sid)! > 0);
			const s = pickWeighted(choices, (s2) => Math.exp(s2.prestige / 15));
			open.set(s.sid, open.get(s.sid)! - 1);
			sidOf.set(p, s.sid);
		}
	});

	const leavers: { p: PlayerWithoutKey; senior: boolean }[] = [];
	const yearOf = new Map<PlayerWithoutKey, number>();
	let stayed = freshmen;
	for (let year = 1; year <= COLLEGE_SEASONS; year++) {
		if (year > 1) {
			// The preseason: a year older, developed with his school's coaching.
			for (const [i, p] of stayed.entries()) {
				await withSeed(seed * 104_729 + 1000 * year + i, async () => {
					p.ratings.at(-1)!.season += 1;
					await player.develop(p, 1, false, level.get(sidOf.get(p)!));
					p.value = valueOf(p);
				});
			}
		}
		if (year < COLLEGE_SEASONS) {
			const declared = new Set(
				await withSeed(seed * 31 + year, () =>
					turnOnDeclarers(stayed.map((p) => ({ p, year, year0 }))),
				),
			);
			for (const p of declared) {
				leavers.push({ p, senior: false });
				yearOf.set(p, year);
			}
			stayed = stayed.filter((p) => !declared.has(p));
		} else {
			for (const p of stayed) {
				leavers.push({ p, senior: true });
				yearOf.set(p, year);
			}
		}
	}

	const overseas = await withSeed(seed + 3, async () =>
		pickOverseas(
			await genPlayersWithoutSaving(g.get("season"), DEFAULT_LEVEL, []),
			overseasTarget(),
		),
	);
	const { toDraft } = splitLeavers(leavers, overseas.kept);
	return {
		players: [...toDraft.map((row) => row.p), ...overseas.kept],
		yearOf,
		freshmen,
	};
};
