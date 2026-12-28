import fastDeepEqual from "fast-deep-equal";
import { idb } from "../db/index.ts";
import {
	gearMarksFor,
	realGearFor,
	realGearOf,
	type GearBrands,
	type RealGear,
} from "../../common/realGear.ts";
import type { PlayerGear } from "../../common/playerGear.ts";
import type { GameAttributesLeague, Player } from "../../common/types.ts";
import { isSchoolTid } from "../../common/college.ts";
import g from "./g.ts";

// THE REAL GEAR REAL TEAM INFO LISTS (see common/realGear.ts), put on in a
// real players league: on each player it names, what he wore season by
// season (Player.realGear) - a player it doesn't name wears his own. Put on
// as its teams' looks are: in a new real players league, each new season,
// and by Apply Team Info. Nothing listed: the league's is left as it is.
// True: anything changed.
export const applyRealGear = async (
	gear: RealGear | undefined,
	save: (
		attributes: Partial<
			Pick<GameAttributesLeague, "realGearMarks" | "realGearBrands">
		>,
	) => Promise<unknown>,
): Promise<boolean> => {
	if (gear === undefined) {
		return false;
	}
	let changed = false;
	const marks = gear.marks ?? {};
	if (!fastDeepEqual(leagueMarks(), marks)) {
		await save({ realGearMarks: marks });
		changed = true;
	}
	const brands = gear.brands ?? {};
	if (!fastDeepEqual(leagueGearBrands(), brands)) {
		await save({ realGearBrands: brands });
		changed = true;
	}
	for (const p of await idb.cache.players.getAll()) {
		const realGear = realGearOf(gear, p.srID);
		if (fastDeepEqual(realGear, p.realGear)) {
			continue;
		}
		if (realGear) {
			p.realGear = realGear;
		} else {
			delete p.realGear;
		}
		await idb.cache.players.put(p);
		changed = true;
	}
	return changed;
};

const leagueMarks = (): Record<string, string> =>
	Object.hasOwn(g, "realGearMarks") ? g.get("realGearMarks") : {};

// The makers gear can be picked from in this league.
export const leagueGearBrands = (): GearBrands =>
	Object.hasOwn(g, "realGearBrands") ? g.get("realGearBrands") : {};

// What the real man wore in a season of this league (see realGearFor), the
// hand he shoots with, and the
// marks everybody's gear had then - on a school's players none: they are the
// league's.
export const leagueGearFor = (
	p: Pick<Player, "hand" | "realGear" | "tid">,
	season: number,
	// (The team he is seen with, if not the one he is on now.)
	tid: number = p.tid,
): PlayerGear | undefined => {
	const listed = realGearFor(p.realGear, season);
	// (His hand as the real players' list has it, before Team Info's.)
	const gear = p.hand === undefined ? listed : { ...listed, hand: p.hand };
	const marks = isSchoolTid(tid)
		? undefined
		: gearMarksFor(leagueMarks(), season);
	return marks === undefined ? gear : { marks, ...gear };
};
