import { RATINGS } from "../../../common/constants.ts";
import type { Player } from "../../../common/types.ts";
import { g, helpers } from "../../util/index.ts";
import { pulledRating } from "../player/developSeason.ts";
import player from "../player/index.ts";
import loadDataBasketball from "../realRosters/loadData.basketball.ts";
import { keepsRealDraftYear } from "./realDraft.ts";
import { gainsBetween, lowerOvrBy, lowerRatings } from "./setup.ts";

// College Real Player Determinism (Alex, 2026-12-07): like BBGM's Real
// Player Determinism for pros, a real player's college progs are pulled
// toward a path that ends at his real draft-day ratings in the season he
// was really drafted. 0 = random progs, 1 = right on the path.
export const collegeRpd = () =>
	helpers.bound(g.get("collegeRealPlayerDeterminism") ?? 0, 0, 1) ** 2;

type Ratings = Record<string, number>;

const copyRatings = (from: Record<string, unknown>) => {
	const out: Ratings = {};
	for (const key of RATINGS) {
		out[key] = from[key] as number;
	}
	return out;
};

// Ratings moved so ovr is `delta` higher (lower when negative), all
// together, not height.
const shiftOvr = (ratings: Ratings, delta: number) => {
	// (lowerOvrBy starts from the row's ovr.)
	const holder = {
		ratings: [{ ...ratings, ovr: player.ovr(ratings as any) }],
	} as any;
	if (delta < 0) {
		lowerOvrBy(holder, -delta);
	} else if (delta > 0) {
		const target = player.ovr(ratings as any) + delta;
		for (let by = 1; by <= 30; by++) {
			holder.ratings[0] = { ...ratings };
			lowerRatings(holder, -by);
			if (player.ovr(holder.ratings[0]) >= target) {
				break;
			}
		}
	}
	return copyRatings(holder.ratings[0]);
};

// The season he was really drafted (or is projected to be).
const realDraftSeason = async (p: Player) => {
	if (keepsRealDraftYear(p) || p.srID === undefined) {
		return p.draft.year;
	}
	const bio = (await loadDataBasketball()).bios[p.srID];
	return bio?.draftYear ?? p.draft.year;
};

// A real player placed before his draft-day ratings were kept: they're
// worked out from where he is now, by an average player's gains to then.
const ensureTarget = async (p: Player) => {
	if (p.collegeRealTarget) {
		return p.collegeRealTarget;
	}
	const row = p.ratings.at(-1)! as unknown as Record<string, unknown>;
	const season = await realDraftSeason(p);
	const now = copyRatings(row);
	p.collegeRealTarget = {
		season,
		ratings: shiftOvr(
			now,
			gainsBetween(p.born.year, row.season as number, season),
		),
	};
	return p.collegeRealTarget;
};

// At the college preseason, after his progs (this season's ratings row):
// pulled toward where his path to his real draft-day ratings is now. A
// career already written (College History, history.ts: its end is known,
// collegeRealTarget) is on the path exactly, whoever he is. The pull: each
// rating moved `weight` of the way to `to` (none for a player it doesn't
// steer). Worked out from last season's ratings, before this season's
// progs, so daily progs (player/dailyProgs.ts) can make it part of the
// year's formula.
export const realProgsPull = async (
	p: Player,
	season: number,
): Promise<{ weight: number; to: Record<string, number> } | undefined> => {
	const written = !!p.school?.written && p.collegeRealTarget !== undefined;
	const d = written ? 1 : collegeRpd();
	if (d === 0 || !(p.real || written)) {
		return;
	}
	const target = await ensureTarget(p);
	if (season > target.season) {
		return;
	}
	return {
		weight: d,
		to: shiftOvr(
			target.ratings,
			-gainsBetween(p.born.year, season, target.season),
		),
	};
};

export const steerRealProgs = async (p: Player, season: number) => {
	const pull = await realProgsPull(p, season);
	if (!pull) {
		return false;
	}
	const ratings = p.ratings.at(-1)! as unknown as Record<string, number>;
	for (const key of RATINGS) {
		if (pull.to[key] !== undefined) {
			ratings[key] = pulledRating(pull.weight, pull.to[key], ratings[key]!);
		}
	}
	return true;
};

// Before this preseason's progs, for real players placed before targets
// were kept (their last row is still last season's).
export const keepRealTarget = async (p: Player) => {
	if (collegeRpd() > 0 && p.real) {
		await ensureTarget(p);
	}
};
