// Retroactively age every existing player's face.
//
// Face aging only affects faces generated after the setting goes on, so an
// established league keeps a roster of players who were drawn at whatever age
// they happened to be created and never changed since - 34-year-olds with
// rookie faces, and prospects still wearing the mutton chops the old uniform
// generator handed them. This replays each career that already happened, so a
// league that turns the setting on years in looks the way it would have if it
// had been on from the start.
//
// The traits that decide a career - whether and when a man balds, whether he
// grows a beard and how far he takes it, when his lines come in - come from
// his id, so running this twice gives the same man.
//
// Retired players are left alone: a face stops at retirement.

import { idb } from "../../db/index.ts";
import { g } from "../../util/index.ts";
import {
	applyFaceAgingHistory,
	familySeed,
	hairBeforeAging,
	inferRaceFromFace,
} from "../../util/realisticFaces.ts";
import {
	recordSeasonLook,
	type PlayerAppearance,
} from "../../../common/playerAppearance.ts";
import { PLAYER } from "../../../common/constants.ts";
import type { FaceAgingScope, Player } from "../../../common/types.ts";

export type { FaceAgingScope } from "../../../common/types.ts";

export const playerInScope = (
	p: { real?: boolean; srID?: string },
	scope: FaceAgingScope,
): boolean => {
	if (scope === "all") {
		return true;
	}
	// Real players carry either the flag or a Sports Reference id; anything
	// else was made up by the game.
	const real = p.real === true || typeof p.srID === "string";
	return scope === "real" ? real : !real;
};

// The age this player was in his first season, which is where the replay
// starts. Draft year is the reliable marker; when it is missing or nonsense
// (an imported roster, a God Mode creation) fall back to a normal draft age,
// clamped so it can never exceed how old he is now.
export const replayStartAge = ({
	draftYear,
	bornYear,
	currentAge,
}: {
	draftYear: number | undefined;
	bornYear: number;
	currentAge: number;
}): number => {
	const fromDraft =
		draftYear !== undefined && draftYear > 0 ? draftYear - bornYear : undefined;
	const start =
		fromDraft !== undefined && fromDraft >= 15 && fromDraft <= 40
			? fromDraft
			: 19;
	return Math.min(start, currentAge);
};

// The season a man's face starts aging: the one he was drafted in, or his
// freshman season if he went to college (the college level).
const rookieSeasonOf = (p: Player): number | undefined =>
	p.school?.year0 ?? p.draft?.year;

// How many seasons a face has already been aged: one entry in his history for
// each (see agePlayerFace), and for a made-up player who came with the league,
// or with its schools, the seasons before that. The replay takes them back off
// him first, so running it again never lengthens his nose twice.
const seasonsAged = (p: Player): number => {
	const recorded = p.appearances?.length ?? 0;
	const rookieSeason = rookieSeasonOf(p) ?? 0;
	if (
		rookieSeason <= 0 ||
		!g.get("realisticFaces") ||
		!playerInScope(p, "fictional")
	) {
		return recorded;
	}
	const start = g.get("startingSeason");
	const came = p.school ? (g.get("collegeDraftFrom") ?? start) : start;
	return recorded + Math.max(0, came - rookieSeason);
};

export const applyFaceAgingToLeague = async (
	scope: FaceAgingScope,
	{
		// A league being created: the faces were all drawn just now, nobody has
		// seen them, and the years being replayed were never played, so no
		// history of them is kept.
		newLeague = false,
	}: { newLeague?: boolean } = {},
): Promise<number> => {
	const season = g.get("season");
	// College players too (the college level): their faces age every
	// preseason the same way (collegeLevel/season.ts collegePreseason).
	const players = await idb.cache.players.getAllWithSchools();

	let changed = 0;
	for (const p of players) {
		// Once a player retires, his face is done. Nothing replays it.
		if (!p.face || p.tid === PLAYER.RETIRED || !playerInScope(p, scope)) {
			continue;
		}

		// A draft prospect's face is for draft day (see catchUpFace).
		const faceSeason = p.tid === PLAYER.UNDRAFTED ? p.draft.year : season;
		const currentAge = faceSeason - p.born.year;
		if (!Number.isFinite(currentAge) || currentAge < 0) {
			continue;
		}

		const rookieAge = replayStartAge({
			draftYear: rookieSeasonOf(p),
			bornYear: p.born.year,
			currentAge,
		});
		const familyPid = familySeed(p.pid, p.relatives);

		let grownTo: number;
		if (newLeague) {
			grownTo = rookieAge;
		} else {
			grownTo = rookieAge + Math.min(currentAge - rookieAge, seasonsAged(p));
			// The hair he had before the years took it.
			const first = p.appearances?.find((entry) => entry.face)?.face;
			if (first) {
				hairBeforeAging(p.face, first, {
					age: currentAge,
					pid: p.pid,
					familyPid,
				});
			}
		}

		// The face every season of the replayed career wore, so the gallery
		// has one for each of them (see common/playerAppearance.ts). The
		// replay is a new career from the draft on, so the history it leaves
		// is rebuilt from scratch rather than laid over the old one.
		let appearances: PlayerAppearance[] | undefined;
		applyFaceAgingHistory({
			face: p.face,
			rookieAge,
			currentAge,
			pid: p.pid,
			familyPid,
			race: inferRaceFromFace(p.face),
			grownTo,
			seen: !newLeague,
			onYear: (age) => {
				const playedSeason = p.born.year + age;
				if (newLeague || playedSeason >= season) {
					return;
				}
				appearances =
					recordSeasonLook({
						appearances,
						season: playedSeason,
						look: { face: p.face, imgURL: p.imgURL },
					}) ?? appearances;
			},
		});

		if (!newLeague) {
			if (appearances) {
				p.appearances = appearances;
			} else {
				delete p.appearances;
			}
		}

		await idb.cache.players.put(p);
		changed += 1;
	}

	return changed;
};
