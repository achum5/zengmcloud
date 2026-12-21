import { photoOf } from "../../common/playerPhoto.ts";
import { idb } from "../db/index.ts";
import { helpers } from "../../common/helpers.ts";
import type { HeadlineSceneSpec } from "../../common/headlineScene.ts";
import { takeArenaLooks } from "../core/game/replayLooks.ts";
import { inferRaceFromFace } from "./realisticFaces.ts";
import { getTeamInfoBySeason } from "./getTeamInfoBySeason.ts";
import { teamThen } from "./teamThen.ts";
import fuzzRating from "../core/player/fuzzRating.ts";
import valueCombineOvrPot from "../core/player/valueCombineOvrPot.ts";
import {
	bestAvailable,
	bigBoard,
	boardName,
	nextPicks,
	overallPick,
	roundBoard,
	type BoardMember,
	type Slot,
} from "../../common/draftNight.ts";
import type { Player } from "../../common/types.ts";
import {
	appearanceForSeason,
	latestAppearanceSeason,
} from "../../common/playerAppearance.ts";
import { PHASE, PLAYER } from "../../common/constants.ts";
import getOrder from "../core/draft/getOrder.ts";
import g from "./g.ts";
import { collegeLine } from "./proCollege.ts";

// What the scouts made of a prospect going in: his ratings that year, as
// fuzzed as they were, his potential counted for as much as his age says
// (see player.value) - the big board's order.
const draftValue = (p: Player, season: number): number => {
	const r = p.ratings.find((x) => x.season === season) ?? p.ratings[0];
	return valueCombineOvrPot(
		fuzzRating(r.ovr, r.fuzz),
		fuzzRating(r.pot, r.fuzz),
		season - p.born.year,
	);
};

// A draft class on the board: each of them, where he went (or that he is
// still there), and every slot of the draft that is known - a man taken
// there, or (the draft still going) a pick still to be made.
const boardOf = async (season: number) => {
	const klass = await idb.merged.players.getAll({ draftYear: season });
	const members: BoardMember[] = klass
		.filter((q) => q.draft.year === season)
		.map((q) => {
			const r = q.ratings.find((x) => x.season === season) ?? q.ratings[0];
			return {
				pid: q.pid,
				name: `${q.firstName} ${q.lastName}`,
				pos: r.pos,
				college: collegeLine(q) || undefined,
				round: q.draft.round,
				pick: q.draft.pick,
				value: draftValue(q, season),
			};
		});
	// Every slot of the draft that is known: a man taken there, or - the
	// draft still going - a pick still to be made.
	const slots: Slot[] = klass
		.filter((q) => q.draft.year === season && q.draft.round >= 1)
		.map((q) => ({
			round: q.draft.round,
			pick: q.draft.pick,
			tid: q.draft.tid,
		}));
	for (const dp of await idb.cache.draftPicks.getAll()) {
		if (dp.season === season && dp.pick >= 1) {
			slots.push({ round: dp.round, pick: dp.pick, tid: dp.tid });
		}
	}
	return { klass, members, slots };
};

// The teams up after a pick, as they were that year.
const upNext = async (
	slots: Slot[],
	at: { round: number; pick: number },
	season: number,
) => {
	const next = [];
	for (const s of nextPicks(slots, at, 6)) {
		const info = await getTeamInfoBySeason(s.tid, season);
		if (info) {
			next.push({
				overall: overallPick(slots, s),
				abbrev: info.abbrev,
				region: info.region,
				name: info.name,
				colors: info.colors,
				imgURL: info.imgURL,
				imgURLSmall: info.imgURLSmall,
			});
		}
	}
	return next;
};

// The board over the stage: every pick of the round, each team's as it was
// that year, and the man taken there - as it stood at a pick (see
// roundBoard).
const stageBoard = async (
	klass: Player[],
	slots: Slot[],
	at: { round: number; pick: number },
	season: number,
	withAt: boolean,
) => {
	const taken = klass
		.filter((q) => q.draft.year === season && q.draft.round >= 1)
		.map((q) => ({
			round: q.draft.round,
			pick: q.draft.pick,
			name: boardName(q.firstName, q.lastName),
		}));
	const teams = new Map<
		number,
		Awaited<ReturnType<typeof getTeamInfoBySeason>>
	>();
	const out = [];
	for (const s of roundBoard(slots, taken, at, withAt)) {
		if (!teams.has(s.tid)) {
			teams.set(s.tid, await getTeamInfoBySeason(s.tid, season));
		}
		const info = teams.get(s.tid);
		out.push({
			overall: s.overall,
			...(s.name !== undefined ? { name: s.name } : {}),
			...(s.now ? { now: true } : {}),
			abbrev: info?.abbrev ?? "",
			colors: info?.colors,
			logo: info?.imgURLSmall ?? info?.imgURL,
		});
	}
	return out;
};

// THE DRAFT-NIGHT BROADCAST'S PART (see court3d/DraftBroadcast.tsx): the
// class he came out of as it stood at his pick - who was up next, who was
// left on the board - and the true things said about him on the way to the
// stage.
const draftNight = async (p: Player, season: number) => {
	const at = { round: p.draft.round, pick: p.draft.pick };
	const { klass, members, slots } = await boardOf(season);
	const next = await upNext(slots, at, season);
	const via =
		p.draft.originalTid !== p.draft.tid
			? await getTeamInfoBySeason(p.draft.originalTid, season)
			: undefined;
	return {
		overall: overallPick(slots, at),
		// (His own name on it once it is read.)
		board: await stageBoard(klass, slots, at, season, true),
		rank: bigBoard(members).get(p.pid),
		best: bestAvailable(members, at, 5),
		next,
		via: via ? `${via.region} ${via.name}` : undefined,
		age: season - p.born.year,
		hgt: p.hgt,
		weight: p.weight,
		college: collegeLine(p) || undefined,
		born: p.born.loc || undefined,
		relatives: p.relatives
			.filter((r) => r.type === "father" || r.type === "brother")
			.map((r) => ({ type: r.type, name: r.name })),
	};
};

// HIM, AS HIS FAMILY AT HIS TABLE TAKES AFTER HIM (see court3d/draftKin.ts):
// his face, his size. And whoever of his family is in the game himself - his
// father, his brothers, who played here or play here - and alive that
// night: each as he looked then (a face of his own, not a photo), how old he
// was. A brother not yet sixteen is not at it; a father known to have died
// leaves nobody in his place.
const BROTHER_FROM = 16;
const likenessOf = async (p: Player, season: number) => {
	const real: {
		who: "dad" | "brother";
		pid: number;
		face: NonNullable<Player["face"]>;
		hgt: number;
		weight: number;
		age: number;
	}[] = [];
	let noDad = false;
	for (const r of p.relatives) {
		if (r.type !== "father" && r.type !== "brother") {
			continue;
		}
		const q = await idb.merged.players.get(r.pid);
		if (!q) {
			continue;
		}
		if (q.diedYear !== undefined && q.diedYear <= season) {
			if (r.type === "father") {
				noDad = true;
			}
			continue;
		}
		const age = season - q.born.year;
		if (r.type === "brother" && age < BROTHER_FROM) {
			continue;
		}
		const look = appearanceForSeason(
			q,
			season,
			latestAppearanceSeason(q.ratings),
		);
		if (!look.face || photoOf(look.imgURL)) {
			continue;
		}
		real.push({
			who: r.type === "father" ? "dad" : "brother",
			pid: q.pid,
			face: look.face,
			hgt: q.hgt,
			weight: q.weight,
			age,
		});
	}
	// (His father, then his brothers - the eldest first.)
	real.sort(
		(a, b) =>
			Number(b.who === "dad") - Number(a.who === "dad") || b.age - a.age,
	);
	return {
		face: p.face,
		hgt: p.hgt,
		weight: p.weight,
		...(real.length > 0 ? { real } : {}),
		...(noDad ? { noDad: true as const } : {}),
	};
};

// WHAT A HEADLINE'S SCENE IS MADE FROM (see HeadlineScene.tsx): for a draft
// pick, the team that took him as it looked that year - its colors, logo
// and floor, its building - and where he went. Nothing, if there is no scene
// to make of it (he went undrafted, his team is gone).
export const headlineScene = async (spec: HeadlineSceneSpec) => {
	if (__SPORT !== "basketball" || spec.type !== "draftPick") {
		return undefined;
	}
	const p = await idb.merged.players.get(spec.pid);
	// (A player whose face is a photo is a silhouette on the court: no
	// scene of him.)
	if (!p || p.draft.round < 1 || p.draft.tid < 0 || photoOf(p.imgURL)) {
		return undefined;
	}
	const season = p.draft.year;
	const team = await teamThen(p.draft.tid, season);
	if (!team) {
		return undefined;
	}
	const ratings = p.ratings.find((r) => r.season === season) ?? p.ratings[0];
	return {
		type: "draftPick" as const,
		season,
		round: p.draft.round,
		pick: p.draft.pick,
		arena: await takeArenaLooks(team.tid, season),
		team,
		player: {
			pid: p.pid,
			name: `${p.firstName} ${p.lastName}`,
			pos: ratings?.pos,
			jerseyNumber: helpers.getJerseyNumber(p),
			// (His family at his table looking like his family.)
			race: p.face ? inferRaceFromFace(p.face) : undefined,
		},
		// (Each of them made from him - or himself: see likenessOf.)
		likeness: await likenessOf(p, season),
		draftNight: await draftNight(p, season),
	};
};

// THE ROOM BETWEEN PICKS (see court3d/ClockStage.tsx): the team on the clock
// as it looks this year, the picks after it, the best still on the board -
// and, for the cameras to find at their tables, the first few of those. Only
// a draft of this year's class, still going.
export const draftClock = async () => {
	if (__SPORT !== "basketball" || g.get("phase") !== PHASE.DRAFT) {
		return undefined;
	}
	const dp = (await getOrder())[0];
	if (!dp || dp.pick < 1) {
		return undefined;
	}
	const season = g.get("season");
	const team = await teamThen(dp.tid, season);
	if (!team) {
		return undefined;
	}
	const at = { round: dp.round, pick: dp.pick };
	const { klass, members, slots } = await boardOf(season);
	const board = bigBoard(members);
	const left = klass
		.filter((q) => q.draft.year === season && q.tid === PLAYER.UNDRAFTED)
		.sort(
			(a, b) => (board.get(a.pid) ?? Infinity) - (board.get(b.pid) ?? Infinity),
		);
	return {
		season,
		round: dp.round,
		pick: dp.pick,
		overall: overallPick(slots, at),
		arena: await takeArenaLooks(team.tid, season),
		team,
		next: await upNext(slots, at, season),
		board: await stageBoard(klass, slots, at, season, false),
		best: bestAvailable(members, at, 5),
		// (A face that is a photo is a silhouette in the room: not one of
		// those the cameras go to.)
		prospects: await Promise.all(
			left
				.filter((q) => !photoOf(q.imgURL))
				.slice(0, 3)
				.map(async (q) => {
					const r = q.ratings.find((x) => x.season === season) ?? q.ratings[0];
					return {
						pid: q.pid,
						name: `${q.firstName} ${q.lastName}`,
						pos: r?.pos,
						college: collegeLine(q) || undefined,
						rank: board.get(q.pid),
						race: q.face ? inferRaceFromFace(q.face) : undefined,
						likeness: await likenessOf(q, season),
					};
				}),
		),
	};
};
