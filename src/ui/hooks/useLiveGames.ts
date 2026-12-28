import isEqual from "fast-deep-equal";
import { useEffect, useMemo, useRef, useState } from "react";
import { isCollegeGid, teamInfoByTid } from "../../common/college.ts";
import { createLiveOrder } from "../../common/liveDirector.ts";
import type { LiveBox, LiveGameFacts, MpLiveGame } from "../../common/types.ts";
import { local, useLocal } from "../util/local.ts";
import { toWorker } from "../util/toWorker.ts";

// THE GAMES BEING PLAYED LIVE (mpLiveGames), for what shows them. On a league
// night there's a dozen at once, every one's clock moving every second: each
// of these is drawn again only when what it asked for changes, so a second
// going by redraws the scores on a page and not the page.

// THE PROS' OR THE COLLEGES': the league's clock has both live at once, and
// each level's today is its own games' alone.
export const liveOfLevel = <T extends { gid: number }>(
	games: readonly T[],
	college: boolean,
): T[] => games.filter(({ gid }) => isCollegeGid(gid) === college);

export const useLiveOfLevel = (college: boolean): MpLiveGame[] =>
	local((state) => liveOfLevel(state.mpLiveGames, college), isEqual);

// One of them, as it stands.
export const useLiveGame = (gid: number | undefined): MpLiveGame | undefined =>
	local(
		(state) =>
			gid === undefined
				? undefined
				: state.mpLiveGames.find((game) => game.gid === gid),
		isEqual,
	);

// Its score (home, away).
export const useLivePts = (
	gid: number | undefined,
): [number, number] | undefined =>
	local(
		(state) =>
			gid === undefined
				? undefined
				: state.mpLiveGames.find((game) => game.gid === gid)?.score?.pts,
		isEqual,
	);

// Its box score so far, asked for again with each change of its score and
// clock. `first`: what there is to show till then.
export const useLiveBox = (
	gid: number | undefined,
	first: LiveBox | undefined,
): LiveBox | undefined => {
	const score = local(
		(state) =>
			gid === undefined
				? undefined
				: state.mpLiveGames.find((game) => game.gid === gid)?.score,
		isEqual,
	);
	const [box, setBox] = useState<{ of: LiveBox | undefined; now: LiveBox }>();
	// (An answer later than the one after it is no use; a slow one still is.)
	const asked = useRef(0);
	const answered = useRef(0);
	useEffect(() => {
		if (gid === undefined || !score || !first) {
			return;
		}
		const n = ++asked.current;
		(async () => {
			const now = await toWorker("main", "liveBoxAt", { gid, score });
			if (now && n > answered.current) {
				answered.current = n;
				setBox({ of: first, now });
			}
		})();
	}, [gid, score, first]);
	return box?.of === first ? box?.now : first;
};

// Something of how it's going (common/liveFacts.ts).
export const useLiveFacts = <T>(
	gid: number,
	pick: (facts: LiveGameFacts) => T,
): T | undefined =>
	local((state) => {
		const facts = state.mpLiveGames.find((game) => game.gid === gid)?.facts;
		return facts ? pick(facts) : undefined;
	}, isEqual);

// What it went in with: colors, records, network.
export const useLiveGoingIn = (gid: number | undefined) =>
	local((state) =>
		gid === undefined ? undefined : state.mpLiveGamesGoingIn[gid],
	);

// Its two teams, home's first, as its score names them: the league's or the
// schools' by tid, the All-Star Game's sides as they went in. Undefined: not
// known.
export const useLiveTeams = (
	game: Pick<MpLiveGame, "gid" | "tids"> | undefined,
) => {
	const caches = useLocal(["schoolInfoCache", "teamInfoCache"]);
	const sides = useLiveGoingIn(game?.gid)?.sides;
	return game?.tids
		? game.tids.map((tid) => teamInfoByTid(tid, caches))
		: sides;
};

// THE ORDER THEY'RE LISTED IN, everywhere the same: the most exciting first
// (common/liveDirector.ts). A list of them has LIVE_LIST on it: they don't
// change places under a pointer or a finger that's at one.
export const LIVE_LIST = { "data-live-list": "" };
const BUSY_MS = 2500;
let busyAt = -Infinity;
for (const type of ["pointermove", "pointerdown", "touchmove"]) {
	globalThis.document?.addEventListener(
		type,
		(event) => {
			if (
				event.target instanceof Element &&
				event.target.closest("[data-live-list]")
			) {
				busyAt = Date.now();
			}
		},
		{ passive: true },
	);
}
const liveOrder = createLiveOrder();
export const useLiveOrder = (): readonly number[] =>
	local(
		(state) =>
			liveOrder(
				state.mpLiveGames,
				Date.now(),
				() => Date.now() - busyAt < BUSY_MS,
			),
		isEqual,
	);

// These, each a game's row or card, in that order.
export const inLiveOrder = <T extends { gid: number }>(
	games: readonly T[],
	order: readonly number[],
): T[] => {
	const place = ({ gid }: T) => {
		const i = order.indexOf(gid);
		return i < 0 ? order.length : i;
	};
	return games.toSorted((a, b) => place(a) - place(b));
};

export const useNumLiveOfLevel = (college: boolean) =>
	local((state) => liveOfLevel(state.mpLiveGames, college).length);

// (Whether one is on the league's clock, played by nobody.)
export const useAnyOnClock = (college: boolean) =>
	local((state) =>
		liveOfLevel(state.mpLiveGames, college).some(
			(game) => game.byName === undefined,
		),
	);

export const useNumLiveGames = () => local((state) => state.mpLiveGames.length);

// Which games are, and the league mate playing each (none, for one on the
// league's clock).
const sameGames = (a: readonly MpLiveGame[], b: readonly MpLiveGame[]) =>
	a.length === b.length &&
	a.every((game, i) => {
		const other = b[i]!;
		return game.gid === other.gid && game.byName === other.byName;
	});
export const useWhosLive = (): ReadonlyMap<number, string | undefined> => {
	const games = local((state) => state.mpLiveGames, sameGames);
	return useMemo(
		() => new Map(games.map((game) => [game.gid, game.byName])),
		[games],
	);
};
