import {
	useCallback,
	useEffect,
	useId,
	useMemo,
	useRef,
	useState,
	type ReactNode,
} from "react";
import { flushSync } from "react-dom";
import { isCollegeGid, teamInfoByTid } from "../../../common/college.ts";
import {
	createLiveDirector,
	heatOf,
	liveStory,
	onBreak,
} from "../../../common/liveDirector.ts";
import type { MpLiveGame, View } from "../../../common/types.ts";
import { boxUrl } from "../../components/LeagueHub/FrontPage.tsx";
import { LiveScoreButton } from "../../components/LiveGames.tsx";
import {
	inLiveOrder,
	LIVE_LIST,
	liveOfLevel,
	useLiveGame,
	useLiveOfLevel,
	useLiveOrder,
} from "../../hooks/useLiveGames.ts";
import { local, localActions, useLocal } from "../../util/local.ts";
import { realtimeUpdate } from "../../util/realtimeUpdate.ts";
import { toWorker } from "../../util/toWorker.ts";
import { watchedHere, watchHere } from "../../util/watchedHere.ts";
import { setNextUp, setWatchedNext } from "./court3d/aheadAsk.ts";
import { buildFirstHere } from "./court3d/buildFirst.ts";
import { useSideGames, type SideGames } from "./SideGames.tsx";

// THE LIVE GAMES ON TODAY'S PAGE: every game of its level (the pros', or the
// colleges') on now, and one picture that goes
// to whichever is worth watching (common/liveDirector.ts). Each one gone to is
// joined just as a tap on its score joins it, so it is where every other device
// has it, and only ever one is on. Not watching, nothing is joined: only which
// one the picture would be on. Nor in the quad box (SideGames.tsx), whose games
// all go by the league's clock: there, it's the one with the sound.

export type AllLive = {
	// The colleges' today.
	college: boolean;
	// The one the picture is on, or would be.
	gid: number | undefined;
	// What it plays, once that's here.
	game: View<"liveGame"> | undefined;
	// Going from game to game by itself.
	auto: boolean;
	setAuto: (auto: boolean) => void;
	// Tapped: on this one, till it's over.
	pick: (gid: number) => void;
	// The same, from the list: not started yet, it's only shown.
	show: (gid: number) => void;
	// To its own page, with its box score and its plays.
	toPage: (gid: number) => void;
	// The game followed isn't the one here: asked for again. The one it got.
	reload: () => Promise<number | undefined>;
	// The picture full size: kept so from one game to the next.
	big: { current: boolean };
	// Those in 3D beside it.
	sides: SideGames;
};

const TICK_MS = 1000;
// The games it is likeliest to go to next, this many of them got ready.
const NEXT_UP = 3;
// The last of the night's final stays up this long.
const LAST_MS = 8000;
// Followed, and still no picture of it: gone to anew.
const NO_PICTURE_MS = 3000;

export const useAllLive = ({
	college,
	here,
	watching,
}: {
	college: boolean;
	// On a page that has them.
	here: boolean;
	watching: boolean;
}): AllLive => {
	const [auto, setAuto] = useState(true);
	const autoRef = useRef(auto);
	autoRef.current = auto;
	const big = useRef(false);
	const [director] = useState(createLiveDirector);
	const going = useRef(false);
	const [gid, setGid] = useState<number | undefined>();
	const shownRef = useRef(gid);
	shownRef.current = gid;
	const [game, setGame] = useState<View<"liveGame"> | undefined>();
	const gameRef = useRef(game);
	gameRef.current = game;
	const sides = useSideGames({
		college,
		open: watching,
		on: game?.initialBoxScore?.gid ?? gid,
		chosen: gid,
	});
	const sidesRef = useRef(sides);
	sidesRef.current = sides;
	const { quad } = sides;
	// (Out of the game it was on, into the quad box: joined again out of it.)
	useEffect(() => {
		if (quad) {
			setGame(undefined);
			tried.current = undefined;
		}
	}, [quad]);
	// (The teams in the last one it was on.)
	const teams = useRef<{ gid: number; tid: number }>(undefined);
	// (Tapped before the picture was up.)
	const wanted = useRef<number | undefined>(undefined);
	const tried = useRef<number | undefined>(undefined);
	// (Tapped on another page, on the way here.)
	useEffect(() => {
		if (here && watching && watchedHere.wanted !== undefined) {
			wanted.current = watchedHere.wanted;
			setGid(watchedHere.wanted);
			watchedHere.wanted = undefined;
		}
	}, [here, watching]);
	const watchingRef = useRef(watching);
	watchingRef.current = watching;

	const cut = useCallback(
		(to: number) => {
			director.cut(to, Date.now());
			setGid(to);
		},
		[director],
	);

	const reload = useCallback(async () => {
		const data = await toWorker("main", "followedLiveGame", undefined);
		if (data && watchingRef.current) {
			// (At once: the game, and that it is being watched and where it is.)
			flushSync(() => {
				if (data.watch) {
					localActions.update({ mpLiveBroadcast: data.watch });
				}
				setGame(data.game as View<"liveGame">);
			});
			return data.gid;
		}
	}, []);

	const go = useCallback(
		async (to: number, quiet: boolean) => {
			if (going.current) {
				return;
			}
			going.current = true;
			try {
				const there = await toWorker(
					"main",
					quiet ? "hopLiveGame" : "watchLiveBroadcast",
					to,
				);
				if (there) {
					director.loaded(to);
					cut(to);
				} else {
					director.failed(to, Date.now());
				}
			} catch (error) {
				console.error("Live games: couldn't go to a game", error);
				director.failed(to, Date.now());
			} finally {
				going.current = false;
			}
		},
		[cut, director],
	);
	// (Out of it first: as followed, it's where this device already is.)
	const again = useCallback(
		async (to: number) => {
			going.current = true;
			try {
				await toWorker("main", "leaveLiveBroadcast", to);
			} finally {
				going.current = false;
			}
			await go(to, true);
		},
		[go],
	);

	// The picture up: the worker plays what's joined in it.
	useEffect(() => {
		if (!watching) {
			return;
		}
		const show = async (gid: number) => {
			if (isCollegeGid(gid) !== college) {
				// (The other level's: on its own today.)
				watchHere(gid);
				return false;
			}
			return (await reload()) === gid && watchedHere.show === show;
		};
		watchedHere.show = show;
		toWorker("main", "setAllLiveOpen", true);
		return () => {
			if (watchedHere.show === show) {
				watchedHere.show = undefined;
			}
			setGame(undefined);
			setAuto(true);
			tried.current = undefined;
			setWatchedNext(undefined);
			setNextUp(undefined);
			toWorker("main", "setAllLiveOpen", false);
		};
	}, [college, reload, watching]);

	useEffect(() => {
		if (!here) {
			return;
		}
		let built = "";
		let noneSince: number | undefined;
		let noPictureSince: number | undefined;
		const buildAhead = (
			games: { gid: number; heat: number }[],
			on: number | undefined,
			beside: readonly number[],
		) => {
			const key = `${on} ${beside.join(",")} ${games.length}`;
			if (key === built) {
				return;
			}
			built = key;
			const rank = (gid: number) =>
				gid === on ? 0 : beside.includes(gid) ? 1 : 2;
			setWatchedNext(
				games
					.toSorted((a, b) => rank(a.gid) - rank(b.gid) || b.heat - a.heat)
					.map(({ gid }) => gid),
			);
		};
		const look = () => {
			const state = local.getState();
			const { ownLiveSim } = state;
			const mpLiveGames = liveOfLevel(state.mpLiveGames, college);
			const mpLiveBroadcast =
				state.mpLiveBroadcast &&
				isCollegeGid(state.mpLiveBroadcast.gid) === college
					? state.mpLiveBroadcast
					: undefined;
			// (One of its own playing: leaving it would end it.)
			if (
				going.current ||
				ownLiveSim ||
				document.visibilityState !== "visible"
			) {
				return;
			}
			const now = Date.now();
			if (mpLiveGames.length === 0) {
				noneSince ??= now;
				if (now - noneSince >= LAST_MS) {
					setGame(undefined);
					setGid(undefined);
				}
				return;
			}
			noneSince = undefined;
			if (watching && mpLiveBroadcast?.active) {
				cut(mpLiveBroadcast.gid);
			}
			const tid = mpLiveGames.find((game) => game.gid === shownRef.current)
				?.tids?.[0];
			if (tid !== undefined) {
				teams.current = { gid: shownRef.current!, tid };
			}
			const games = mpLiveGames.map((game) => ({
				gid: game.gid,
				heat: heatOf(game),
				onBreak: onBreak(game),
			}));
			if (!watching) {
				const next = director.next(games, now, {
					playing: false,
					stay: !autoRef.current,
				});
				if (next !== undefined) {
					setAuto(true);
					cut(next);
				}
				// (The one shown is the one a tap is on, and it is on till then: built
				// ahead first.)
				buildAhead(games, next ?? shownRef.current, []);
				return;
			}
			const inQuad = sidesRef.current.quadNow();
			if (!inQuad && mpLiveBroadcast?.active && !gameRef.current) {
				noPictureSince ??= now;
				if (now - noPictureSince >= NO_PICTURE_MS) {
					noPictureSince = undefined;
					void again(mpLiveBroadcast.gid);
					return;
				}
			} else {
				noPictureSince = undefined;
			}
			// The one on, those beside it, then the likeliest to be gone to:
			// built in 3D in that order, whenever there is no 3D picture up.
			const on = inQuad ? shownRef.current : mpLiveBroadcast?.gid;
			const beside = sidesRef.current.gids;
			buildAhead(games, on, beside);
			// (And going by itself, the next few with enough in hand to come up at
			// once.)
			setNextUp(
				buildFirstHere() && autoRef.current && !inQuad && on !== undefined
					? games
							.filter(({ gid }) => gid !== on)
							.sort((a, b) => b.heat - a.heat || a.gid - b.gid)
							.slice(0, NEXT_UP)
							.map(({ gid }) => gid)
					: undefined,
				on,
			);
			if (inQuad) {
				// (Joined on the way in, or from elsewhere on the page: it's there,
				// or will be, without that.)
				if (mpLiveBroadcast?.active) {
					if (mpLiveBroadcast.byName !== undefined) {
						// (A league mate's own: by itself, a moment from now.)
						return;
					}
					setGame(undefined);
					void toWorker("main", "leaveLiveBroadcast", mpLiveBroadcast.gid);
				}
				if (wanted.current !== undefined) {
					setAuto(false);
					cut(wanted.current);
					wanted.current = undefined;
					return;
				}
				// (By itself, the sound goes to the best of those in it.)
				const inIt = games.filter(({ gid }) => beside.includes(gid));
				const next = director.next(inIt.length > 0 ? inIt : games, now, {
					stay: !autoRef.current,
				});
				if (next !== undefined) {
					setAuto(true);
					cut(next);
				}
				return;
			}
			// The one tapped, or the one shown when Watch was.
			// (Once: it may not be there to be had.)
			const shown =
				on === undefined && shownRef.current !== tried.current
					? shownRef.current
					: undefined;
			const first =
				wanted.current ??
				(games.some((game) => game.gid === shown) ? shown : undefined);
			if (first !== undefined) {
				if (wanted.current !== undefined) {
					setAuto(false);
					wanted.current = undefined;
				}
				tried.current = first;
				if (first !== on) {
					void go(first, false);
				}
				return;
			}
			const next = director.next(games, now, { stay: !autoRef.current });
			if (next !== undefined) {
				// (The one stayed on is over.)
				setAuto(true);
				void go(next, true);
			}
		};
		look();
		const interval = setInterval(look, TICK_MS);
		return () => {
			clearInterval(interval);
			setWatchedNext(undefined);
		};
	}, [again, college, cut, director, go, here, watching]);

	const pick = useCallback(
		(to: number) => {
			if (!watchingRef.current) {
				wanted.current = to;
				setGid(to);
				return;
			}
			setAuto(false);
			if (sidesRef.current.quadNow()) {
				cut(to);
			} else if (local.getState().mpLiveBroadcast?.gid !== to) {
				void go(to, false);
			}
		},
		[cut, go],
	);
	const show = useCallback(
		(to: number) => {
			if (watchingRef.current) {
				pick(to);
			} else {
				setAuto(false);
				cut(to);
			}
		},
		[cut, pick],
	);
	const toPage = useCallback((to: number) => {
		// (Out of it here before into it there: this picture going is this
		// device leaving the game.)
		going.current = true;
		const { show } = watchedHere;
		watchedHere.show = undefined;
		const boxScore = gameRef.current?.initialBoxScore;
		const over =
			boxScore?.gid === to
				? { tid: boxScore.teams[0].tid, season: boxScore.season }
				: teams.current?.gid === to
					? { tid: teams.current.tid, season: local.getState().season }
					: undefined;
		setGame(undefined);
		window.requestAnimationFrame(async () => {
			await toWorker("main", "setAllLiveOpen", false);
			await toWorker("main", "leaveLiveBroadcast", to);
			if (local.getState().mpLiveGames.some((game) => game.gid === to)) {
				if (!(await toWorker("main", "watchLiveBroadcast", to))) {
					// (It couldn't be joined: still here.)
					watchedHere.show = show;
					await toWorker("main", "setAllLiveOpen", true);
				}
			} else if (over) {
				// (Over by now: its box score.)
				await realtimeUpdate([], boxUrl(undefined, over.tid, over.season, to));
			}
			going.current = false;
		});
	}, []);
	return useMemo(
		() => ({
			college,
			gid,
			game,
			auto,
			setAuto,
			pick,
			reload,
			show,
			toPage,
			big,
			sides,
		}),
		[auto, college, game, gid, pick, reload, show, sides, toPage],
	);
};

const Game = ({
	game,
	on,
	onClick,
}: {
	game: MpLiveGame;
	// The one the picture is on.
	on?: boolean;
	onClick?: () => void;
}) => {
	const { schoolInfoCache, teamInfoCache } = useLocal([
		"schoolInfoCache",
		"teamInfoCache",
	]);
	const caches = { schoolInfoCache, teamInfoCache };
	const [home, away] = game.tids ?? [];
	const story =
		home !== undefined && away !== undefined
			? liveStory(game, [
					teamInfoByTid(home, caches)?.abbrev ?? "",
					teamInfoByTid(away, caches)?.abbrev ?? "",
				])
			: undefined;
	return (
		<LiveScoreButton
			game={game}
			on={on}
			story={story ?? ""}
			onClick={onClick}
		/>
	);
};

// The night's games: tap a live one to stay on it.
export const AllLiveGames = ({
	all,
	children,
}: {
	all: AllLive;
	// The ones not live (LeagueHub/DayScores.tsx).
	children?: ReactNode;
}) => {
	const mpLiveGames = useLiveOfLevel(all.college);
	const order = useLiveOrder();
	const id = useId();
	// (One is no list.)
	const oneLive = mpLiveGames.length < 2;
	if (mpLiveGames.length === 0 || (oneLive && !children)) {
		return null;
	}
	return (
		<div className="live-all">
			<div className="live-all-head">
				<h2 className="lh-card-title">Today's games</h2>
				<div
					hidden={oneLive}
					className="form-check mb-0"
					title="Go to the best game by itself. Tap a game to stay on it."
				>
					<input
						className="form-check-input"
						type="checkbox"
						id={id}
						checked={all.auto}
						onChange={(event) => {
							all.setAuto(event.target.checked);
						}}
					/>
					<label className="form-check-label" htmlFor={id}>
						Auto switch
					</label>
				</div>
			</div>
			<div className="live-all-games" {...LIVE_LIST}>
				{inLiveOrder(mpLiveGames, order).map((game) => (
					<Game
						key={game.gid}
						game={game}
						on={game.gid === all.gid}
						onClick={() => {
							all.show(game.gid);
						}}
					/>
				))}
				{children}
			</div>
		</div>
	);
};

// The score over a picture that carries none (the 2D court, full size).
export const AllLiveScore = ({ gid }: { gid: number | undefined }) => {
	const game = useLiveGame(gid);
	return game ? (
		<div className="live-all-score">
			<Game game={game} />
		</div>
	) : null;
};
