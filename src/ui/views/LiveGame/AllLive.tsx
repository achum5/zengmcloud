import {
	useCallback,
	useEffect,
	useId,
	useMemo,
	useRef,
	useState,
} from "react";
import { teamInfoByTid } from "../../../common/college.ts";
import {
	createLiveDirector,
	heatOf,
	liveStory,
	onBreak,
} from "../../../common/liveDirector.ts";
import type { MpLiveGame } from "../../../common/types.ts";
import { LiveScoreButton } from "../../components/LiveGames.tsx";
import {
	inLiveOrder,
	LIVE_LIST,
	useLiveGame,
	useLiveOrder,
} from "../../hooks/useLiveGames.ts";
import { helpers } from "../../util/helpers.ts";
import { local, useLocal } from "../../util/local.ts";
import { toWorker } from "../../util/toWorker.ts";
import { setWatchedNext } from "./court3d/aheadAsk.ts";

// THE LIVE GAMES PAGE: every game on now, and one picture that goes to
// whichever is worth watching (common/liveDirector.ts). It is the live game
// page (index.tsx) at another address, with the night's games beside the
// picture: each one gone to is joined just as a tap on its score joins it,
// so it is where every other device has it, and only ever one is on.

export type AllLive = {
	// Going from game to game by itself.
	auto: boolean;
	setAuto: (auto: boolean) => void;
	// Tapped: on this one, till it's over.
	pick: (gid: number) => void;
	// The picture full size: kept so from one game to the next.
	big: { current: boolean };
};

const TICK_MS = 1000;

export const useAllLive = (
	open: boolean,
	// The games in 3D beside it (SideGames.tsx).
	sides: readonly number[],
): AllLive | undefined => {
	const sidesRef = useRef(sides);
	sidesRef.current = sides;
	const [auto, setAuto] = useState(true);
	const autoRef = useRef(auto);
	autoRef.current = auto;
	const big = useRef(false);
	const [director] = useState(createLiveDirector);
	const going = useRef(false);

	const go = useCallback(
		async (gid: number, quiet: boolean) => {
			if (going.current) {
				return;
			}
			going.current = true;
			try {
				const there = await toWorker(
					"main",
					quiet ? "hopLiveGame" : "watchLiveBroadcast",
					gid,
				);
				if (there) {
					director.cut(gid, Date.now());
				} else {
					director.failed(gid, Date.now());
				}
			} catch (error) {
				console.error("Live Games: couldn't go to a game", error);
				director.failed(gid, Date.now());
			} finally {
				going.current = false;
			}
		},
		[director],
	);

	useEffect(() => {
		if (!open) {
			return;
		}
		toWorker("main", "setAllLiveOpen", true);
		let built = "";
		const look = () => {
			const { mpLiveGames, mpLiveBroadcast, ownLiveSim } = local.getState();
			// (One of its own playing: leaving it would end it.)
			if (
				going.current ||
				ownLiveSim ||
				document.visibilityState !== "visible"
			) {
				return;
			}
			const now = Date.now();
			if (mpLiveBroadcast?.active) {
				director.cut(mpLiveBroadcast.gid, now);
			}
			const games = mpLiveGames.map((game) => ({
				gid: game.gid,
				heat: heatOf(game),
				onBreak: onBreak(game),
			}));
			// The one on, those beside it, then the likeliest to be gone to:
			// built in 3D in that order, whenever there is no 3D picture up.
			const on = mpLiveBroadcast?.gid;
			const beside = sidesRef.current;
			const rank = (gid: number) =>
				gid === on ? 0 : beside.includes(gid) ? 1 : 2;
			const key = `${on} ${beside.join(",")} ${games.length}`;
			if (key !== built) {
				built = key;
				setWatchedNext(
					games
						.toSorted((a, b) => rank(a.gid) - rank(b.gid) || b.heat - a.heat)
						.map(({ gid }) => gid),
				);
			}
			const next = director.next(games, now, !autoRef.current);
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
			toWorker("main", "setAllLiveOpen", false);
		};
	}, [director, go, open]);

	const pick = useCallback(
		(gid: number) => {
			setAuto(false);
			if (local.getState().mpLiveBroadcast?.gid !== gid) {
				void go(gid, false);
			}
		},
		[go],
	);
	const all = useMemo(() => ({ auto, setAuto, pick, big }), [auto, pick]);
	return open ? all : undefined;
};

const Game = ({
	game,
	onClick,
}: {
	game: MpLiveGame;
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
	return <LiveScoreButton game={game} story={story ?? ""} onClick={onClick} />;
};

// The night's games: tap one to stay on it.
export const AllLiveGames = ({ all }: { all: AllLive }) => {
	const { mpLiveGames } = useLocal(["mpLiveGames"]);
	const order = useLiveOrder();
	const id = useId();
	if (mpLiveGames.length === 0) {
		return null;
	}
	return (
		<div className="live-all">
			<div className="live-all-head">
				<h2>Live Games</h2>
				<div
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
						onClick={() => {
							all.pick(game.gid);
						}}
					/>
				))}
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

// Before the first of them is on, and on a night with none.
export const NoneLive = () => {
	const { mpLiveGames } = useLocal(["mpLiveGames"]);
	return mpLiveGames.length > 0 ? (
		<p>Loading...</p>
	) : (
		<p>
			No games are live right now.{" "}
			<a href={helpers.leagueUrl(["daily_schedule"])}>Daily Schedule</a>
		</p>
	);
};
