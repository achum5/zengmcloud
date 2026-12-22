import {
	lazy,
	Suspense,
	useCallback,
	useEffect,
	useMemo,
	useRef,
	useState,
} from "react";
import { createPortal } from "react-dom";
import { clockGame } from "../../../common/clockGame.ts";
import { heatOf } from "../../../common/liveDirector.ts";
import { LiveScoreButton } from "../../components/LiveGames.tsx";
import { useLiveGame } from "../../hooks/useLiveGames.ts";
import { local } from "../../util/local.ts";
import { showLive } from "../../util/showLive.ts";
import { toWorker } from "../../util/toWorker.ts";
import { isBuiltAhead } from "./court3d/aheadAsk.ts";
import { buildFirstHere } from "./court3d/buildFirst.ts";
import { gamesAtOnce } from "./court3d/severalGames.ts";
import { whichSides } from "./whichSides.ts";

const Court3D = lazy(() => import("./court3d/Court3D.tsx"));

// THE OTHER GAMES IN 3D AT THE SAME TIME, beside the one being watched on the
// Live Games page (the owner, 2026-12-22): as many as the device may have up
// (court3d/severalGames.ts), each where the league's clock has it, no sound.
// Tap one to go to it.
//
// ON A PHONE no game is built beside another's picture (court3d/buildFirst.ts).
// So the one being watched waits, on the 2D court, till the one to go beside
// it is built too (useBuiltAhead.ts), and only one built already ever joins
// it once it is up.

export type SideGames = {
	gids: readonly number[];
	// The picture they are beside: up in 3D, or about to be.
	setUp: (up: boolean) => void;
	up: boolean;
	// Covered, that one full size: not a frame of them drawn.
	setHeld: (held: boolean) => void;
	held: boolean;
	// One that can't be shown.
	setGone: (gid: number) => void;
	// Where they are drawn, kept from one game watched to the next: the page
	// of each has a place for it (SidePlace).
	host: HTMLElement;
};

const LOOK_MS = 2000;
// One is swapped for one with far more in it no more often than this.
const SWAP_MS = 60_000;

const NONE: readonly number[] = [];

export const useSideGames = (
	open: boolean,
	on: number | undefined,
): SideGames => {
	const [gids, setGids] = useState(NONE);
	const [up, setUp] = useState(false);
	const [held, setHeld] = useState(false);
	const [host] = useState(() => document.createElement("div"));
	const now = useRef({
		gids: NONE,
		on,
		changedAt: 0,
		gone: new Set<number>(),
	});

	const look = useCallback(() => {
		const s = now.current;
		const phone = buildFirstHere() !== undefined;
		const next =
			open && on !== undefined
				? whichSides({
						was: s.gids,
						on,
						left: s.on,
						games: local
							.getState()
							.mpLiveGames.filter(
								(game) =>
									game.byName === undefined &&
									!game.gameOver &&
									!s.gone.has(game.gid),
							)
							.map((game) => ({ gid: game.gid, heat: heatOf(game) })),
						many: gamesAtOnce() - 1,
						may: (gid) => !phone || !up || isBuiltAhead(gid),
						swap: Date.now() - s.changedAt >= SWAP_MS,
					})
				: NONE;
		s.on = on;
		if (next.join(",") !== s.gids.join(",")) {
			s.gids = next;
			s.changedAt = Date.now();
			setGids(next);
		}
	}, [on, open, up]);
	useEffect(() => {
		look();
		if (open) {
			const interval = setInterval(look, LOOK_MS);
			return () => {
				clearInterval(interval);
			};
		}
	}, [look, open]);
	const setGone = useCallback(
		(gid: number) => {
			now.current.gone.add(gid);
			look();
		},
		[look],
	);
	return useMemo(
		() => ({ gids, up, setUp, held, setHeld, setGone, host }),
		[gids, up, held, setGone, host],
	);
};

type Feed = { events: any[]; initialBoxScore: any };

// (Its plays not here yet: asked for again.)
const LATER_MS = 5000;

const useFeed = (gid: number, onNone: () => void) => {
	const [feed, setFeed] = useState<Feed>();
	const onNoneRef = useRef(onNone);
	onNoneRef.current = onNone;
	useEffect(() => {
		let gone = false;
		let timer: ReturnType<typeof setTimeout> | undefined;
		const ask = async () => {
			let got: any;
			try {
				got = await toWorker("main", "getCourtFeed", gid);
			} catch (error) {
				console.error("Live Games: a game beside", error);
			}
			if (gone) {
				return;
			}
			if (got === "later") {
				timer = setTimeout(ask, LATER_MS);
			} else if (
				got?.events &&
				got.initialBoxScore &&
				clockGame(got.initialBoxScore)
			) {
				setFeed(got);
			} else {
				onNoneRef.current();
			}
		};
		void ask();
		return () => {
			gone = true;
			clearTimeout(timer);
		};
	}, [gid]);
	return feed;
};

// Its score so many events in, home first.
const ptsAt = (events: any[], cursor: number): [number, number] => {
	const pts: [number, number] = [0, 0];
	for (let i = 0; i < cursor; i++) {
		const event = events[i];
		if (event?.type === "stat" && event.s === "pts") {
			pts[event.t === 1 ? 1 : 0] += event.amt ?? 0;
		}
	}
	return pts;
};

const Picture = ({
	feed,
	held,
	onFail,
	onLive,
}: {
	feed: Feed;
	held: boolean;
	onFail: () => void;
	onLive: (live: boolean) => void;
}) => {
	const { events, initialBoxScore } = feed;
	const { gid } = initialBoxScore;
	const clock = useMemo(() => clockGame(initialBoxScore), [initialBoxScore]);
	const [cursor, setCursor] = useState(0);
	const cursorRef = useRef(cursor);
	cursorRef.current = cursor;
	useEffect(
		() => () => {
			showLive(gid, undefined);
		},
		[gid],
	);
	const next = useCallback(() => {
		setCursor((was) => Math.min(events.length, was + 1));
	}, [events]);
	const onTime = useCallback(
		(q: string, time: string) => {
			showLive(gid, { pts: ptsAt(events, cursorRef.current), q, clock: time });
		},
		[events, gid],
	);
	return (
		<Court3D
			flush
			quiet
			events={events}
			cursor={cursor}
			boxScore={initialBoxScore}
			caption={undefined}
			paused={false}
			rate={clock!.speed}
			follower={false}
			clock={clock}
			held={held}
			onLive={onLive}
			onTime={onTime}
			onReady={next}
			onJump={setCursor}
			onFail={onFail}
		/>
	);
};

const SideGame = ({
	gid,
	side,
	onPick,
}: {
	gid: number;
	side: SideGames;
	onPick: (gid: number) => void;
}) => {
	const { held, setGone, up } = side;
	const gone = useCallback(() => {
		setGone(gid);
	}, [gid, setGone]);
	const feed = useFeed(gid, gone);
	// (On a phone, only one there to be read back.)
	const [built, setBuilt] = useState(() => buildFirstHere() === undefined);
	useEffect(() => {
		if (!feed || !up || built) {
			return;
		}
		let over = false;
		void (async () => {
			const { builtHere } = await import("./court3d/ahead.ts");
			const is = await builtHere(feed.events, feed.initialBoxScore);
			if (!over) {
				if (is) {
					setBuilt(true);
				} else {
					gone();
				}
			}
		})();
		return () => {
			over = true;
		};
	}, [built, feed, gone, up]);
	const [live, setLive] = useState(false);
	const shows = !!feed && up && built;
	const game = useLiveGame(gid);
	if (!up) {
		return null;
	}
	return (
		<div className="live-side">
			{shows ? (
				<Suspense fallback={null}>
					<Picture feed={feed} held={held} onFail={gone} onLive={setLive} />
				</Suspense>
			) : null}
			{shows && live ? (
				<button
					type="button"
					className="live-side-pick"
					title={`Watch ${game?.label || "this game"} live`}
					onClick={() => {
						onPick(gid);
					}}
				/>
			) : (
				<div className="live-side-coming" data-bs-theme="dark">
					{game ? (
						<LiveScoreButton
							game={game}
							onClick={() => {
								onPick(gid);
							}}
						/>
					) : null}
				</div>
			)}
		</div>
	);
};

export const SideGames = ({
	side,
	onPick,
}: {
	side: SideGames;
	onPick: (gid: number) => void;
}) =>
	createPortal(
		side.gids.length > 0 ? (
			<div className="live-sides">
				{side.gids.map((gid) => (
					<SideGame key={gid} gid={gid} side={side} onPick={onPick} />
				))}
			</div>
		) : null,
		side.host,
	);

export const SidePlace = ({ side }: { side: SideGames }) => (
	<div
		ref={(el) => {
			el?.append(side.host);
		}}
	/>
);
