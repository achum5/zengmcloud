import {
	lazy,
	Suspense,
	useCallback,
	useEffect,
	useLayoutEffect,
	useMemo,
	useRef,
	useState,
	type CSSProperties,
} from "react";
import { clockGame } from "../../../common/clockGame.ts";
import { heatOf } from "../../../common/liveDirector.ts";
import { LiveScoreButton } from "../../components/LiveGames.tsx";
import {
	FULL_SIZE,
	FullSizeButton,
	useControlsUp,
	useFullSize,
} from "../../components/pictureControls.tsx";
import { useLiveGame } from "../../hooks/useLiveGames.ts";
import { helpers } from "../../util/helpers.ts";
import { local } from "../../util/local.ts";
import processLiveGameEvents from "../../util/processLiveGameEvents.basketball.tsx";
import { safeLocalStorage } from "../../util/safeLocalStorage.ts";
import { showLive } from "../../util/showLive.ts";
import { toWorker } from "../../util/toWorker.ts";
import { isBuiltAhead } from "./court3d/aheadAsk.ts";
import { buildFirstHere } from "./court3d/buildFirst.ts";
import { gamesAtOnce } from "./court3d/severalGames.ts";
import { SOUND_SHOWN } from "./court3d/sound/setting.ts";
import SoundButton from "./court3d/sound/SoundButton.tsx";
import { QUAD_GAP, quadCell } from "./quadCell.ts";
import {
	whichInQuad,
	whichSides,
	type SideGame as Side,
} from "./whichSides.ts";

const Court3D = lazy(() => import("./court3d/Court3D.tsx"));

// THE OTHER GAMES IN 3D AT THE SAME TIME, under the one being watched on
// today's page (the owner, 2026-12-22): as many as the device may have up
// (court3d/severalGames.ts), each where the league's clock has it, no sound.
// Tap one to go to it.
//
// OR A QUAD BOX of them (the owner, 2026-12-22), on a computer that asks for
// it: up to four, all of a size, none of them in front. Tap one for its sound.
//
// ON A PHONE no game is built beside another's picture (court3d/buildFirst.ts).
// So the one being watched waits, on the 2D court, till the one to go beside
// it is built too (useBuiltAhead.ts), and only one built already ever joins
// it once it is up.

export type SideGames = {
	gids: readonly number[];
	// All of a size, the one watched among them - or it alone in front.
	quad: boolean;
	// The same, asked for this moment (it's drawn so a moment later).
	quadNow: () => boolean;
	// Whether there is that choice, and what was chosen.
	quadCan: boolean;
	setQuad: (quad: boolean) => void;
	// The picture they are beside: up in 3D, or about to be.
	setUp: (up: boolean) => void;
	up: boolean;
	// Covered, that one full size: not a frame of them drawn.
	setHeld: (held: boolean) => void;
	held: boolean;
	// One that can't be shown.
	setGone: (gid: number) => void;
};

const LOOK_MS = 2000;
// One is swapped for one with far more in it no more often than this.
const SWAP_MS = 60_000;
// A final stays up this long.
const LAST_MS = 8000;
const QUAD = 4;

// (Kept on this device.)
const QUAD_KEY = "liveGamesQuad";

const NONE: readonly number[] = [];

export const useSideGames = ({
	open,
	on,
	chosen,
}: {
	open: boolean;
	// The game in the picture they are beside.
	on: number | undefined;
	// The one it is, or will be, on - in the quad box, the one with the sound.
	chosen: number | undefined;
}): SideGames => {
	const [gids, setGids] = useState(NONE);
	const [quad, setQuad] = useState(false);
	const [quadCan, setQuadCan] = useState(false);
	const [wanted, setWanted] = useState(
		() => safeLocalStorage.getItem(QUAD_KEY) === "1",
	);
	const [up, setUp] = useState(false);
	const [held, setHeld] = useState(false);
	const now = useRef({
		gids: NONE,
		on,
		quad: false,
		changedAt: 0,
		gone: new Set<number>(),
		overAt: new Map<number, number>(),
	});

	// Those that can be up in 3D without being joined: on the league's clock,
	// and those up that were till a moment ago.
	const readGames = useCallback((): Side[] => {
		const { gids, gone, overAt } = now.current;
		const games = local
			.getState()
			.mpLiveGames.filter(
				(game) =>
					game.byName === undefined && !game.gameOver && !gone.has(game.gid),
			)
			.map((game) => ({ gid: game.gid, heat: heatOf(game) }));
		for (const gid of overAt.keys()) {
			if (!gids.includes(gid)) {
				overAt.delete(gid);
			}
		}
		for (const gid of gids) {
			if (gone.has(gid) || games.some((game) => game.gid === gid)) {
				overAt.delete(gid);
				continue;
			}
			if (!overAt.has(gid)) {
				overAt.set(gid, Date.now());
			}
			if (Date.now() - overAt.get(gid)! < LAST_MS) {
				games.push({ gid, heat: Infinity });
			}
		}
		return games;
	}, []);
	const canNow = useCallback(
		(games: readonly Side[]) =>
			open &&
			gamesAtOnce() >= QUAD &&
			games.length > 1 &&
			// (A league mate's own game is watched along with them, by itself.)
			!local
				.getState()
				.mpLiveGames.some(
					(game) => game.gid === chosen && game.byName !== undefined,
				),
		[chosen, open],
	);
	const quadNow = useCallback(
		() => wanted && canNow(readGames()),
		[canNow, readGames, wanted],
	);

	const look = useCallback(() => {
		const s = now.current;
		const phone = buildFirstHere() !== undefined;
		const games = readGames();
		const can = canNow(games);
		const isQuad = can && wanted;
		// (From one to the other, each stays up.)
		let was = s.gids;
		if (isQuad && !s.quad && on !== undefined) {
			was = [on, ...was];
		} else if (!isQuad && s.quad) {
			was = was.filter((gid) => gid !== on);
		}
		s.quad = isQuad;
		setQuad(isQuad);
		setQuadCan(can);
		const swap = Date.now() - s.changedAt >= SWAP_MS;
		let next = NONE;
		if (isQuad) {
			next = whichInQuad({ was, on: chosen, games, many: QUAD, swap });
		} else if (open && on !== undefined) {
			next = whichSides({
				was,
				on,
				left: s.on,
				games,
				many: gamesAtOnce() - 1,
				may: (gid) => !phone || !up || isBuiltAhead(gid),
				swap,
			});
		}
		s.on = on;
		if (next.join(",") !== s.gids.join(",")) {
			s.gids = next;
			s.changedAt = Date.now();
			setGids(next);
		}
	}, [canNow, chosen, on, open, readGames, up, wanted]);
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
	const choose = useCallback((to: boolean) => {
		safeLocalStorage.setItem(QUAD_KEY, to ? "1" : "0");
		setWanted(to);
	}, []);
	return useMemo(
		() => ({
			gids,
			quad,
			quadNow,
			quadCan,
			setQuad: choose,
			up: quad || up,
			setUp,
			held: held && !quad,
			setHeld,
			setGone,
		}),
		[choose, gids, held, quad, quadCan, quadNow, setGone, up],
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

// ITS BOX SCORE AS FAR AS ITS PICTURE IS, a line of its play-by-play at a time
// (the way index.tsx runs the one being watched): what its score bug says.
// How many of its events are in.
const makeRun = ({ events, initialBoxScore }: Feed) => {
	const left = events.slice();
	const boxScore = helpers.deepCopy(initialBoxScore);
	let overtimes = 0;
	let quarters: string[] = [];
	const cursor = () => events.length - left.length;
	const line = () => {
		({ overtimes, quarters } = processLiveGameEvents({
			events: left,
			boxScore,
			overtimes,
			quarters,
		}));
	};
	return {
		boxScore,
		next: () => {
			line();
			return cursor();
		},
		to: (target: number) => {
			while (left.length > 0 && cursor() < target) {
				line();
			}
			return cursor();
		},
	};
};

const Picture = ({
	feed,
	held,
	live,
	onFail,
	onLive,
	quiet,
}: {
	feed: Feed;
	held: boolean;
	// Its picture up, and where the clock is.
	live: boolean;
	onFail: () => void;
	onLive: (live: boolean) => void;
	quiet: boolean;
}) => {
	const { events, initialBoxScore } = feed;
	const { gid } = initialBoxScore;
	const clock = useMemo(() => clockGame(initialBoxScore), [initialBoxScore]);
	const [run] = useState(() => makeRun(feed));
	const { boxScore } = run;
	const [cursor, setCursor] = useState(0);
	const liveRef = useRef(live);
	liveRef.current = live;
	useEffect(() => {
		if (live) {
			return () => {
				showLive(gid, undefined);
			};
		}
	}, [gid, live]);
	const onTime = useCallback(
		(q: string, time: string) => {
			if (liveRef.current) {
				showLive(gid, {
					pts: [boxScore.teams[0].pts, boxScore.teams[1].pts],
					q,
					clock: time,
				});
			}
		},
		[boxScore, gid],
	);
	return (
		<Court3D
			flush
			quiet={quiet}
			events={events}
			cursor={cursor}
			boxScore={boxScore}
			caption={undefined}
			paused={false}
			rate={clock!.speed}
			follower={false}
			clock={clock}
			held={held}
			onLive={onLive}
			onTime={onTime}
			onReady={() => {
				setCursor(run.next());
			}}
			onJump={(target) => {
				setCursor(run.to(target));
			}}
			onFail={onFail}
		/>
	);
};

const SideGame = ({
	gid,
	on,
	side,
	style,
	onPick,
}: {
	gid: number;
	// In the quad box, the one with the sound.
	on: boolean;
	side: SideGames;
	style: CSSProperties | undefined;
	onPick: (gid: number) => void;
}) => {
	const { held, quad, setGone } = side;
	const gone = useCallback(() => {
		setGone(gid);
	}, [gid, setGone]);
	const feed = useFeed(gid, gone);
	// (On a computer, up once, it stays: the one it's beside may be on its way.)
	const phone = buildFirstHere() !== undefined;
	const [wasUp, setWasUp] = useState(false);
	const up = side.up || (wasUp && !phone);
	useEffect(() => {
		if (side.up) {
			setWasUp(true);
		}
	}, [side.up]);
	// (On a phone, only one there to be read back.)
	const [built, setBuilt] = useState(!phone);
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
	const title = quad ? game?.label : `Watch ${game?.label || "this game"} live`;
	return (
		<div className={on ? "live-side live-side-on" : "live-side"} style={style}>
			{shows ? (
				<Suspense fallback={null}>
					<Picture
						feed={feed}
						held={held}
						live={live}
						onFail={gone}
						onLive={setLive}
						quiet={!on}
					/>
				</Suspense>
			) : null}
			{shows && live ? (
				<button
					type="button"
					className="live-side-pick"
					title={title}
					aria-label={title}
					aria-pressed={quad ? on : undefined}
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

// Each one's size in the quad box: in the room `box` has, or the window's.
const useQuadCell = (
	box: HTMLElement | null,
	n: number,
	quad: boolean,
	big: boolean,
) => {
	const [room, setRoom] = useState<{ width: number; height?: number }>();
	useLayoutEffect(() => {
		if (!box || !quad) {
			setRoom(undefined);
			return;
		}
		const measure = () => {
			setRoom(
				big
					? { width: window.innerWidth, height: window.innerHeight }
					: { width: box.clientWidth },
			);
		};
		measure();
		const sized = new ResizeObserver(measure);
		sized.observe(box);
		window.addEventListener("resize", measure);
		return () => {
			sized.disconnect();
			window.removeEventListener("resize", measure);
		};
	}, [big, box, quad]);
	return room && quad ? quadCell({ n, ...room }) : undefined;
};

// (In their places from the first, the scores in them till they are up. From
// one layout to the other, those in both stay up.)
export const SideGames = ({
	big: bigRef,
	chosen,
	side,
	onPick,
}: {
	// The picture full size: kept so, whichever it is.
	big: { current: boolean };
	chosen: number | undefined;
	side: SideGames;
	onPick: (gid: number) => void;
}) => {
	const { gids, quad } = side;
	const [outer, setOuter] = useState<HTMLDivElement | null>(null);
	const rootRef = useRef<HTMLDivElement | null>(null);
	const { big, open, close } = useFullSize(rootRef);
	const cell = useQuadCell(outer, gids.length, quad, big);
	const controls = useControlsUp(false);
	// (Full size, the page under it keeps its place.)
	const [height, setHeight] = useState<number | undefined>();
	const toBig = (to: boolean) => {
		bigRef.current = to;
		setHeight(outer?.offsetHeight);
		(to ? open : close)();
	};
	const toBigRef = useRef(toBig);
	toBigRef.current = toBig;
	useEffect(() => {
		if (quad) {
			if (bigRef.current) {
				toBigRef.current(true);
			}
			return () => {
				close();
			};
		}
		// eslint-disable-next-line react-hooks/exhaustive-deps
	}, [quad]);
	const wasBig = useRef(big);
	useEffect(() => {
		// (Out of it by the keyboard.)
		if (quad && wasBig.current && !big) {
			bigRef.current = false;
		}
		wasBig.current = big;
	}, [big, bigRef, quad]);
	if (gids.length === 0) {
		return null;
	}
	return (
		<div ref={setOuter} style={big ? { height } : undefined}>
			<div ref={rootRef} style={big ? FULL_SIZE : undefined}>
				<div
					className={quad ? "live-quad" : "live-sides"}
					style={cell ? { width: 2 * cell.width + QUAD_GAP } : undefined}
					onPointerMove={quad ? controls.wake : undefined}
					onPointerDown={quad ? controls.wake : undefined}
				>
					{gids.map((gid) => (
						<SideGame
							key={gid}
							gid={gid}
							on={quad && gid === chosen}
							side={side}
							style={
								cell
									? { width: cell.width, aspectRatio: cell.ratio }
									: undefined
							}
							onPick={onPick}
						/>
					))}
					{quad ? (
						<div
							{...controls.controls}
							className="gamecast-controls d-flex align-items-center gap-1"
							style={controls.hidden}
						>
							{SOUND_SHOWN ? (
								<SoundButton className="btn btn-sm btn-light-bordered" />
							) : null}
							<FullSizeButton
								big={big}
								open={() => {
									toBig(true);
								}}
								close={() => {
									toBig(false);
								}}
							/>
						</div>
					) : null}
				</div>
			</div>
		</div>
	);
};

const LAYOUTS = [
	{
		quad: false,
		title: "One big game",
		path: "M1 1h14v8H1zM1 11h4v4H1zM6 11h4v4H6zM11 11h4v4h-4z",
	},
	{
		quad: true,
		title: "Quad box",
		path: "M1 1h6.5v6.5H1zM8.5 1H15v6.5H8.5zM1 8.5h6.5V15H1zM8.5 8.5H15V15H8.5z",
	},
];

export const LayoutButtons = ({ side }: { side: SideGames }) =>
	side.quadCan ? (
		<div className="btn-group btn-group-sm" role="group">
			{LAYOUTS.map(({ quad, title, path }) => (
				<button
					key={title}
					type="button"
					className={
						quad === side.quad ? "btn btn-secondary" : "btn btn-light-bordered"
					}
					title={title}
					aria-label={title}
					aria-pressed={quad === side.quad}
					onClick={() => {
						side.setQuad(quad);
					}}
				>
					<svg
						aria-hidden
						viewBox="0 0 16 16"
						width="16"
						height="16"
						fill="currentColor"
						style={{ display: "block" }}
					>
						<path d={path} />
					</svg>
				</button>
			))}
		</div>
	) : null;
