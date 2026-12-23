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
	type ReactNode,
} from "react";
import { clockGame } from "../../../common/clockGame.ts";
import { heatOf } from "../../../common/liveDirector.ts";
import { LiveScoreButton } from "../../components/LiveGames.tsx";
import {
	FULL_SIZE,
	FullSizeButton,
	InFullSize,
	useControlsUp,
	useFullSize,
} from "../../components/pictureControls.tsx";
import { Watchers } from "../../components/Watchers.tsx";
import { liveOfLevel, useLiveGame } from "../../hooks/useLiveGames.ts";
import { useOnScreen } from "../../util/gamesOnScreen.ts";
import { helpers } from "../../util/helpers.ts";
import { liveGameOver } from "../../util/liveGameOver.ts";
import { local, useLocal } from "../../util/local.ts";
import { usePictureOver } from "../../util/pictureOver.ts";
import processLiveGameEvents from "../../util/processLiveGameEvents.basketball.tsx";
import { safeLocalStorage } from "../../util/safeLocalStorage.ts";
import { showLive } from "../../util/showLive.ts";
import { toWorker } from "../../util/toWorker.ts";
import { broadcastOf } from "./broadcastPicks.ts";
import { OwnPicture } from "./court3d/bugScale.ts";
import { isBuiltAhead } from "./court3d/aheadAsk.ts";
import { buildFirstHere } from "./court3d/buildFirst.ts";
import { gamesAtOnce } from "./court3d/severalGames.ts";
import { SOUND_SHOWN } from "./court3d/sound/setting.ts";
import SoundButton from "./court3d/sound/SoundButton.tsx";
import { focusCells, QUAD_GAP, quadCell, type FocusCells } from "./quadCell.ts";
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
// OR THE ONE alone, as ever.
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
	// How they are laid out, and could be: none, nothing to choose.
	layout: Layout;
	layouts: readonly Layout[];
	setLayout: (layout: Layout) => void;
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
type Layout = "one" | "several" | "quad";
const LAYOUT_KEY = "liveGamesLayout";
const layoutHere = (): Layout => {
	const kept = safeLocalStorage.getItem(LAYOUT_KEY);
	return kept === "one" || kept === "quad" ? kept : "several";
};

const NONE: readonly number[] = [];
const NO_LAYOUTS: readonly Layout[] = [];
const LAYOUTS_ONE: readonly Layout[] = ["one", "several"];
const LAYOUTS_ALL: readonly Layout[] = ["one", "several", "quad"];

export const useSideGames = ({
	college,
	open,
	on,
	chosen,
}: {
	// Today's page is the colleges'.
	college: boolean;
	open: boolean;
	// The game in the picture they are beside.
	on: number | undefined;
	// The one it is, or will be, on - in the quad box, the one with the sound.
	chosen: number | undefined;
}): SideGames => {
	const [gids, setGids] = useState(NONE);
	const [quad, setQuad] = useState(false);
	const [layouts, setLayouts] = useState(NO_LAYOUTS);
	const [layout, setLayout] = useState(layoutHere);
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
		const games = liveOfLevel(local.getState().mpLiveGames, college)
			.filter(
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
	}, [college]);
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
		() => layout === "quad" && canNow(readGames()),
		[canNow, layout, readGames],
	);

	const look = useCallback(() => {
		const s = now.current;
		const phone = buildFirstHere() !== undefined;
		const games = readGames();
		const can = canNow(games);
		const isQuad = can && layout === "quad";
		// (From one to the other, each stays up.)
		let was = s.gids;
		if (isQuad && !s.quad && on !== undefined) {
			was = [on, ...was];
		} else if (!isQuad && s.quad) {
			was = was.filter((gid) => gid !== on);
		}
		s.quad = isQuad;
		setQuad(isQuad);
		setLayouts(
			can
				? LAYOUTS_ALL
				: open && gamesAtOnce() > 1 && games.some((game) => game.gid !== on)
					? LAYOUTS_ONE
					: NO_LAYOUTS,
		);
		const swap = Date.now() - s.changedAt >= SWAP_MS;
		let next = NONE;
		if (isQuad) {
			next = whichInQuad({ was, on: chosen, games, many: QUAD, swap });
		} else if (open && on !== undefined && layout !== "one") {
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
	}, [canNow, chosen, layout, on, open, readGames, up]);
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
	const choose = useCallback((to: Layout) => {
		safeLocalStorage.setItem(LAYOUT_KEY, to);
		setLayout(to);
	}, []);
	return useMemo(
		() => ({
			gids,
			quad,
			quadNow,
			// (No quad box to be had just now: the one it falls back to.)
			layout: quad ? "quad" : layout === "quad" ? "several" : layout,
			layouts,
			setLayout: choose,
			up: quad || up,
			setUp,
			held: held && !quad,
			setHeld,
			setGone,
		}),
		[choose, gids, held, layout, layouts, quad, quadNow, setGone, up],
	);
};

// (Just what the big picture gets: see the worker's loadLiveGame.)
type Feed = { events: any[]; initialBoxScore: any; otl: boolean };

// (Its plays not here yet: asked for again.)
const LATER_MS = 5000;

export const useFeed = (gid: number, onNone: () => void) => {
	const [feed, setFeed] = useState<Feed>();
	const onNoneRef = useRef(onNone);
	onNoneRef.current = onNone;
	useEffect(() => {
		let gone = false;
		let timer: ReturnType<typeof setTimeout> | undefined;
		const ask = async () => {
			let got: any;
			try {
				got = await toWorker("main", "getLiveGame", gid);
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
const makeRun = ({ events, initialBoxScore, otl }: Feed) => {
	const left = events.slice();
	const boxScore = helpers.deepCopy(initialBoxScore);
	let overtimes = 0;
	let quarters: string[] = [];
	const cursor = () => events.length - left.length;
	const said: { text?: ReactNode; t?: 0 | 1 } = {};
	const line = () => {
		const out = processLiveGameEvents({
			events: left,
			boxScore,
			overtimes,
			quarters,
		});
		({ overtimes, quarters } = out);
		if (out.text !== undefined) {
			said.text = out.text;
			said.t = out.t;
		}
		if (left.length === 0 && !boxScore.gameOver) {
			liveGameOver(boxScore, otl);
		}
	};
	return {
		boxScore,
		// The last play, in words.
		said,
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

export const Picture = ({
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
	const { boxScore, said } = run;
	// (Its words over the picture where the big one has them.)
	const { gamecastLayout, refreshedLook } = useLocal([
		"gamecastLayout",
		"refreshedLook",
	]);
	const captioned = !gamecastLayout && !refreshedLook;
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
			beside
			quiet={quiet}
			events={events}
			cursor={cursor}
			boxScore={boxScore}
			scoreBug={broadcastOf(boxScore)?.scoreBug}
			caption={captioned ? said.text : undefined}
			captionT={captioned ? said.t : undefined}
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
	const { quad, setGone } = side;
	const covered = usePictureOver();
	const held = side.held || covered;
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
	useOnScreen(shows && live && !held ? gid : undefined);
	const ref = useRef<HTMLDivElement | null>(null);
	const [width, setWidth] = useState<number | undefined>();
	useLayoutEffect(() => {
		const el = ref.current!;
		const measure = () => {
			setWidth(el.clientWidth);
		};
		measure();
		const sized = new ResizeObserver(measure);
		sized.observe(el);
		return () => {
			sized.disconnect();
		};
	}, []);
	const game = useLiveGame(gid);
	const title = quad ? game?.label : `Watch ${game?.label || "this game"} live`;
	return (
		<div
			ref={ref}
			className={on ? "live-side live-side-on" : "live-side"}
			style={style}
		>
			{shows ? (
				<Suspense fallback={null}>
					<OwnPicture.Provider value={width}>
						<Picture
							feed={feed}
							held={held}
							live={live && !covered}
							onFail={gone}
							onLive={setLive}
							quiet={!on || covered}
						/>
					</OwnPicture.Provider>
				</Suspense>
			) : null}
			{shows && live ? <Watchers className="watchers-over" gid={gid} /> : null}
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

// (In their places from the first, the scores in them till they are up. From
// one layout to the other, those in both stay up.)
export const SideGames = ({
	chosen,
	view,
	onPick,
}: {
	chosen: number | undefined;
	view: MultiView;
	onPick: (gid: number) => void;
}) => {
	const { cells, side } = view;
	const { gids, quad } = side;
	if (gids.length === 0) {
		return null;
	}
	const cell = cells?.side;
	return (
		<div
			className={quad ? "live-quad" : cells ? undefined : "live-sides"}
			style={
				cells === undefined
					? undefined
					: quad
						? { width: 2 * cells.side.width + QUAD_GAP }
						: {
								display: "flex",
								flexDirection: cells.way === "row" ? "row" : "column",
								gap: QUAD_GAP,
							}
			}
		>
			{gids.map((gid) => (
				<SideGame
					key={gid}
					gid={gid}
					on={quad && gid === chosen}
					side={side}
					style={
						cell ? { width: cell.width, aspectRatio: cell.ratio } : undefined
					}
					onPick={onPick}
				/>
			))}
		</div>
	);
};

// ALL OF THEM TOGETHER - the big one and those with it, or the quad box - and
// the whole of it full size (the owner, 2026-12-22).
export type MultiView = {
	side: SideGames;
	full: boolean;
	setFull: (full: boolean) => void;
	// How big each is: undefined, as the page has room.
	cells: (Partial<FocusCells> & Pick<FocusCells, "side">) | undefined;
	setOuter: (outer: HTMLElement | null) => void;
	rootRef: { current: HTMLDivElement | null };
	height: number | undefined;
};

export const useMultiView = (
	side: SideGames,
	// The big one is full size by itself (see AllLive.tsx).
	bigRef: { current: boolean },
): MultiView => {
	const { quad } = side;
	const n = side.gids.length;
	const [outer, setOuter] = useState<HTMLElement | null>(null);
	const rootRef = useRef<HTMLDivElement | null>(null);
	const { big: full, open, close } = useFullSize(rootRef);
	// (Full size, the page under it keeps its place.)
	const [height, setHeight] = useState<number | undefined>();
	const setFull = (to: boolean) => {
		setHeight(outer?.offsetHeight);
		(to ? open : close)();
	};
	const setFullRef = useRef(setFull);
	setFullRef.current = setFull;
	useEffect(() => {
		if (!outer) {
			setFullRef.current(false);
		} else if (quad && bigRef.current) {
			bigRef.current = false;
			setFullRef.current(true);
		}
	}, [bigRef, outer, quad]);

	const sized = full || quad;
	const [room, setRoom] = useState<{ width: number; height?: number }>();
	useLayoutEffect(() => {
		if (!outer || !sized) {
			setRoom(undefined);
			return;
		}
		const measure = () => {
			setRoom(
				full
					? { width: window.innerWidth, height: window.innerHeight }
					: { width: outer.clientWidth },
			);
		};
		measure();
		const observer = new ResizeObserver(measure);
		observer.observe(outer);
		window.addEventListener("resize", measure);
		return () => {
			observer.disconnect();
			window.removeEventListener("resize", measure);
		};
	}, [full, outer, sized]);
	const cells = useMemo(() => {
		if (room && quad) {
			return { side: quadCell({ n, ...room }) };
		}
		if (room?.height !== undefined) {
			return focusCells({ n, width: room.width, height: room.height });
		}
	}, [n, quad, room]);
	return { side, full, setFull, cells, setOuter, rootRef, height };
};

export const MultiViewBox = ({
	view,
	picture,
	children,
}: {
	view: MultiView;
	// The big one: none in the quad box.
	picture: ReactNode;
	children: ReactNode;
}) => {
	const { side, full, setFull, cells, setOuter, rootRef, height } = view;
	const { quad } = side;
	const controls = useControlsUp(false);
	// (On the page the big one has its own, and the rest none.)
	const controlled = full || (quad && side.gids.length > 0);
	return (
		<div ref={setOuter} style={full ? { height } : undefined}>
			<div
				ref={rootRef}
				className="live-multi"
				style={full ? FULL_SIZE : undefined}
				onPointerMove={controlled ? controls.wake : undefined}
				onPointerDown={controlled ? controls.wake : undefined}
			>
				<div
					style={
						full
							? {
									display: "flex",
									flexDirection: cells?.way === "beside" ? "row" : "column",
									alignItems: "center",
									gap: QUAD_GAP,
								}
							: undefined
					}
				>
					{picture ? (
						<div style={{ width: cells?.big?.width }}>
							<InFullSize.Provider value={full}>{picture}</InFullSize.Provider>
						</div>
					) : null}
					{children}
				</div>
				{controlled ? (
					<div
						{...controls.controls}
						className={
							full
								? "gamecast-controls live-multi-controls d-flex align-items-center gap-1"
								: "gamecast-controls d-flex align-items-center gap-1"
						}
						style={controls.hidden}
					>
						{full ? <LayoutButtons side={side} /> : null}
						{quad && SOUND_SHOWN ? (
							<SoundButton className="btn btn-sm btn-light-bordered" />
						) : null}
						<FullSizeButton
							big={full}
							open={() => {
								setFull(true);
							}}
							close={() => {
								setFull(false);
							}}
						/>
					</div>
				) : null}
			</div>
		</div>
	);
};

// The way in, under them: up all the while.
export const MultiViewButton = ({ view }: { view: MultiView }) =>
	view.side.layouts.length > 0 ? (
		<FullSizeButton
			big={view.full}
			label="Full screen"
			open={() => {
				view.setFull(true);
			}}
			close={() => {
				view.setFull(false);
			}}
		/>
	) : null;

const LAYOUTS: Record<Layout, { title: string; path: string }> = {
	one: {
		title: "One game",
		path: "M1 2h14v12H1z",
	},
	several: {
		title: "One big game and others",
		path: "M1 1h14v8H1zM1 11h4v4H1zM6 11h4v4H6zM11 11h4v4h-4z",
	},
	quad: {
		title: "Quad box",
		path: "M1 1h6.5v6.5H1zM8.5 1H15v6.5H8.5zM1 8.5h6.5V15H1zM8.5 8.5H15V15H8.5z",
	},
};

export const LayoutButtons = ({ side }: { side: SideGames }) =>
	side.layouts.length > 0 ? (
		<div className="btn-group btn-group-sm" role="group">
			{side.layouts.map((layout) => {
				const { title, path } = LAYOUTS[layout];
				const on = layout === side.layout;
				return (
					<button
						key={layout}
						type="button"
						className={on ? "btn btn-secondary" : "btn btn-light-bordered"}
						title={title}
						aria-label={title}
						aria-pressed={on}
						onClick={() => {
							side.setLayout(layout);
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
				);
			})}
		</div>
	) : null;
