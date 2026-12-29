import {
	type ReactNode,
	Suspense,
	useCallback,
	useEffect,
	useLayoutEffect,
	useMemo,
	useRef,
	useState,
} from "react";
import {
	DEFAULT_RECAP_LENGTH,
	PLAY_S,
	playsPerGame,
	RECAP_LENGTHS,
	type RecapLength,
} from "../../../common/recapLength.ts";
import type { RecapPlay, RecapReel } from "../../../common/recapReel.ts";
import type { RecapPick } from "../../views/LiveGame/court3d/recapPlays.ts";
import { useLocal } from "../../util/local.ts";
import type {
	RecapNight,
	RecapNightGame,
} from "../../../worker/util/nightlyRecap.ts";
import { qualityHere } from "../../views/LiveGame/court3d/quality.ts";
import { safeLocalStorage } from "../../util/safeLocalStorage.ts";
import {
	ClipCourt,
	prestageClip,
	warmClipCourt,
} from "../../views/LiveGame/gamecast/HighlightClip.tsx";
import { toWorker } from "../../util/toWorker.ts";
import {
	clipOf,
	loadFeed,
	pickedOf,
	spanOf,
	type Feed,
	type Feeds,
} from "./feeds.ts";
import { createPortal } from "react-dom";
import { logLine } from "../../views/LiveGame/court3d/runLog.ts";
import { helpers } from "../../util/helpers.ts";
import { NARROW_W } from "../pictureControls.tsx";
import { CourtFrame } from "../../views/LiveGame/gamecast/CourtFrame.tsx";
import { CourtControls } from "../../views/LiveGame/CourtControls.tsx";
import { useCourt3DSpeed } from "../../views/LiveGame/court3d/speedSetting.ts";
import {
	FinalCard,
	GameRecapCard,
	OPEN_MS,
	posterTitleTop,
	RecapPoster,
	Stinger,
	STINGER_MS,
} from "./RecapCards.tsx";
import RecapStory, { StoryCover } from "./RecapStory.tsx";
import type { UpcomingCardGame } from "../LeagueHub/UpcomingCard.tsx";

// THE NIGHTLY RECAP: a night's games, the biggest first, each its GAME RECAP
// card, its plays on the 3D court under its own score bug, and its FINAL
// card - at the length picked on this device. Nothing at all for a night with
// no recap plays (see core/game/saveRecapReels.ts).

const CARD_MS = 4500;
const FINAL_MS = 5500;

const LENGTH_KEY = "nightlyRecapLength";
const readLength = (): RecapLength => {
	const raw = safeLocalStorage.getItem(LENGTH_KEY);
	return RECAP_LENGTHS.some((row) => row.key === raw)
		? (raw as RecapLength)
		: DEFAULT_RECAP_LENGTH;
};

// EACH PLAY STAGED FROM ITS OWN POSSESSION (see common/recapReel.ts's
// clipLines), not as it happened in the whole game (Alex 2026-12-07). Shown
// as it happened, every period a play is in had to be staged whole, start
// to end (see stageCourt.ts's partsWanted; staged only up to the play, a
// period comes out another game): about 22 s of staging a period on a cloud
// computer - a Short recap's game one to three of them, a Full one's all
// four - the recap held on its GAME RECAP cards for it. A game's plays each
// from its own possession: 0.5 s (Short) to 3 s (Full).
const EXACT_CLIPS = false;

// The plays picked, where they are in the whole game, in order - if the
// game is kept whole and every one of them says where (see
// common/recapGame.ts): shown as they happened in it. (If not, staged from
// the reel alone.)
const picksOf = (
	feed: Feed,
	picked: readonly RecapPlay[],
): RecapPick[] | undefined => {
	if (!feed.game || picked.length === 0) {
		return undefined;
	}
	const out: RecapPick[] = [];
	for (const p of picked) {
		if (!p.inGame) {
			return undefined;
		}
		out.push({ from: p.inGame[1], to: p.inGame[2] });
	}
	return out.sort((a, b) => a.from - b.from);
};
// (From the first's first line to one past the last's last.)
const picksSpan = (picks: readonly RecapPick[]): [number, number] => [
	picks[0]!.from,
	Math.max(...picks.map((p) => p.to)),
];

// undefined: on its way. null: none to play.
const useFeed = (feeds: Feeds, gid: number): Feed | null | undefined => {
	const [got, setGot] = useState<{ gid: number; feed: Feed | null }>();
	useEffect(() => {
		let live = true;
		void loadFeed(feeds, gid, EXACT_CLIPS).then((feed) => {
			if (live) {
				setGot({ gid, feed });
			}
		});
		return () => {
			live = false;
		};
	}, [feeds, gid]);
	return got?.gid === gid ? got.feed : undefined;
};

// A timer that holds while paused, picking up where it was.
const useHold = (
	on: boolean,
	ms: number,
	paused: boolean,
	onDone: () => void,
) => {
	const left = useRef(ms);
	const onDoneRef = useRef(onDone);
	onDoneRef.current = onDone;
	useEffect(() => {
		if (!on) {
			left.current = ms;
		}
	}, [on, ms]);
	useEffect(() => {
		if (!on || paused) {
			return;
		}
		const start = performance.now();
		const id = setTimeout(() => {
			left.current = ms;
			onDoneRef.current();
		}, left.current);
		return () => {
			clearTimeout(id);
			left.current = Math.max(0, left.current - (performance.now() - start));
		};
	}, [on, paused, ms]);
};

// The 3D court is set up under the card before its game - the open, or the
// FINAL card of the game before - once that has come on and is still: its
// building painted, its men drawn. Setting it up takes the page a moment,
// and the card coming on would stutter through it.
const SETTLE_MS = 900;
// (Games staged ahead of their turn, the one on the screen aside - see
// stageCourt.ts's CLIPS_KEPT.)
const STAGED_AHEAD = 2;
// (Each said in the log once.)
const toldAhead = new Set<string>();
// (And the first court of the visit readied this long after the poster is
// up at the latest - sooner, if the page is quiet before then.)
const WARM_MS = 2000;
const useSettled = (paused: boolean) => {
	const [settled, setSettled] = useState(false);
	useHold(!settled, SETTLE_MS, paused, () => setSettled(true));
	return settled;
};

// The 16:9 picture (4:3 on a phone) the graphics fill, over the court or
// standing in for it.
const Frame = ({
	narrow,
	over,
	children,
}: {
	narrow: boolean;
	over?: boolean;
	children?: ReactNode;
}) => (
	<div
		className={over ? undefined : "mb-3"}
		style={{
			position: over ? "absolute" : "relative",
			left: 0,
			top: 0,
			width: "100%",
			aspectRatio: narrow ? "4 / 3" : "16 / 9",
			background: over ? undefined : "#040406",
			borderRadius: 6,
			overflow: "hidden",
			containerType: "inline-size",
			zIndex: over ? 5 : undefined,
			pointerEvents: over ? "none" : undefined,
		}}
	>
		{children}
	</div>
);

// The stinger a line of the game calls for, as the recap cuts to it: into
// the second half, and into each overtime.
const stingerOf = (e: any, numPeriods: number): string | undefined => {
	if (e?.type === "overtime") {
		const k = (e.period ?? numPeriods + 1) - numPeriods;
		return k <= 1 ? "OVERTIME" : `${helpers.ordinal(k)} OVERTIME`;
	}
	if (
		e?.type === "period" &&
		numPeriods % 2 === 0 &&
		e.period === numPeriods / 2 + 1
	) {
		return "2nd HALF";
	}
};

type Playing = {
	feeds: Feeds;
	paused: boolean;
	rate: number;
	narrow: boolean;
	onDone: () => void;
};

// (`active`: its turn - not yet, its court set up under the card before
// it: see NightlyRecap's `readying`.)
const RecapGame = ({
	game,
	length,
	feeds,
	paused,
	rate,
	narrow,
	onDone,
	active,
	onFinal,
}: Playing & {
	game: RecapNightGame;
	length: RecapLength;
	active: boolean;
	// Its FINAL card up.
	onFinal: () => void;
}) => {
	const feed = useFeed(feeds, game.gid);

	const picked = useMemo(
		() => (feed ? pickedOf(feed, length, game.mvp) : undefined),
		[feed, length, game.mvp],
	);
	// As they happened in the game - or staged from the reel alone.
	const picks = useMemo(
		() => (EXACT_CLIPS && feed && picked ? picksOf(feed, picked) : undefined),
		[feed, picked],
	);
	const clip = useMemo(
		(): RecapReel | undefined =>
			feed && picked && !picks ? clipOf(feed, picked) : undefined,
		[feed, picked, picks],
	);

	const [start, end] = useMemo(
		() => (picks ? picksSpan(picks) : spanOf(clip)),
		[picks, clip],
	);
	const events = picks ? feed?.game : clip?.events;

	const [phase, setPhase] = useState<"card" | "plays" | "final">("card");
	// (The card up its time - and on, till the court has the first play to
	// show: not over a black picture.)
	const [cardDone, setCardDone] = useState(false);
	const [showable, setShowable] = useState(false);
	useHold(
		active && phase === "card" && feed !== undefined && !cardDone,
		CARD_MS,
		paused,
		() => {
			if (events) {
				setCardDone(true);
			} else {
				setPhase("final");
			}
		},
	);
	// (When the card's time was up, for the log.)
	const cardUp = useRef<number | undefined>(undefined);
	useEffect(() => {
		if (cardDone) {
			cardUp.current ??= performance.now();
		}
	}, [cardDone]);
	useEffect(() => {
		if (active && phase === "card" && cardDone && showable) {
			const held = performance.now() - (cardUp.current ?? performance.now());
			logLine(
				`recap: game ${game.gid} on${held > 250 ? `, its card held ${(held / 1000).toFixed(1)} s for the court` : ""}`,
			);
			setPhase("plays");
		}
	}, [active, phase, cardDone, showable, game.gid]);
	useHold(active && phase === "final", FINAL_MS, paused, onDone);
	const onFinalRef = useRef(onFinal);
	onFinalRef.current = onFinal;
	useEffect(() => {
		if (active && phase === "final") {
			onFinalRef.current();
		}
	}, [active, phase]);

	// A stinger called for by the period just begun, up as the picture gets
	// to it (the last play of the half over), the court held under it.
	const [sting, setSting] = useState<string | undefined>();
	useHold(sting !== undefined, STINGER_MS, paused, () => setSting(undefined));
	const numPeriods: number = feed?.initialBoxScore?.numPeriods ?? 4;

	const settled = useSettled(paused);

	const [home, away] = game.teams;
	return (
		<div
			style={
				active
					? { position: "relative", zIndex: 1 }
					: {
							// (Under the picture on: all of it, the court's own
							// layers too.)
							position: "absolute",
							left: 0,
							top: 0,
							width: "100%",
							zIndex: 0,
							pointerEvents: "none",
						}
			}
			aria-hidden={active ? undefined : true}
		>
			{events && feed && settled && phase !== "final" ? (
				<Suspense fallback={<Frame narrow={narrow} />}>
					<ClipCourt
						events={events}
						start={start}
						end={end}
						{...(picks ? { picks } : {})}
						initialBoxScore={feed.initialBoxScore}
						paused={paused || phase === "card" || sting !== undefined}
						rate={rate}
						onDone={() => setPhase("final")}
						onFail={() => setPhase("final")}
						onShowable={() => setShowable(true)}
						onLine={(e) => {
							const text = stingerOf(e, numPeriods);
							if (text !== undefined) {
								setSting(text);
							}
						}}
					/>
				</Suspense>
			) : (
				<Frame narrow={narrow} />
			)}
			{phase === "card" && active ? (
				<Frame narrow={narrow} over>
					<GameRecapCard away={away} home={home} playoffs={game.playoffs} />
				</Frame>
			) : phase === "final" ? (
				<Frame narrow={narrow} over>
					<FinalCard
						away={away}
						home={home}
						playoffs={game.playoffs}
						overtimes={game.overtimes}
						narrow={narrow}
					/>
				</Frame>
			) : null}
			{sting !== undefined && phase === "plays" ? (
				<Frame narrow={narrow} over>
					<Stinger key={sting} text={sting} />
				</Frame>
			) : null}
		</div>
	);
};

type Segment = { kind: "open" } | { kind: "game"; game: RecapNightGame };

// The night: the open, then each game.
const segmentsOf = (night: RecapNight): Segment[] => [
	{ kind: "open" },
	...night.games.map((game): Segment => ({ kind: "game", game })),
];

const minutes = (night: RecapNight, length: RecapLength, speed: number) => {
	const n = playsPerGame(length);
	let s = OPEN_MS / 1000;
	for (const game of night.games) {
		s +=
			(CARD_MS + FINAL_MS) / 1000 +
			(Math.min(n, game.numPlays) * PLAY_S) / speed;
	}
	return Math.max(1, Math.round(s / 60));
};

// THE WHOLE RECAP VIDEO, popped out over the page: the page dimmed behind,
// a tap there, the cross or Esc to close it.
const VideoPop = ({
	children,
	onClose,
}: {
	children: ReactNode;
	onClose: () => void;
}) => {
	const onCloseRef = useRef(onClose);
	onCloseRef.current = onClose;
	useEffect(() => {
		const onKey = (event: KeyboardEvent) => {
			if (event.key === "Escape") {
				onCloseRef.current();
			}
		};
		document.addEventListener("keydown", onKey);
		const overflow = document.body.style.overflow;
		document.body.style.overflow = "hidden";
		return () => {
			document.removeEventListener("keydown", onKey);
			document.body.style.overflow = overflow;
		};
	}, []);
	return createPortal(
		// eslint-disable-next-line jsx-a11y/click-events-have-key-events, jsx-a11y/no-static-element-interactions -- Esc is listened for on the document
		<div
			className="rs-pop"
			onClick={(event) => {
				// (Only round the video: its links are the router's, see
				// StoryPlayer.)
				if (event.target === event.currentTarget) {
					onClose();
				}
			}}
		>
			<div className="rs-pop-box">
				<div className="rs-pop-head">
					<span>Nightly Recap</span>
					<button
						type="button"
						className="btn-close btn-close-white"
						aria-label="Close"
						onClick={onClose}
					/>
				</div>
				{children}
			</div>
		</div>,
		document.body,
	);
};

const NightlyRecap = ({
	season,
	day,
	college = false,
	hold = false,
	headline = false,
	version,
	open,
	onOpened,
	button,
	cover = true,
	toCome,
	onGames,
	onBusy,
	onEnd,
	onNone,
}: {
	season: number;
	day: number;
	// The college level's night (a college Daily Schedule day).
	college?: boolean;
	// Bumped when the night has moved on (another game final): read again,
	// what's up over the page left as it is.
	version?: number;
	// Asked for from elsewhere on the page: the story, on this game.
	open?: { gid: number };
	onOpened?: () => void;
	// Its cover only a button (StoryCover).
	button?: boolean;
	// None of it on the page, only what's opened over it (GameStoryButton).
	cover?: boolean;
	// The night's games still to come, for its story's last word.
	toCome?: UpcomingCardGame[];
	// Told which games it has a story of.
	onGames?: (gids: number[]) => void;
	// Told whether the story or the video is up over the page (a page moving
	// on by itself waits).
	onBusy?: (busy: boolean) => void;
	// Held where it is: off the screen, games being simmed.
	hold?: boolean;
	// In a headline: a tap on the picture opens it full size.
	headline?: boolean;
	// Played to its end.
	onEnd?: () => void;
	// The night turned out to have nothing to show.
	onNone?: () => void;
}) => {
	const [night, setNight] = useState<RecapNight | undefined>();
	const nightKey = `${season}|${day}|${college}`;
	const nightRef = useRef(nightKey);
	useEffect(() => {
		let live = true;
		if (nightRef.current !== nightKey) {
			nightRef.current = nightKey;
			setNight(undefined);
		}
		(async () => {
			try {
				const got = (await toWorker("main", "getNightlyRecap", {
					season,
					day,
					...(college ? { college } : {}),
				})) as RecapNight | undefined;
				if (live) {
					setNight(got);
				}
			} catch (error) {
				console.error(error);
			}
		})();
		return () => {
			live = false;
		};
	}, [season, day, college, nightKey, version]);
	const onGamesRef = useRef(onGames);
	onGamesRef.current = onGames;
	useEffect(() => {
		onGamesRef.current?.([
			...(night?.games.map((game) => game.gid) ?? []),
			...(night?.alone ?? []),
		]);
	}, [night]);
	// (A night's own.)
	// eslint-disable-next-line react-hooks/exhaustive-deps
	const feeds = useMemo((): Feeds => new Map(), [season, day, college]);

	// The recap video up, popped out over the page.
	const [video, setVideo] = useState(false);
	const wrapRef = useRef<HTMLDivElement | null>(null);
	const [narrow, setNarrow] = useState(false);
	useLayoutEffect(() => {
		const el = wrapRef.current;
		if (!el) {
			return;
		}
		const measure = () => {
			setNarrow(el.clientWidth < NARROW_W);
		};
		measure();
		const ro = new ResizeObserver(measure);
		ro.observe(el);
		return () => {
			ro.disconnect();
		};
	}, [video]);

	const [length, setLengthState] = useState(readLength);
	// How fast the plays run on the 3D court: as fast as every 3D picture
	// goes on this device (see speedSetting.ts) - the cards keep their own
	// time.
	const [speed] = useCourt3DSpeed();
	// Which segment (0: the open), or none yet (the poster).
	const [at, setAt] = useState<number | undefined>();
	const [paused, setPaused] = useState(false);
	// (Bumped to start a segment over: a new length, the one on asked for
	// again.)
	const [take, setTake] = useState(0);

	const segments = useMemo(() => (night ? segmentsOf(night) : []), [night]);
	const segment = at === undefined ? undefined : segments[at];

	// (The court readied once the page is quiet, the poster up - all of it
	// that is a moment's work only while the poster is still up.)
	const hasGames = segments.length > 1;
	const posterUp = useRef(true);
	posterUp.current = at === undefined;
	useEffect(() => {
		if (!hasGames || !qualityHere().ahead) {
			return;
		}
		const go = () => {
			warmClipCourt(() => posterUp.current).catch(() => {});
		};
		if (typeof requestIdleCallback === "function") {
			const id = requestIdleCallback(go, { timeout: WARM_MS });
			return () => {
				cancelIdleCallback(id);
			};
		}
		const id = setTimeout(go, WARM_MS);
		return () => {
			clearTimeout(id);
		};
	}, [hasGames]);

	// (The next games' plays fetched while this one plays - and, kept whole,
	// the parts of them their plays are in staged, queued behind this one's:
	// see prestageClip. The first game's while the poster is up.)
	const { gender } = useLocal(["gender"]);
	useEffect(() => {
		if (at === undefined && (hold || !qualityHere().ahead)) {
			return;
		}
		const ahead: RecapNightGame[] = [];
		for (let k = (at ?? -1) + 1; k < segments.length; k++) {
			const next = segments[k];
			if (next?.kind === "game") {
				ahead.push(next.game);
				if (ahead.length === STAGED_AHEAD) {
					break;
				}
			}
		}
		let live = true;
		void (async () => {
			for (const [k, next] of ahead.entries()) {
				const feed = await loadFeed(feeds, next.gid, EXACT_CLIPS);
				if (!live) {
					return;
				}
				if (!feed) {
					continue;
				}
				const picked = pickedOf(feed, length, next.mvp);
				const picks = EXACT_CLIPS ? picksOf(feed, picked) : undefined;
				const told = `${next.gid}|${length}`;
				if (!toldAhead.has(told)) {
					toldAhead.add(told);
					logLine(
						`recap: game ${next.gid} staged ahead, ${picked.length} plays`,
					);
				}
				if (feed.game && picks) {
					const [from, to] = picksSpan(picks);
					prestageClip(feed.game, feed.initialBoxScore, gender, {
						from,
						to: to - 1,
						picks,
						rank: k + 1,
					}).catch(() => {});
				} else if (picked.length > 0) {
					const clip = clipOf(feed, picked);
					const [from, to] = spanOf(clip);
					prestageClip(clip.events, feed.initialBoxScore, gender, {
						from,
						to: to - 1,
						rank: k + 1,
					}).catch(() => {});
				}
			}
		})();
		return () => {
			live = false;
		};
	}, [at, segments, feeds, length, gender, hold]);

	// THE NEXT GAME'S COURT SET UP BEFORE ITS TURN: under the open, and under
	// the FINAL card of the game before it. Set up under its own GAME RECAP
	// card - the arena built, the men and their kits sent to the graphics
	// card - the card waited on it, seconds a game on a slow graphics card.
	// The court is never up twice: the game before's is gone once its FINAL
	// card is.
	const [finalAt, setFinalAt] = useState<number | undefined>();
	const readying =
		at !== undefined &&
		segments[at + 1]?.kind === "game" &&
		(segment?.kind === "open" || finalAt === at)
			? at + 1
			: undefined;

	const onEndRef = useRef(onEnd);
	onEndRef.current = onEnd;
	// (A segment begun anew only when asked for again - see `take`: the next
	// game, already set up, goes on as it is.)
	const go = (k: number) => {
		setFinalAt(undefined);
		if (k < 0 || k >= segments.length) {
			setAt(undefined);
			if (k >= segments.length) {
				onEndRef.current?.();
			}
			return;
		}
		if (k === at) {
			setTake((n) => n + 1);
		}
		setAt(k);
		setPaused(false);
	};
	// (Held, as well as paused - but not full size, where nothing else is
	// on the screen.)
	const [big, setBig] = useState(false);
	// THE NIGHT AS A STORY (RecapStory.tsx), over the page - its way in what
	// the page shows of the recap (StoryCover) - and from the story, the
	// whole recap video, popped out over the page (Alex 12-21).
	const [story, setStory] = useState<{ gid?: number } | undefined>(open);
	const closeStory = useCallback(() => setStory(undefined), []);
	const onOpenedRef = useRef(onOpened);
	onOpenedRef.current = onOpened;
	useEffect(() => {
		if (open) {
			setStory(open);
			onOpenedRef.current?.();
		}
	}, [open]);
	const onBusyRef = useRef(onBusy);
	onBusyRef.current = onBusy;
	useEffect(() => {
		onBusyRef.current?.(story !== undefined || video);
	}, [story, video]);
	const stopped = paused || (hold && !big && !video);
	useHold(segment?.kind === "open", OPEN_MS, stopped, () => go(1));
	const onNoneRef = useRef(onNone);
	onNoneRef.current = onNone;
	useEffect(() => {
		if (night && night.games.length === 0 && !night.alone) {
			onNoneRef.current?.();
		}
	}, [night]);

	const storyUp = story ? (
		<RecapStory
			season={season}
			day={day}
			college={college}
			startGid={story.gid}
			toCome={toCome}
			onFull={() => {
				setStory(undefined);
				setVideo(true);
				go(0);
			}}
			onClose={closeStory}
		/>
	) : null;

	if (!night || night.games.length === 0) {
		// (No recap, but maybe a game of its own: see RecapNight.alone.)
		return night?.alone ? storyUp : null;
	}

	// A new length: the same game over at it.
	const setLength = (next: RecapLength) => {
		setLengthState(next);
		safeLocalStorage.setItem(LENGTH_KEY, next);
		if (at !== undefined) {
			setTake((n) => n + 1);
		}
	};

	const playing = {
		feeds,
		paused: stopped,
		rate: speed,
		narrow,
		onDone: () => go(at! + 1),
	};
	// The game on, and the next being set up (see `readying`) - each kept
	// as it is from the one to the other.
	const games: number[] = [];
	if (at !== undefined && segment?.kind === "game") {
		games.push(at);
	}
	if (readying !== undefined) {
		games.push(readying);
	}

	// The controls every 3D picture has (see CourtControls): up while it is
	// paused or not yet playing, and for a moment after a touch or the mouse
	// moves over it. Back and on a game at a time, its length under the gear.
	const controls = (
		<CourtControls
			paused={paused || at === undefined}
			onPlay={() => {
				if (at === undefined) {
					go(0);
				} else {
					setPaused(false);
				}
			}}
			onPause={() => setPaused(true)}
			{...(at === undefined
				? {}
				: {
						back: { label: "Previous", onClick: () => go(at - 1) },
						next: { label: "Next", onClick: () => go(at + 1) },
					})}
			count={
				at !== undefined && at >= 1 && !narrow
					? `${at}/${segments.length - 1}`
					: undefined
			}
			menu={{
				lists: [
					{
						key: "length",
						name: "Length",
						value: `${RECAP_LENGTHS.find((row) => row.key === length)?.label ?? length} · ${minutes(night, length, speed)} min`,
						choices: RECAP_LENGTHS.map((row) => ({
							key: row.key,
							text: `${row.label} · ${minutes(night, row.key, speed)} min`,
							on: row.key === length,
							onPick: () => setLength(row.key),
						})),
					},
				],
			}}
		/>
	);

	return (
		<>
			{storyUp}
			{video ? (
				<VideoPop
					onClose={() => {
						setVideo(false);
						go(-1);
					}}
				>
					<CourtFrame
						fullSize
						paused={paused || at === undefined}
						openOnTap={headline && at !== undefined}
						onBig={setBig}
						controls={controls}
						court={
							<div ref={wrapRef} className="position-relative">
								{games.map((k) => {
									const s = segments[k];
									return s?.kind === "game" ? (
										<RecapGame
											key={`${k}|${length}|${take}`}
											game={s.game}
											length={length}
											{...playing}
											active={k === at}
											onFinal={() => setFinalAt(k)}
										/>
									) : null;
								})}
								{segment?.kind === "open" ? (
									<Frame narrow={narrow}>
										<RecapPoster
											key={take}
											when={night.when}
											narrow={narrow}
											open
										/>
									</Frame>
								) : segment?.kind === "game" ? null : (
									<Frame narrow={narrow}>
										<RecapPoster when={night.when} narrow={narrow}>
											<button
												type="button"
												aria-label="Play the recap"
												title="Play"
												onClick={() => go(0)}
												style={{
													position: "absolute",
													inset: 0,
													background: "transparent",
													border: "none",
													cursor: "pointer",
												}}
											>
												<svg
													aria-hidden
													viewBox="0 0 48 48"
													style={{
														position: "absolute",
														left: "50%",
														top: `${(posterTitleTop(narrow) + (narrow ? 0.3 : 0.32)) * 100}%`,
														transform: "translate(-50%, -50%)",
														width: "clamp(44px, 8cqw, 76px)",
														height: "clamp(44px, 8cqw, 76px)",
														filter:
															"drop-shadow(0 2px 6px rgba(0, 0, 0, 0.35))",
													}}
												>
													<circle cx="24" cy="24" r="24" fill="#fff" />
													<path d="M 19 15 L 34 24 L 19 33 Z" fill="#13297a" />
												</svg>
											</button>
										</RecapPoster>
									</Frame>
								)}
							</div>
						}
					/>
				</VideoPop>
			) : null}
			{cover ? (
				<StoryCover
					night={night}
					season={season}
					button={button}
					onOpen={() => setStory({})}
				/>
			) : null}
		</>
	);
};

export default NightlyRecap;
