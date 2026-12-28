import { lazy, Suspense, useCallback, useMemo, useRef, useState } from "react";
import {
	isLine,
	lineBefore,
	spanOfPlay,
} from "../../../util/filterPlayerHighlights.ts";
import { helpers } from "../../../util/helpers.ts";
import processLiveGameEventsBasketball from "../../../util/processLiveGameEvents.basketball.tsx";
import { PictureSpace } from "../../../components/pictureControls.tsx";
import type { RecapPick } from "../court3d/recapPlays.ts";
import { useCourt3DSpeed } from "../court3d/speedSetting.ts";
import { CourtControls } from "../CourtControls.tsx";
import { CourtFrame } from "./CourtFrame.tsx";
import type { ShotSpot } from "./shots.ts";

// The court's code, fetched the first time a court is wanted - or ahead of
// it (warmClipCourt). Once it is in, a court is drawn with it straight away,
// not suspended a moment first as a lazy one always is, the building painted
// in a render that could be thrown away and done over.
let courtCode: typeof import("../court3d/Court3D.tsx") | undefined;
const loadCourt = async () =>
	(courtCode ??= await import("../court3d/Court3D.tsx"));
const LazyCourt3D = lazy(loadCourt);
// (And what its first court of the visit sets up for itself done before one
// is on the screen: see Court3D's warmCourt.)
export const warmClipCourt = async (all: () => boolean) => {
	(await loadCourt()).warmCourt(all());
};

// A clip's part of the game staged ahead of its turn (a recap's next game:
// see the Nightly Recap) - the court's code fetched for it, as for a court.
// (`picks`: a recap's plays, only the periods they are in staged.)
export const prestageClip = async (
	events: any[],
	initialBoxScore: any,
	gender: "female" | "male" | undefined,
	lines: {
		from: number;
		to: number;
		picks?: readonly RecapPick[];
		rank?: number;
	},
) => {
	const { prestageCourt } = await import("../court3d/prestage.ts");
	// (A recap's plays, each from its first line to one past its last - as
	// its court will ask: see Court3D.)
	prestageCourt(events, initialBoxScore, gender, {
		from: lines.from,
		to: lines.to,
		...(lines.rank === undefined ? {} : { rank: lines.rank }),
		...(lines.picks
			? { picks: lines.picks.map((p) => ({ from: p.from, to: p.to - 1 })) }
			: {}),
	});
};

// The game a highlight is cut from: its play-by-play and the box score it
// starts from - and, a game still being played, how far the page has got
// (the clip goes no further).
export type ClipGame = {
	events: any[];
	initialBoxScore: any;
	upTo?: number;
	// Where the game's shots were taken in 3D (see shotSpots), as its shot
	// chart has them. (A clip is the game itself, its shots where they were:
	// see withShotSpots for one staged from its own lines.)
	shots?: readonly ShotSpot[];
};

// The game's lines with each shot that has a spot on the chart marked with
// it (`at`, see the director's stageShot): staged on its own, a clip has
// the shot taken where the chart shows it - not wherever the clip's own
// staging of the trip would have had him.
export const withShotSpots = (
	events: any[],
	shots: readonly ShotSpot[] | undefined,
): any[] => {
	if (!shots || shots.length === 0) {
		return events;
	}
	const out = events.slice();
	for (const s of shots) {
		// (Its result is the line before the cursor; the shot, the last
		// attempt before that.)
		for (let i = s.cursor - 2; i >= 0 && i >= s.cursor - 8; i--) {
			const e = out[i];
			if (typeof e?.type === "string" && e.type.startsWith("fga")) {
				if (e.pid === s.pid) {
					out[i] = { ...e, at: { x: s.x, y: s.y } };
				}
				break;
			}
		}
	}
	return out;
};

// The page's side of the clip, as the live game's is: the events applied
// to the box score a line at a time (see processLiveGameEvents) - its score
// and clock along with the court's.
type Run = {
	box: any;
	queue: any[];
	overtimes: number;
	quarters: string[];
};
const step = (run: Run) => {
	const out = processLiveGameEventsBasketball({
		events: run.queue,
		boxScore: run.box,
		overtimes: run.overtimes,
		quarters: run.quarters,
	});
	run.overtimes = out.overtimes;
	run.quarters = out.quarters;
};

// All that is kept of the game between two lines - the points, the subs, the
// timeouts left - as far as the next line's own points (told apart in a reel
// with its stretches cut out marked, `marked`): on the board. Whether there
// was any.
const catchUp = (run: Run, marked: boolean): boolean => {
	const between: any[] = [];
	while (
		run.queue.length > 0 &&
		!isLine(run.queue[0]) &&
		!(marked && run.queue[0].type === "stat" && run.queue[0].gap !== true)
	) {
		between.push(run.queue.shift());
	}
	if (between.length === 0) {
		return false;
	}
	processLiveGameEventsBasketball({
		events: between,
		boxScore: run.box,
		overtimes: run.overtimes,
		quarters: run.quarters,
	});
	return true;
};

// (Also the Nightly Recap's court: a game's recap plays, played through
// - with no button to see them again, `onAgain` left out - and `paused`.)
export const ClipCourt = ({
	events,
	start,
	end,
	picks,
	initialBoxScore,
	paused = false,
	rate,
	flush,
	onAgain,
	onDone,
	onFail,
	onLine,
	onShowable,
}: {
	events: any[];
	start: number;
	end: number;
	// Only these plays of it, one after another (a recap's - see
	// recapPlays.ts): `events` the whole game, `start` the first's first
	// line, `end` one past the last's last.
	picks?: RecapPick[];
	initialBoxScore: any;
	paused?: boolean;
	// How fast the court plays it (1: real time) - if not said, as fast as
	// a game's 3D court is picked to go on this device (see speedSetting.ts).
	rate?: number;
	// In a box of its own (a dialog's): no room left under the picture.
	flush?: boolean;
	onAgain?: () => void;
	onDone?: () => void;
	onFail: () => void;
	// Each line as the picture gets to it.
	onLine?: (e: any) => void;
	// Staged through its first play: about to show it.
	onShowable?: () => void;
}) => {
	const [Court3D] = useState(() => courtCode?.default ?? LazyCourt3D);
	const [picked] = useCourt3DSpeed();
	const total = events.length;
	// (A reel's stretches cut out marked: see common/recapReel.ts's cutReel -
	// and whether any of the game is cut out of it at all.)
	const marked = useMemo(() => events.some((e) => e?.gap === true), [events]);
	const cut = useMemo(
		() => marked || events.some((e) => e?.clipStart === true),
		[events, marked],
	);
	const run = useMemo((): Run => {
		const r: Run = {
			box: helpers.deepCopy(initialBoxScore),
			queue: events.slice(),
			overtimes: 0,
			quarters: [],
		};
		// (To where its first line is the next one, never past it: the picture
		// begins from there - see show.ts onCursor.)
		while (lineBefore(r.queue, total, start)) {
			step(r);
		}
		// (And what is kept between there and its first play - the points,
		// the subs since the period began: the score as it was when it
		// starts, not as of the period's start. A reel's, as far as the
		// stretch cut out goes: its first line's own points as it happens. The
		// whole game's: all of it is that line's own.)
		if (cut) {
			catchUp(r, marked);
		}
		return r;
	}, [events, start, total, initialBoxScore, marked, cut]);
	const [cursor, setCursor] = useState(() => total - run.queue.length);
	const [done, setDone] = useState(false);
	const onDoneRef = useRef(onDone);
	onDoneRef.current = onDone;
	const onLineRef = useRef(onLine);
	onLineRef.current = onLine;
	// (On through its lines to `to`, or to the next one - see
	// court3d/show.ts goesBy.)
	const onReady = useCallback(
		(to?: number) => {
			const at = () => total - run.queue.length;
			if (at() >= end || run.queue.length === 0) {
				if (to === undefined) {
					setDone(true);
					onDoneRef.current?.();
				}
				return;
			}
			do {
				step(run);
				onLineRef.current?.(events[at() - 1]);
			} while (to !== undefined && at() < to && run.queue.length > 0);
			setCursor(at());
		},
		[run, total, end, events],
	);
	// On to the next of the plays: the page caught up to it, each line on
	// the way told (a period begun among them).
	const onJump = useCallback(
		(to: number) => {
			while (run.queue.length > 0 && total - run.queue.length < to) {
				step(run);
				onLineRef.current?.(events[total - run.queue.length - 1]);
			}
			setCursor(total - run.queue.length);
		},
		[run, total, events],
	);
	// Cut to the next clip: the score as it stands there, the stretch cut out
	// before it on the board.
	const [, setCuts] = useState(0);
	const onCut = useCallback(() => {
		if (catchUp(run, true)) {
			setCuts((n) => n + 1);
		}
	}, [run]);
	return (
		<div className="position-relative">
			<Court3D
				events={events}
				cursor={cursor}
				boxScore={run.box}
				caption={undefined}
				paused={paused}
				rate={rate ?? picked}
				follower={false}
				until={end}
				flush={flush}
				{...(picks ? { picks, onJump } : {})}
				onReady={onReady}
				onCut={marked ? onCut : undefined}
				onFail={onFail}
				onShowable={onShowable}
			/>
			{done && onAgain ? (
				<button
					type="button"
					className="gamecast-clip-again"
					title="Watch again"
					aria-label="Watch again"
					onClick={onAgain}
				>
					<span className="glyphicon glyphicon-repeat" />
				</button>
			) : null}
		</div>
	);
};

// A PLAY ON ITS OWN (a highlight, a play of the night) with the controls
// every 3D picture has (see CourtControls): pause, and once it has played
// through, watch it again; the sound, the speed and the camera; full size.
// (`held`: not to play yet - see PlayCourt.)
export const PlayClip = ({
	events,
	start,
	end,
	initialBoxScore,
	held = false,
	flush,
	onDone,
	onFail,
	onShowable,
}: {
	events: any[];
	start: number;
	end: number;
	initialBoxScore: any;
	held?: boolean;
	flush?: boolean;
	onDone?: () => void;
	onFail: () => void;
	onShowable?: () => void;
}) => {
	const [take, setTake] = useState(0);
	const [paused, setPaused] = useState(false);
	const [done, setDone] = useState(false);
	const again = () => {
		setTake((n) => n + 1);
		setDone(false);
		setPaused(false);
	};
	return (
		<CourtFrame
			fullSize
			paused={paused || done}
			court={
				<Suspense fallback={<PictureSpace flush={flush} />}>
					<ClipCourt
						key={take}
						events={events}
						start={start}
						end={end}
						initialBoxScore={initialBoxScore}
						paused={paused || held}
						flush={flush}
						onAgain={again}
						onDone={() => {
							setDone(true);
							onDone?.();
						}}
						onFail={onFail}
						onShowable={onShowable}
					/>
				</Suspense>
			}
			controls={
				<CourtControls
					paused={paused}
					onPlay={() => setPaused(false)}
					onPause={() => setPaused(true)}
					again={done ? again : undefined}
				/>
			}
		/>
	);
};

// Opened by a tap, what a play shows in is brought into view - past the foot
// of the page, it would be somewhere to scroll to first.
export const intoView = (el: HTMLElement | null) => {
	el?.scrollIntoView({ block: "nearest", behavior: "smooth" });
};

// A HIGHLIGHT PLAYED RIGHT THERE, under its row: the 3D court on just that
// play (see spanOfPlay) - from `first` to `last`, the game's events
// consumed - as it happened in the game: the period it is in staged just as
// the live game stages it, not the whole game.
// (`onDone`: told each time it has played through - a headline's moves on.
// `onFail`: the court could not play it.)
export const HighlightClip = ({
	game,
	first,
	last,
	onDone,
	onFail,
}: {
	game: ClipGame;
	first: number;
	last: number;
	onDone?: () => void;
	onFail?: () => void;
}) => {
	// (As the game was when it was opened: a live game going on under it
	// does not stage it again.)
	const [opened] = useState(game);
	// (The whole game, just this stretch of it shown - see spanOfPlay.)
	const clip = useMemo(
		() => ({
			events: opened.events,
			...spanOfPlay(opened.events, first, last, opened.upTo),
		}),
		[opened, first, last],
	);
	const [failed, setFailed] = useState(false);
	if (failed) {
		return null;
	}
	return (
		<PlayClip
			// (Another play picked in its place: from its own start.)
			key={`${clip.start}-${clip.end}`}
			events={clip.events}
			start={clip.start}
			end={clip.end}
			initialBoxScore={opened.initialBoxScore}
			onDone={onDone}
			onFail={() => {
				setFailed(true);
				onFail?.();
			}}
		/>
	);
};
