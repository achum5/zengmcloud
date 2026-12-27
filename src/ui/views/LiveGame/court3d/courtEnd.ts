import type { Cover } from "./camera.ts";
import { CAMERA_DEFAULTS, type CameraSettings } from "./cameraSetting.ts";
import type { CourtGame } from "./courtGame.ts";
import type { CourtLooks } from "./courtLooks.ts";
import type { CourtTimeline } from "./director.ts";
import { addReport, type Follow, type Shown } from "./follow.ts";
import type { Seen } from "./broadcastFrames.ts";
import { benchOn, benchStart } from "./gpu/bench.ts";
import {
	askedReplay,
	onCursor,
	type PlayClock,
	type PlayInput,
} from "./playback.ts";
import { logLine } from "./runLog.ts";
import { SoundScorer } from "./sound/score.ts";
import type { Controls, CourtSays, End, PageSays } from "./wall.ts";
import equal from "fast-deep-equal";

// THE COURT'S END OF THE WALL (see wall.ts): what it has heard from the page
// - its controls, the camera, where the score bug is, the sound on or off -
// and what it does with each message as it comes in. Nothing of the page's
// here: only what the page said, kept.

// A jump in the moment shown from one frame to the next this far on (game
// ms) - or any back - is a cut (see Court3D's fromCut), and the frames just
// after it worked out as just cut to. (Taken for one while the game plays
// on - a slow frame at the fastest through dead time - it changes nothing:
// what it would begin afresh is worked out already, carried on from the
// frame before.)
export const CUT_JUMP = 6000;

// What the court has heard, and what it has said that it only says again
// once it changes.
export type Heard = {
	controls: Controls;
	camera: CameraSettings;
	// The game's sound worked out here for the page to play, while it is on
	// (see sound/score.ts).
	scorer: SoundScorer | undefined;
	// (Said to the page: paused or not, in the log; playing along given up;
	// the card's picture shown or not; the frame rate; the card under test.)
	pausedSaid: boolean | undefined;
	lostSaid: boolean;
	cardSaid: boolean | undefined;
	fpsSaid: string;
	testing: boolean;
	// What the play-by-play is stepped by (see playback.ts stepPlay): the
	// page's controls and the game as staged, filled in each frame - its
	// asks for the next line and on to a line said to the page, where this
	// court is (`report`) said after each step.
	input: PlayInput;
	report: { current: Shown | undefined };
	seen: Seen;
	// A game on the league's clock (see clockReel.ts): the picture goes by
	// that, never by the page's cursor.
	clocked: boolean;
	liveSaid: boolean;
	timeSaid: string;
};

const NO_CONTROLS: Controls = {
	cursor: 0,
	lines: 0,
	paused: false,
	rate: 1,
	follower: false,
	along: false,
	skips: 0,
	reporting: false,
	jumps: false,
	cuts: false,
	period: "",
	score: [0, 0],
	size: { w: 0, h: 0 },
	narrow: false,
	held: false,
	noCardWait: false,
	cover: undefined,
	keyPlays: undefined,
	condensed: false,
	whole: false,
	dpr: 1,
	clockOff: 0,
};

export const makeHeard = (court: End<CourtSays, PageSays>): Heard => ({
	controls: NO_CONTROLS,
	camera: CAMERA_DEFAULTS,
	scorer: undefined,
	pausedSaid: undefined,
	lostSaid: false,
	cardSaid: undefined,
	fpsSaid: "",
	testing: false,
	input: {
		cursor: 0,
		paused: false,
		rate: 1,
		follower: false,
		along: false,
		keyPlan: undefined,
		eventsLength: 0,
		onReady: (to, from) => {
			court.say({ k: "ready", to, from });
		},
		onJump: undefined,
		report: undefined,
	},
	report: { current: undefined },
	seen: { onScreen: true, hidden: false },
	clocked: false,
	liveSaid: false,
	timeSaid: "",
});

// (On to a line: said to the page - see Heard.input.)
type Jump = NonNullable<PlayInput["onJump"]>;
const jumpsOf = new WeakMap<End<CourtSays, PageSays>, Jump>();
const jumpTo = (court: End<CourtSays, PageSays>) => {
	let f = jumpsOf.get(court);
	if (!f) {
		f = (cursor, from) => {
			court.say({ k: "jump", cursor, from });
		};
		jumpsOf.set(court, f);
	}
	return f;
};

// The play-by-play as it steps the court this frame: the page's controls
// (see Controls) and the game as staged - the key plays' reel (and whether
// it goes on in a part still to come), what was staged and how far, where
// a clip stops - into the one kept input.
export const playInput = (
	court: End<CourtSays, PageSays>,
	h: Heard,
	tl: (CourtTimeline & { upTo?: number }) | undefined,
	staged: {
		keyPlan: PlayInput["keyPlan"];
		keyMore: boolean | undefined;
		through: PlayInput["through"];
		fp: string | undefined;
		staged: PlayInput["staged"];
		stopAt: number | undefined;
		until: number | undefined;
	},
): PlayInput => {
	const c = h.controls;
	const p = h.input;
	p.cursor = c.cursor;
	p.paused = c.paused;
	p.rate = c.rate;
	p.follower = c.follower;
	p.along = c.along;
	p.keyPlan = staged.keyPlan;
	p.keyMore = staged.keyMore;
	p.through = staged.through;
	// (How many of the page's lines the picture has staged: the rest still
	// to come in - see parts.ts - the page held at the last of them
	// meanwhile.)
	p.eventsLength = Math.min(c.lines, tl?.upTo ?? Infinity);
	p.onJump = c.jumps ? jumpTo(court) : undefined;
	p.report = c.reporting ? h.report : undefined;
	p.fp = staged.fp;
	p.staged = staged.staged;
	p.stopAt = staged.stopAt;
	p.until = staged.until;
	return p;
};

// The page's cursor moved - or paused, "next play", stepped or not: the
// picture follows it (see playback.ts onCursor) on the game on the court,
// if there is one - and again onto each new picture of the game (see
// courtGame.ts).
export const followCursor = (
	h: Heard,
	play: { current: PlayClock & { t: number } },
	tl: CourtTimeline | undefined,
	m: Extract<PageSays, { k: "cursor" }>,
) => {
	// (Paused and on again, told in the log: drawn slower between - see
	// pace.ts - and left out of the frame rate.)
	if (h.pausedSaid !== m.paused) {
		h.pausedSaid = m.paused;
		logLine(
			`${m.paused ? "paused" : "on again"} at ${(play.current.t / 1000).toFixed(0)} s`,
		);
	}
	if (h.clocked) {
		return;
	}
	if (tl) {
		const s = play.current;
		const { t, prevCursor } = s;
		const { keyPlan, through } = h.input;
		onCursor(s, tl, { ...m, keyPlan, through });
		// (A jump of the page's - fast-forward, the next play, a rewind -
		// told in the log: what comes after it on the picture is a cut.)
		if (prevCursor >= 0 && Math.abs(s.t - t) > CUT_JUMP) {
			logLine(
				`page ${m.cursor > prevCursor ? `on ${m.cursor - prevCursor}` : `back ${prevCursor - m.cursor}`} lines: cut from ${(t / 1000).toFixed(0)} s to ${(s.t / 1000).toFixed(0)} s`,
			);
		}
	}
};

// What the court's game hears of the page (see courtGame.ts): the game on
// the court now, if there is one, and the page's word of the game.
export type GameEars = Pick<
	CourtGame,
	| "touched"
	| "hearGame"
	| "hearStaged"
	| "hearAlong"
	| "hearCursor"
	| "skipShow"
> & { live: { timeline: CourtTimeline | undefined } };
// (What of the game's looks hears the page - see courtLooks.ts.)
export type LooksEars = Pick<
	CourtLooks,
	"hearLooks" | "hearFace" | "hearFloor" | "answered"
>;

// THE CONTROLS AS HEARD, what of them is the same by value kept as it was:
// the court goes by their objects being the same (its plan of the key plays
// made again only when they change - see courtGame.ts), and across threads
// each message is a copy, every object in it new.
const byValue = (was: Controls, c: Controls): Controls => {
	const keyPlays = equal(was.keyPlays, c.keyPlays) ? was.keyPlays : c.keyPlays;
	const size = equal(was.size, c.size) ? was.size : c.size;
	const score =
		was.score[0] === c.score[0] && was.score[1] === c.score[1]
			? was.score
			: c.score;
	return keyPlays === c.keyPlays && size === c.size && score === c.score
		? c
		: { ...c, keyPlays, size, score };
};

// WHAT THE COURT DOES WITH EACH MESSAGE FROM THE PAGE.
export const courtHears =
	({
		court,
		heard,
		play,
		follow,
		game,
		looks,
	}: {
		court: End<CourtSays, PageSays>;
		heard: Heard;
		play: { current: PlayClock & { covers: Cover[]; t: number } };
		follow: { current: Follow };
		game: GameEars;
		looks?: LooksEars;
	}) =>
	(m: PageSays) => {
		const h = heard;
		switch (m.k) {
			case "controls":
				h.controls = byValue(h.controls, m.c);
				h.pausedSaid ??= m.c.paused;
				game.touched();
				return;
			case "cursor":
				// Follow the page's cursor (see playback.ts) - and again onto
				// each new picture of the game.
				game.hearCursor(m);
				followCursor(h, play, game.live.timeline, m);
				return;
			case "along":
				addReport(follow.current, m.report);
				game.hearAlong(m.report.fp);
				return;
			case "again": {
				// A highlight tapped: that play again, the game held while it
				// shows - not on a court following another device's, which
				// shows what that one does.
				const tl = game.live.timeline;
				if (!tl || h.clocked || (h.controls.follower && !h.controls.along)) {
					return;
				}
				const r = askedReplay(tl, m.cursor);
				if (!r) {
					return;
				}
				const s = play.current;
				s.replay = r;
				s.snapCam = true;
				s.paceAt = -1;
				return;
			}
			case "skipIntro": {
				const s = play.current;
				const end = game.live.timeline?.intro?.t1;
				if (end !== undefined && s.t < end) {
					s.t = end;
					s.snapCam = true;
				}
				return;
			}
			case "camera":
				h.camera = m.settings;
				return;
			case "seen":
				h.seen.onScreen = m.onScreen;
				h.seen.hidden = m.hidden;
				return;
			case "covers":
				play.current.covers = m.covers;
				return;
			case "sound":
				h.scorer = m.on
					? new SoundScorer(m.on.night, m.on.era, m.on.organ)
					: undefined;
				return;
			case "soundLate":
				if (h.scorer) {
					h.scorer.late = m.ms;
				}
				return;
			case "test":
				if (benchOn()) {
					return;
				}
				logLine("test started");
				benchStart(m.at);
				h.testing = true;
				court.say({ k: "testing", on: true });
				return;
			case "game":
				game.hearGame(m.game);
				return;
			case "staged":
				game.hearStaged(m.tl);
				return;
			case "skipShow":
				game.skipShow();
				return;
			case "looks":
				looks?.hearLooks(m.of);
				return;
			case "face":
				looks?.hearFace(m.pid, m.face);
				return;
			case "floor":
				looks?.hearFloor(m.floor);
				return;
			case "answer":
				looks?.answered(m.n, m.a, !!m.failed);
				return;
		}
	};
