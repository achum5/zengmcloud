import type { BugNow } from "./bugWriter.ts";
import type { Building } from "./buildingOn.ts";
import type { Cover } from "./camera.ts";
import type { CameraSettings } from "./cameraSetting.ts";
import type { GameOf } from "./courtGame.ts";
import type { LooksOf } from "./courtLooks.ts";
import type { CourtPicture } from "./courtTexture.ts";
import type { FollowReport, Shown } from "./follow.ts";
import type { KeyPlaySettings } from "./keyPlays.ts";
import type { FrontCover } from "./leadInFront.ts";
import type { Staged } from "./parts.ts";
import type { SoundEra } from "./sound/bank.ts";
import type { CrowdNight } from "./sound/crowd.ts";
import type { SoundScore } from "./sound/mix.ts";
import type { PlayerFace } from "../../../util/playerFaces.ts";

// THE WALL BETWEEN THE COURT AND THE PAGE (step 3 of the phone overhaul -
// see the overhaul's plan): the court - the game's clock, its moments, its
// camera, its picture - says what the page is to show and play round it only
// in these messages, and hears what the page has to tell it only in those.
// Plain data both ways - nothing either side holds: no element, no callback,
// no sound - so the court can go on a thread of its own (a worker drawing on
// an OffscreenCanvas), the score bug, the sound, the controls and the
// play-by-play staying on the page's.
//
// Here both ends are on the page's thread, and each message is handed
// straight over as it is said: the court's frame goes on exactly as it did
// when it reached into the page itself - the same calls at the same moments
// in it. Across threads, the same messages go by postMessage.

// What the page's controls are set to, as the court goes by them: the
// play-by-play's cursor (lines shown) and how many lines it has, paused or
// not, how many times real time, stepped by the device in charge of
// simming (`follower`) or playing along with it (`along`), how many times
// "next play" has been asked for, where this court is to be told to anyone
// watching along (`reporting`), whether the page goes on to a line the court
// jumps to (`jumps` - key plays, playing along) and wants to hear each clip
// of a reel got to (`cuts`), the score and period as the page's box score
// has them ([road, home]), the picture's size on the page (CSS px) and
// whether it is a phone's narrow one, held (the page round it busy) or
// never waited on for the card - and how the game is watched: only its key
// plays (and which side is the viewer's own), the condensed game, whole
// possessions or on to the action (see pacing.ts: this device's, or the
// court played along with's).
export type Controls = {
	cursor: number;
	lines: number;
	paused: boolean;
	rate: number;
	follower: boolean;
	along: boolean;
	skips: number;
	reporting: boolean;
	jumps: boolean;
	cuts: boolean;
	period: string;
	score: [number, number];
	size: { w: number; h: number };
	narrow: boolean;
	held: boolean;
	noCardWait: boolean;
	// (The lead-in still on over it - see leadInFront.ts coverOf: its own not
	// begun, and nothing of it drawn while that moves; made ready behind its
	// doors once they are shut.)
	cover: FrontCover | undefined;
	keyPlays: { settings: KeyPlaySettings; mine?: 0 | 1 } | undefined;
	condensed: boolean;
	whole: boolean;
	// (The screen's pixels to each of the page's - see here.ts.)
	dpr: number;
	// (How far out this device's clock is from the room's, ms: for a game on
	// the league's clock - see common/roomClock.ts.)
	clockOff: number;
};

// WHAT ONLY THE PAGE CAN HAVE, asked of it by the court (see courtLooks.ts):
// the league's links to uniform pictures (see kitArt.ts kitArtsFor), and to
// its trophy (see bannerStyle.ts) - and what each is answered with.
export type Ask =
	| { what: "jerseySkins"; ids: string[] }
	| { what: "leagueTrophy" };
export type Answered<A extends Ask> = A extends { what: "jerseySkins" }
	? Record<string, string> | undefined
	: string | undefined;

// The home floor's picture as the page draws it (see courtTexture.ts), with
// the color round it out to the stands and whether the picture is the
// team's own floor picture (see floorAround.ts).
export type FloorSaid = { pic: CourtPicture; apron: string; own: boolean };

export type CourtSays =
	// THE SCORE BUG: its clocks, each side's fouls and the ball's mark, each
	// frame drawn (see bugWriter.ts) - and no period on (FINAL, or between
	// two), the last two minutes, the opening tip not won yet, the
	// starting lineups' man being called (his place in the order, -1 none -
	// and who he is, of which side, on a playoff game's big night or not),
	// each as it changes.
	| { k: "bug"; now: BugNow }
	| { k: "ended"; on: boolean }
	| { k: "late"; on: boolean }
	// THE GAME STANDS STILL FOR MORE OF IT: played up to the end of what is
	// staged of it, the next part not in yet - or on again.
	| { k: "waits"; on: boolean }
	// THE COURT HARDLY KEEPS UP (see far/aheadOfScreen.ts's makeLow), and what is
	// staged of the game has so much more for it to show (ms of the picture's
	// own time) - said every so often while it does; none: it keeps up.
	| { k: "low"; left: number | undefined }
	| { k: "tip"; on: boolean }
	// The building's name up over it, before the opening tip (see scene.ts
	// arenaNamedAt).
	| { k: "named"; on: boolean }
	| {
			k: "intro";
			call: number;
			on: boolean;
			title: boolean;
			pid: number | undefined;
			team: 0 | 1 | undefined;
			big: boolean;
	  }
	// THE SOUND, each frame (see sound/score.ts).
	| { k: "sound"; score: SoundScore }
	// WHAT IS OVER THE PICTURE, each frame: how dark it is dipped (0 to 1),
	// how white a replay's flash is (`veiled`: both in the picture already - see
	// gpu/veil.ts), the wipe (0 to 1 across - none, off it)
	// and whose it is ([visitors, home]), a replay showing, where the ball is
	// on the picture (shares of it - the caption over it faint), and the
	// picture's size (CSS px). And now and then, where the score bug and the
	// caption are, wanted (see PageSays covers); whether the picture is the
	// card's; the frame rate (with the meter on).
	| {
			k: "over";
			dip: number;
			flash: number;
			veiled: boolean;
			sting: number | undefined;
			side: 0 | 1;
			replay: boolean;
			ball: { x: number; y: number };
			w: number;
			h: number;
	  }
	| { k: "measure" }
	| { k: "card"; on: boolean }
	| { k: "fps"; text: string }
	| { k: "testing"; on: boolean }
	// THE PLAY-BY-PLAY: its lines wanted up to `to` (the picture has got there:
	// asked where the page was at `from` or further - see show.ts PlayInput),
	// on to a line (past what key plays leave out, or to where the court played
	// along with is), the kth clip of a reel got to, playing along given up
	// (the other court staged something else), the picture up out of black
	// the first time, and where this court is (for anyone watching along).
	// (And, given up because the other court staged it differently, whether
	// its build is the newer: the page to be loaded again.)
	| { k: "ready"; to?: number; from?: number }
	| { k: "jump"; cursor: number; from?: number }
	| { k: "cut"; clip: number }
	| { k: "lost"; newer?: boolean }
	| { k: "shown" }
	// (And then settled - its first frames up out of black on time, nothing
	// still being made for it: see courtFrames.ts SETTLED_ON_TIME.)
	| { k: "settled" }
	| { k: "report"; at: Shown }
	// THE GAME AS STAGED (see courtGame.ts): the pregame show - on, over or
	// skipped, planned (the `n`th planned: the headshots of any before it
	// let go of) and its lead-in's men in close, side by side - the lead-in's
	// own time each frame of it, each starter's headshot and star's picture
	// (`portrait`) as it is taken (see courtFrames.ts shootHeads); the game still being staged with nothing
	// in its place, staged far enough to show, and its start over (the rest
	// of it to be staged from now - see stageCourt.ts PACED).
	| {
			k: "show";
			on: boolean;
			over: boolean;
			planned: boolean;
			n: number;
			leadIn: readonly (number | undefined)[] | undefined;
	  }
	| { k: "leadIn"; t: number }
	| { k: "headshot"; n: number; pid: number; blob: Blob; portrait?: true }
	| { k: "staging"; on: boolean }
	| { k: "showable"; on: boolean }
	// A game on the league's clock (see clockReel.ts): the picture up and on
	// the moment the clock is at - or nothing of that staged yet, the page's
	// 2D court in its place.
	| { k: "live"; on: boolean }
	// (Such a game's period and clock as the picture has them, as each second
	// of it goes by - see liveShown.ts.)
	| { k: "time"; q: string; clock: string }
	// A SCENE OF ITS OWN (see authored.ts): where its clock is, and its end
	// got to - for the page's graphics over it.
	| { k: "sceneAt"; t: number }
	| { k: "sceneEnd" }
	// THE GAME'S LOOKS (see courtLooks.ts): how many of the men's heads are
	// in (for the log), and the nth thing only the page can have, asked of
	// it.
	| { k: "heads"; n: number }
	| { k: "ask"; n: number; ask: Ask }
	// Which building it is in (see buildingOn.ts).
	| { k: "building"; building: Building | undefined }
	// WHAT IT IS DOING ON THIS DEVICE, in a line (for a capture of the log -
	// see syncDebugStore), as it changes; its picture laid on the page so
	// big (CSS px - the card's, or today's: a picture drawn off the page,
	// laid by it); and the court unable to draw here at all (on a thread of
	// its own, no graphics card to be had there - see courtThread.ts): the
	// page's own court in its place.
	| { k: "doing"; text: string }
	| { k: "laid"; card: boolean; w: number; h: number }
	| { k: "fail"; why: string };

export type PageSays =
	// The controls, each time any of them changes.
	| { k: "controls"; c: Controls }
	// The game (see courtGame.ts GameOf), each time any of it changes; the
	// game as far as it is staged, each time more of it is (or none, a new
	// game); the pregame show skipped.
	| { k: "game"; game: GameOf }
	| { k: "staged"; tl: Staged | undefined }
	| { k: "skipShow" }
	// The page's cursor moved (or paused, "next play", stepped or not): the
	// picture to follow it (see playback.ts onCursor).
	| {
			k: "cursor";
			cursor: number;
			paused: boolean;
			skips: number;
			follower: boolean;
	  }
	// The latest word of where the court played along with is.
	| { k: "along"; report: FollowReport }
	// A highlight tapped: the line that ended at `cursor` shown again.
	| { k: "again"; cursor: number }
	// Past the starting lineups.
	| { k: "skipIntro" }
	// The camera as whoever is watching has it (see cameraSetting.ts).
	| { k: "camera"; settings: CameraSettings }
	// What is over the picture, the camera keeps the ball out from behind
	// (the score bug's box).
	| { k: "covers"; covers: Cover[] }
	// The game's sound on, its sounds in: the night it is heard as, the
	// building's era, whether it has the organist's riffs. Or off.
	| { k: "sound"; on: { night: CrowdNight; era: SoundEra; organ: boolean } }
	| { k: "sound"; on: undefined }
	// How long this device's sound takes to get out (ms), as it changes.
	| { k: "soundLate"; ms: number }
	// The card put to the test (see gpu/bench.ts).
	| { k: "test"; at: number }
	// The picture on the screen or scrolled off it, and the page out of
	// sight or not (see broadcastFrames.ts Seen).
	| { k: "seen"; onScreen: boolean; hidden: boolean }
	// How the game looks, each time any of it changes (see courtLooks.ts
	// LooksOf); each player's face as it comes in (see broadcast.ts
	// useFaces); the home floor's picture (none while it is made again);
	// the page's answer to the nth thing asked of it (`failed`: it had
	// none to give).
	| { k: "looks"; of: LooksOf }
	| { k: "face"; pid: number; face: PlayerFace | null }
	| { k: "floor"; floor: FloorSaid | undefined }
	| { k: "answer"; n: number; a: unknown; failed?: true };

// One end of the wall: say something to the other end, and hear what it
// says (one listener; another in its place - or none, what is said kept
// till there is one).
export type End<Say, Hear> = {
	say: (m: Say) => void;
	hear: (f: ((m: Hear) => void) | undefined) => void;
};

// THE WALL, both ends on this thread: each message straight to the other
// end's listener, as it is said - kept, while it has none, and heard in the
// order it was said once it has (as a message to a worker is: the court
// made once the page knows where it is to be - see Court3D.tsx).
export const makeWall = (): {
	court: End<CourtSays, PageSays>;
	page: End<PageSays, CourtSays>;
} => {
	const toCourt = endOf<PageSays>();
	const toPage = endOf<CourtSays>();
	return {
		court: { say: toPage.say, hear: toCourt.hear },
		page: { say: toCourt.say, hear: toPage.hear },
	};
};
const endOf = <M>() => {
	let f: ((m: M) => void) | undefined;
	let kept: M[] = [];
	return {
		say: (m: M) => {
			if (f) {
				f(m);
			} else {
				kept.push(m);
			}
		},
		hear: (g: ((m: M) => void) | undefined) => {
			f = g;
			if (g && kept.length > 0) {
				const go = kept;
				kept = [];
				for (const m of go) {
					g(m);
				}
			}
		},
	};
};
