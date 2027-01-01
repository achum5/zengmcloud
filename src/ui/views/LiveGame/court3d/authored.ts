import type { FaceConfig } from "facesjs";
import type { ReactNode } from "react";
import type { Bowl } from "./bowlData.ts";
import type { Rig, Shot } from "./camera.ts";
import type { CrewMember, CrewRole } from "./crewWho.ts";
import type { PlayerState } from "./evaluate.ts";
import type { Pt3 } from "./geometry.ts";
import type { HeadSet, HeadSprite } from "./faces.ts";
import type { Look } from "./dress.ts";
import type { IntroCardInfo } from "./IntroCard.tsx";
import type { Mood } from "./mood.ts";
import type { Warmup } from "./pregame.ts";
import type { Body } from "./poses.ts";
import type { Moment, Venue } from "./scene.ts";
import type { Sat } from "./seated.ts";

// WHO IS OUT THERE that those in a scene face - the reporters in their rows,
// the photographers in front of a stage -, in the picture or not: where whoever
// stands for a picture looks at t (the lens they are all asked to look into),
// and the faces somebody talking to a room full of people looks round at, one
// of them having asked him at t (`asks`: which).
export type House = {
	// (Who of them faces them, if not all.)
	faces?: (pid: number) => boolean;
	lens?: (t: number) => Pt3;
	crowd?: readonly Pt3[];
	asks?: (t: number) => number | undefined;
};

// A SCENE WITH NO GAME, AUTHORED - a draft pick called up onto the stage
// (see draftStage.ts): played by the court in place of the warm-ups, in the
// same building, from its own little timeline, its own camera and the clothes
// it puts its people in. It runs once and holds on its last moment.
export type Authored = {
	// The picture's timeline - the building, the lights - as the warm-ups
	// have theirs (see pregame.ts).
	show: Warmup;
	// How long it runs (ms).
	ms: number;
	// Its timeline's own time at t, where that is not t itself (a shot cut to
	// from another moment of the warm-ups - see leadInTakes.ts): the sounds
	// in it heard as they are seen.
	clock?: (t: number) => number;
	// Everyone in it at t.
	moment: (t: number, bodyFor: (pid: number) => Body) => Moment;
	// How somebody in it feels at t, as what really happened has it (see
	// mood.ts; acting.ts for what shows of it) - nothing said, as any day.
	mood?: (pid: number, t: number) => Mood | undefined;
	// Where the camera looks at t, and from where - `close`: in close on a
	// man, the building behind him out of focus.
	aim: (
		t: number,
		narrow: boolean,
		m: Moment,
		// The building round it, if it is one built in Blender and it is in.
		bowl?: Bowl,
	) => { shot: Shot; rig: Rig; close?: boolean };
	// What a man in it wears, from how the game would have dressed him.
	dress?: (pid: number, look: Look) => Look;
	// What somebody wears at t, from what they are dressed in (see dress):
	// the same look each time for the same, so the pictures of them kept by
	// it are.
	lookAt?: (pid: number, t: number, look: Look) => Look;
	// His head drawn its own way (a cap on it), in place of the game's -
	// `how` the court would have it made (see faces.ts loadHead): how soon,
	// till when it is wanted, with which others it is drawn with depth.
	head?: (
		pid: number,
		face: FaceConfig | undefined,
		colors: [string, string, string] | undefined,
		how: { rank: number; signal: AbortSignal; set: HeadSet },
	) => Promise<{ sprite?: HeadSprite; skin?: string }>;
	// Its picture held till the players and its leads (see below) all have
	// their heads with depth (or it has waited long enough: see courtFrames.ts WARM_HEADS_MS) - nobody seen
	// with his face drawn flat, then not.
	headsFirst?: true;
	// Who of those working a game is there for it (see crew.ts) - everybody,
	// if unsaid.
	crew?: (role: CrewRole) => boolean;
	// People of its own, drawn as those working a game are (their faces,
	// their clothes - pids below any of theirs), and where each is at t.
	cast?: CrewMember[];
	castAt?: (t: number) => PlayerState[];
	// Those out in front of them, seen or not (see acting.ts).
	house?: House;
	// The chair, if any, anybody sat at a spot is on: he is sat up on it, his
	// hands on its table (see seated.ts).
	seats?: (x: number, y: number) => Sat | undefined;
	// Who of the cast the picture is about, with its players: their heads
	// made first, and drawn with depth all at once with the players' (see
	// faces.ts HeadSet).
	leads?: (pid: number) => boolean;
	// Their heads all drawn (see Court3D): the scene can be shown.
	onCast?: () => void;
	// The players' and the leads' heads all in, with depth: from now on they
	// look as they will all through it.
	onHeads?: () => void;
	// The floor dressed as it has it, not for a game (see scene.ts).
	venue?: Venue;
	// Cameras going off at t, besides the photographers' own.
	flashes?: (t: number) => Pt3[];
	// The name card, up while the man in it is called (see IntroCard).
	card?: IntroCardInfo;
	// Graphics of its own over the picture (a draft pick's broadcast - see
	// DraftBroadcast.tsx), in the picture's box. Kept the same element from
	// draw to draw: what it shows changes through onTick, not through this.
	overlay?: ReactNode;
	// Each frame, where the scene is (ms) - for the overlay to keep time with
	// it, paused and held at its end with it.
	onTick?: (t: number) => void;
	// Run again from the top each time this changes.
	run?: number;
	onEnd?: () => void;
	// Drawn on the graphics card as the game is, all that is its own as
	// well - its venue through the card's pen (see gpu/scene.ts venueOn),
	// its people as the card's men: draft night.
	gpu?: true;
};

// A scene with nothing of its own to draw - only the building and the men,
// dressed as the game has them (the pregame show: the warm-ups, looks round
// the building): drawn on the graphics card as the game is, where the game
// is (see gpu/setting.ts). Not one with people, a floor, flashes or heads of
// its own (a press conference) - unless it says it is drawn there too (see
// Authored.gpu: draft night).
export const onCard = (a: Authored): boolean =>
	!!a.gpu ||
	(!a.dress &&
		!a.lookAt &&
		!a.head &&
		!a.crew &&
		!a.cast &&
		!a.castAt &&
		!a.venue &&
		!a.flashes);
