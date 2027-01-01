// THE BUILDING'S PICTURE TAKEN (see gpu/still.ts): the arena drawn as any other
// device draws it - its stands and its crowd, its table, its benches, its front
// rows - from over center court, a piece of the way round a frame, into the one
// picture that is all of it from then on. By a scene of its own on the game's
// card: so all it was made from is that scene's alone, and goes off the card with
// it (see gpu/turns.ts) - and off the page, told so (`done`).

import type { CourtLooks } from "./courtLooks.ts";
import { stillMaking } from "./gpu/gl.ts";
import {
	STILL_H,
	STILL_TURNS,
	STILL_W,
	type Still,
	stillCamera,
	type StillShape,
	stillOnto,
	stillShape,
} from "./gpu/still.ts";
import {
	dropGpu,
	type GpuScene,
	gpuSceneBeside,
	prepGpu,
} from "./gpu/scene.ts";
import { ceilingOver } from "./bowlData.ts";
import { toHand } from "./forCard.ts";
import { type Target, targetDrop, targetOf } from "./leadInHeads.ts";
import { logLine } from "./runLog.ts";
import {
	type ArenaPaint,
	benchStates,
	type Crowd,
	type Frame,
	stillLag,
} from "./scene.ts";
import { BALL_AWAY } from "./studio.ts";

// (Drawn this many times as fine as it is kept, and made smaller: its edges
// smooth.)
const FINER = 2;
// (Each turn's picture in so many pieces: one a frame - more under black, nothing
// seen.)
const PARTS = 2;
const UNSEEN = 4;
// (While what it is drawn from is still coming in: a small one every so many
// frames, which asks for it all - and taken as it is if some of it never comes.)
const ASK_EVERY = 4;
const ASK_W = 64;
const ASK_MOST_MS = 30_000;
// (The logos and ads on its boards waited for so long at first; and taken again
// once those and the heads of the men on the benches are all in, or this long
// after.)
const BOARDS_MS = 1500;
const AGAIN_MOST_MS = 20_000;
const LIT_MS = 700;

// Everybody sat; and everybody up, their arms in the air.
const CROWDS: Crowd[] = [
	{ up: 0, wave: false },
	{ up: 1, wave: true, arms: 1 },
];
const PIECES = CROWDS.length * STILL_TURNS * PARTS;

export type StillTaker = {
	// A frame just drawn: a step of it taken, if there is one to take.
	step: (frame: Frame, now: number) => void;
	// Wanted and not there yet.
	coming: () => string | undefined;
	// The building's, once it is there, and how it is now.
	now: (crowd: Crowd, now: number) => ArenaPaint["still"];
	drop: () => void;
};

export const makeStillTaker = (
	card: GpuScene,
	looks: Pick<
		CourtLooks,
		| "stillWanted"
		| "stillAgain"
		| "stillDone"
		| "stillDue"
		| "headsDue"
		| "facesDue"
	>,
): StillTaker => {
	const { gl } = card;
	// (A card new to these looks: a picture of its own.)
	looks.stillAgain();
	let n: number | undefined;
	let own: GpuScene | undefined;
	let still: Still | undefined;
	let target: Target | undefined;
	let into: WebGLFramebuffer | undefined;
	let shape: StillShape | undefined;
	let from: number | undefined;
	let asked = 0;
	// The piece it is at; the first time over, or again with what was still to
	// come in then.
	let k = 0;
	let whole = true;
	let took: number | undefined;
	const letGo = () => {
		if (target) {
			targetDrop(gl, target);
			target = undefined;
		}
		if (into) {
			gl.deleteFramebuffer(into);
			into = undefined;
		}
		if (own) {
			dropGpu(own);
			own = undefined;
		}
	};
	const drop = () => {
		letGo();
		still?.drop();
		still = undefined;
		shape = undefined;
		from = undefined;
		took = undefined;
		asked = 0;
		k = 0;
	};
	const failed = (why: string) => {
		logLine(`the building's picture not taken (${why}): the court alone`);
		drop();
		looks.stillDone();
	};
	const due = () =>
		looks.stillDue > 0 || looks.headsDue > 0 || looks.facesDue > 0;
	// One picture of it, into `t` - all of a turn, or the `part`th of it.
	const shoot = (
		frame: Frame,
		t: Target,
		turn: number,
		crowd: Crowd,
		part?: number,
	) => {
		const { soft: _, score: _s, title: _t, way: _w, ...rest } = frame;
		const parts = part === undefined ? 1 : PARTS;
		const f: Frame = {
			...rest,
			cam: stillCamera(shape!.views, turn, t.w * parts, part ?? 0, parts),
			moment: { ...frame.moment, players: [], ball: BALL_AWAY },
			// (Those on the benches as they are now.)
			bench:
				part === undefined
					? []
					: benchStates(frame, new Set(frame.moment.players.map((p) => p.pid))),
			crew: [],
			flashes: [],
			tagClear: [],
			away: true,
			venue: undefined,
			black: false,
			warm: true,
			full: true,
			crowd,
			crowdLag: stillLag(crowd),
			// (The board over center court would be right in front of the eye; and
			// the court itself is under it, drawn as it is.)
			arena: {
				...frame.arena,
				court: undefined,
				jumbotron: undefined,
				still: undefined,
			},
		};
		const sc = own!;
		try {
			sc.target = t.fb;
			sc.targetFor = "still";
			gl.bindFramebuffer(gl.FRAMEBUFFER, t.fb);
			prepGpu(sc, f, t.w, t.h)();
		} finally {
			sc.target = undefined;
			sc.targetFor = undefined;
			gl.bindFramebuffer(gl.FRAMEBUFFER, null);
		}
	};
	// All it is drawn from asked for: whether it is there, and room made for it.
	const ready = (frame: Frame, now: number): boolean => {
		const bowl = frame.arena.bowl!.data;
		asked += 1;
		if (!frame.warm && asked % ASK_EVERY !== 1) {
			return false;
		}
		own ??= gpuSceneBeside(card);
		shape ??= stillShape(bowl, ceilingOver(toHand(bowl)));
		target ??= targetOf(gl, ASK_W, Math.round((ASK_W * STILL_H) / STILL_W));
		if (!target) {
			failed("nowhere to draw it");
			return false;
		}
		// (The far side: the table and the benches are in it.)
		shoot(frame, target, STILL_TURNS - 1, CROWDS[0]!);
		const waited = now - from!;
		if (
			waited < ASK_MOST_MS &&
			(own.coming !== undefined ||
				stillMaking(gl) ||
				(looks.stillDue > 0 && waited < BOARDS_MS))
		) {
			return false;
		}
		targetDrop(gl, target);
		target = targetOf(gl, (STILL_W / PARTS) * FINER, STILL_H * FINER);
		into = gl.createFramebuffer() ?? undefined;
		still = stillOnto(gl, shape);
		if (!target || !into || !still) {
			failed("no room for it on the card");
		}
		return false;
	};
	// The next piece of it, put where it goes.
	const piece = (frame: Frame) => {
		const layer = Math.floor(k / (STILL_TURNS * PARTS));
		const turn = Math.floor(k / PARTS) % STILL_TURNS;
		const part = k % PARTS;
		shoot(frame, target!, turn, CROWDS[layer]!, part);
		const wide = STILL_W / PARTS;
		const x = turn * STILL_W + part * wide;
		gl.bindFramebuffer(gl.READ_FRAMEBUFFER, target!.fb);
		gl.bindFramebuffer(gl.DRAW_FRAMEBUFFER, into!);
		gl.framebufferTextureLayer(
			gl.DRAW_FRAMEBUFFER,
			gl.COLOR_ATTACHMENT0,
			still!.tex,
			0,
			layer,
		);
		gl.blitFramebuffer(
			0,
			0,
			target!.w,
			target!.h,
			x,
			0,
			x + wide,
			STILL_H,
			gl.COLOR_BUFFER_BIT,
			gl.LINEAR,
		);
		gl.bindFramebuffer(gl.FRAMEBUFFER, null);
		k += 1;
	};
	const step = (frame: Frame, now: number) => {
		if (looks.stillWanted !== n) {
			n = looks.stillWanted;
			if (n !== undefined) {
				drop();
			}
		}
		if (n === undefined || !frame.arena.bowl) {
			return;
		}
		from ??= now;
		if (!still) {
			ready(frame, now);
			return;
		}
		if (k === 0) {
			// (Again, now that all of it is in.)
			if (took !== undefined && due() && now - took < AGAIN_MOST_MS) {
				return;
			}
			whole = took !== undefined || !due();
		}
		for (let i = frame.warm ? UNSEEN : 1; i > 0 && k < PIECES; i--) {
			piece(frame);
		}
		if (k < PIECES) {
			return;
		}
		k = 0;
		if (took === undefined) {
			took = now;
			still.at = now;
			logLine(
				`the building's picture taken ${((now - from) / 1000).toFixed(1)} s after it came in: ${((STILL_W * STILL_TURNS * STILL_H * CROWDS.length * 2) / 1e6).toFixed(1)} MB${whole ? "" : ", some of it to come"}`,
			);
		}
		if (whole) {
			letGo();
			looks.stillDone();
			logLine("the building's picture done, all it was made from let go of");
		}
	};
	return {
		step: (frame, now) => {
			try {
				step(frame, now);
			} catch (error) {
				failed(String(error));
			}
		},
		coming: () =>
			looks.stillWanted !== undefined && took === undefined
				? "the building's picture"
				: undefined,
		now: (crowd, now) => {
			if (!still || took === undefined) {
				return undefined;
			}
			const u = Math.min(1, Math.max(0, (now - still.at) / LIT_MS));
			const up = (end: 0 | 1) => Math.max(crowd.ends?.[end]?.up ?? 0, crowd.up);
			return {
				of: still,
				look: { up: [crowd.up, up(0), up(1)], lit: u * u * (3 - 2 * u) },
			};
		},
		drop,
	};
};
