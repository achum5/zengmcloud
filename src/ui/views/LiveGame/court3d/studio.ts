import { BOARD_SCREENS, type BoardScreen } from "./arena.ts";
import { makeCanvas, type PicCanvas, pen2d } from "./canvases.ts";
import type { Camera } from "./camera.ts";
import { stillTimeline } from "./director.ts";
import type { PlayerState } from "./evaluate.ts";
import type { Look } from "./figure.ts";
import type { HeadDeep } from "./headGeo.ts";
import { css } from "./gpu/gl.ts";
import {
	dropGpu,
	type GpuScene,
	gpuScene,
	headsReady,
	prepGpu,
} from "./gpu/scene.ts";
import { gpuHere } from "./gpu/setting.ts";
import type { Body } from "./poses.ts";
import type { ArenaPaint, Frame, Venue } from "./scene.ts";
import { makeScratch, makeSpriteCache } from "./sprite.ts";

// MEN ON THEIR OWN, DRAWN BY THE GAME'S OWN CARD: in a room of nothing - one
// color all round them, a studio's light on them - each of them as the game
// draws him (his body, his uniform, his head with depth, its eyes, its hair
// grown out of it, his beard and brows: see gpu/scene.ts prepGpu). What
// every 3D picture of a man away from a game is drawn with - a player in his
// gear on his page, a uniform on a man as it is made (see GearPreview.tsx),
// the lead-in's headshots (see leadInHeads.ts) - so none of them is a
// drawing of his face on a ball: his head as the game has it, or none.

// The light on them: the game's, a little warmer, as a studio's.
const STUDIO_TINT = [1.04, 1.0, 0.96] as const;

// The room: the picture cleared to its color (0 to 1), all of it behind them.
// (Nothing of them in its floor: none to see.)
export const studioRoom = (rgb: readonly [number, number, number]): Venue => ({
	floor: () => {},
	items: () => [],
	room: (gl, _cam, W, H) => {
		gl.viewport(0, 0, W, H);
		gl.clearColor(rgb[0], rgb[1], rgb[2], 1);
		gl.clear(gl.COLOR_BUFFER_BIT | gl.DEPTH_BUFFER_BIT);
		return true;
	},
	tint: STUDIO_TINT,
});

// The ball nowhere to be seen (in nobody's hands).
export const BALL_AWAY = { x: 5000, y: 20, z: 0.39 };

// No building: a room of its own instead (see Venue.room), so none of the
// arena's pictures is ever drawn - a pixel for each it must have all the
// same.
let noArena: ArenaPaint | undefined;
const arenaNone = (): ArenaPaint => {
	if (!noArena) {
		const px = makeCanvas(1, 1);
		const screens = Object.fromEntries(
			BOARD_SCREENS.map((screen) => [screen, px]),
		) as Record<BoardScreen, PicCanvas>;
		noArena = {
			crowd: () => ({ stands: px, standsUp: px, standsWave: px }),
			boards: { wall: screens, ribbon: screens },
			rafters: px,
			tableTop: px,
			tableFront: px,
			bench: [px, px],
		};
	}
	return noArena;
};

export type StudioMan = { st: PlayerState; body: Body; look: Look };

// The frame for them, in the room `venue`, seen by `cam` - over `base`, the
// game's own frame, where there is one (its pictures: none of its building
// drawn, and its men made ready apart from its own - see Frame.shot).
export const studioFrame = (
	cam: Camera,
	men: readonly StudioMan[],
	venue: Venue,
	base?: Frame,
): Frame => {
	const of = new Map(men.map((m) => [m.st.pid, m]));
	const one = (pid: number) => of.get(pid) ?? men[0]!;
	const f: Frame = {
		...(base ?? {
			ctx: pen2d(makeCanvas(1, 1))!,
			scratch: makeScratch(),
			sprites: makeSpriteCache(),
			tl: stillTimeline(),
			roster: [],
			padColor: "#000000",
			lineColor: "",
			warmups: ["#000000", "#000000"],
			shotClock: "",
			arena: arenaNone(),
			crowd: { up: 0, wave: false },
			textScale: 1,
		}),
		cam,
		moment: {
			t: base?.moment.t ?? 0,
			players: men.map((m) => m.st),
			ball: BALL_AWAY,
		},
		bodyFor: (pid) => one(pid).body,
		lookFor: (pid) => one(pid).look,
		crew: [],
		flashes: [],
		away: true,
		tagClear: [],
		venue,
		black: false,
		posed: true,
		...(base ? { shot: true as const } : {}),
	};
	delete f.soft;
	delete f.warm;
	delete f.score;
	return f;
};

// A CANVAS OF ITS OWN ON THE PAGE, DRAWN BY THE CARD: undefined where there
// is none to be had (this device draws its 3D with no card - see
// gpu/setting.ts - or it has none): the page's own drawing then.
export type Studio = {
	sc: GpuScene;
	room: Venue;
	bg: string;
};
export const studioOn = (canvas: HTMLCanvasElement): Studio | undefined => {
	if (!gpuHere()) {
		return undefined;
	}
	const sc = gpuScene(canvas);
	return sc ? { sc, room: studioRoom([0, 0, 0]), bg: "" } : undefined;
};
// Let go of: all it had on the card, now (see gpu/scene.ts dropGpu).
export const studioDrop = (s: Studio) => {
	dropGpu(s.sc);
};
// Its card lost (the page's own drawing from then).
export const studioLost = (s: Studio) => s.sc.lost || s.sc.gl.isContextLost();

// THEM DRAWN, over `bg` (a CSS color), the canvas's own size: whether all of
// it is drawn as it is to be - each head with depth all there, its close-up
// parts too (see heads3d.ts Tier): till it is, drawn again the next frame.
export const studioDraw = (
	s: Studio,
	cam: Camera,
	men: readonly StudioMan[],
	bg: string,
): { drawn: boolean; settled: boolean } => {
	if (s.bg !== bg) {
		const [r, g, b] = css(bg);
		s.room = studioRoom([r, g, b]);
		s.bg = bg;
	}
	const { sc } = s;
	const drawn = prepGpu(
		sc,
		studioFrame(cam, men, s.room),
		cam.viewW,
		cam.viewH,
	)();
	const deeps = men.flatMap((m): HeadDeep[] => {
		const deep = m.look.head?.deep;
		return deep ? [deep] : [];
	});
	return { drawn, settled: drawn && headsReady(sc, deeps) };
};
