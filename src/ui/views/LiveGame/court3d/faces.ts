import {
	makeCanvas,
	type PicCanvas,
	svgPainted,
	svgPixels,
	svgPixelsSoon,
} from "./canvases.ts";
import type { FaceConfig } from "facesjs";
import type { HeadDeep, HeadTone } from "./headGeo.ts";
import { HEAD_SCULPT } from "./headSculpt.ts";
import { buildHeadDeep, planHead } from "./headWorker.ts";
import { betweenFrames } from "./betweenFrames.ts";
import { memoryShort, whenMemoryEases } from "./memory.ts";
import {
	CAPS,
	faceSvg,
	noLineOf,
	NONE,
	overridesOf,
	sheetTiles,
	teamColored,
	SMALL_TILE,
	TILE,
	tileSheet,
	tileSized,
	type HeadAsk,
	type HeadPlan,
} from "./faceLayers.ts";
import { LOOK as GL_LOOK } from "./gpu/look.ts";
import {
	COMPUTER_STEPS,
	detailTop,
	headsComingBy,
	headsAheadHeldNow,
	headsHeldNow,
	onDetailChange,
} from "./detail.ts";
import {
	buildingNow,
	holdSize,
	letGoHeld,
	pageRoom,
	roomFor,
	sizeOf,
} from "./held.ts";
import { castOf, letGoWhole } from "./headCast.ts";
import {
	castKept,
	headKept,
	headPlace,
	type HeadPlace,
	storeCast,
	storedCast,
	storedHead,
	storeHead,
} from "./headStore.ts";
import { coarseHere } from "./here.ts";
import { logFailed, logLine } from "./runLog.ts";
import { HEADS } from "./gpu/setting.ts";

export {
	hairCut,
	hairStyle,
	headColors,
	noseOf,
	profileOf,
	type HairCut,
	type HairStyle,
	type Profile,
} from "./faceLayers.ts";

// EACH PLAYER'S HEAD, ready to draw: his faces.js face drawn once into a
// small canvas, cropped to the head, so the court can stamp it on
// his shoulders every frame for the cost of one image copy.

export type HeadSprite = {
	img: PicCanvas;
	// The middle of his face in it, and its height from crown to chin (px).
	cx: number;
	cy: number;
	h: number;
	// His face as it goes onto his head, if he is drawn as a man (see
	// meshBody.ts).
	tex?: FaceTex;
	// His head with depth, made from his face's drawing (a trial - see
	// headGeo.ts, gpu/look.ts `head3d`).
	deep?: HeadDeep;
	// ... made, and not drawn yet: the rest of his set still to come in (see
	// HeadSet) - put on the card meanwhile (see gpu/scene.ts), his page copy
	// let go of.
	made?: HeadDeep;
	// Its picture painted again, let go of: a new one on `to` once it is (see
	// putOn, figure.ts pictured) - or for the first time (`done`: then).
	again?: (to: HeadSprite, done?: () => void) => void;
};
// HIS HEAD WITH DEPTH PUT ON - and one made small, his picture let go of: any
// card can draw his cast (see gpu/heads3d.ts deepDrawable), and a phone's
// game had some 5 MB of them on its page, never drawn from again.
const putOn = (sprite: HeadSprite, deep: HeadDeep | undefined) => {
	sprite.deep = deep;
	if (deep?.close) {
		sprite.img.width = 0;
		sprite.img.height = 0;
	}
};

// HIS FACE FOR HIS HEAD (see sculpt.ts): faces.js's drawing of him, as
// plain pixels - what is on his face (his eyes, brows, nose, mouth, beard,
// lines, headband: RGBA), and apart from that where his hair is (how much,
// a byte a pixel) - over the part of its 400 x 600 box from (x0, y0),
// `scale` pixels to its unit. And where his hair comes to: down his
// forehead, down by his temples.
export type FaceTex = {
	w: number;
	h: number;
	x0: number;
	y0: number;
	scale: number;
	feat: Uint8ClampedArray;
	hair: Uint8ClampedArray;
	hairFront: number;
	hairSide: number;
};
const TEX = { x: 20, y: 40, w: 360, h: 520, scale: 0.4 };

// faces.js draws in a 400 x 600 box: the head is centered near (200, 300),
// about 400 units from the top of the hair to the chin, with the shoulders and
// jersey below it.
const CROP = { x: 20, y: 60, w: 360, h: 445 };
const FACE_CENTER = { x: 200, y: 300 };
const FACE_H = 400;
// (At a computer's frame: on a device whose frames are smaller - a phone's,
// a third of a computer's pixels at most - his drawing no finer than its
// frames could show it, as for every other picture sent the card (see
// gpu/cardSize.ts): 216 x 267 a man was some 14 MB of a phone's page a
// game, 60-odd men, for heads a few dozen pixels high on it.)
const SCALE_TOP = 0.6;
const spriteScale = () =>
	SCALE_TOP *
	Math.min(1, Math.sqrt(detailTop().frame / COMPUTER_STEPS.at(-1)!.frame));

// THE PAGE'S PART OF HIS HEAD, A PIECE AT A TIME BETWEEN THE GAME'S FRAMES
// (see betweenFrames.ts): each of his face's drawings written (a sprite's
// - the rest are written off the page, see headWorker.ts), and each made
// a picture - as many pieces after each frame as there is time for.
// (Each kind of piece timed by itself - see betweenFrames.ts: a drawing
// written, a drawing made pixels.)
const pieceOf =
	(turns: (go: () => void) => void) =>
	<T>(work: () => T): Promise<T> =>
		new Promise((resolve, reject) => {
			turns(() => {
				try {
					resolve(work());
				} catch (error) {
					reject(error);
				}
			});
		});
// (First, while a picture is kept under black till they are in - `held`, as
// its court says: the men of a clip staged already, say. Come up without
// them, theirs were put on a play or two later, seen.)
const picturesHeld = new Set<() => boolean>();
export const pictureHeldOnHeads = (held: () => boolean): (() => void) => {
	picturesHeld.add(held);
	return () => {
		picturesHeld.delete(held);
	};
};
const pictureHeld = () => [...picturesHeld].some((held) => held());
const writeTurn = pieceOf(betweenFrames(undefined, pictureHeld));
const inTurn = pieceOf(betweenFrames(undefined, pictureHeld));
const tileTurn = pieceOf(betweenFrames());

// And as a picture: written in its turn, then painted in its own - from
// the box `from` of it, w x h, in plain memory (see faceSprite).
const facePainted = async (
	face: FaceConfig,
	overrides: Record<string, unknown>,
	w: number,
	h: number,
	from: readonly [number, number, number, number],
) =>
	svgPainted(
		{
			svg: await writeTurn(() => faceSvg(face, overrides)),
			w,
			h,
			from,
			pen: { willReadFrequently: true },
		},
		inTurn,
	);

const FLAT_WAIT_MS = 700;
const faceSprite = async (
	face: FaceConfig,
	colors: [string, string, string] | undefined,
	// (Unless it is what he is there in: a draft pick's - see cap.ts.)
	capOn = false,
	// (Not painted till it is asked for - `flat`: whether it is to be now -
	// his head with depth here already: see loadHead.)
	flat?: () => boolean,
): Promise<HeadSprite> => {
	// Kept in plain memory, not on the graphics card: it is only ever
	// drawn onto the sheet each new picture of him is made on (see
	// sprite.ts), which is in plain memory - and a picture on the card
	// drawn onto one in plain memory is copied back off the card first,
	// every time (a stall of the whole page, each new pose of each man).
	const SCALE = spriteScale();
	const paint = async () => {
		const { canvas, pen: ctx } = await facePainted(
			face,
			noLineOf(face, overridesOf(face, colors, capOn), capOn),
			Math.round(CROP.w * SCALE),
			Math.round(CROP.h * SCALE),
			[CROP.x, CROP.y, CROP.w, CROP.h],
		);
		// (Settled into plain pixels now, not kept as a drawing of the face
		// to be done over whenever it is drawn from.)
		ctx.putImageData(ctx.getImageData(0, 0, canvas.width, canvas.height), 0, 0);
		return canvas;
	};
	let painting = false;
	let askedAt: number | undefined;
	return {
		img: flat ? makeCanvas(0, 0) : await paint(),
		cx: (FACE_CENTER.x - CROP.x) * SCALE,
		cy: (FACE_CENTER.y - CROP.y) * SCALE,
		h: FACE_H * SCALE,
		again: (to, done) => {
			// (Asked for by what draws him, and what draws his head with depth
			// perhaps only a moment from made: once it goes on asking.)
			const now = performance.now();
			askedAt ??= now;
			if (
				painting ||
				(!done && (flat?.() === false || now - askedAt < FLAT_WAIT_MS))
			) {
				done?.();
				return;
			}
			const flatThen = !to.deep;
			painting = true;
			void paint()
				.then(
					(canvas) => {
						painting = false;
						askedAt = undefined;
						// (His head with depth on meanwhile: not wanted - see putOn.)
						if (!(flatThen && to.deep?.close)) {
							to.img = canvas;
						}
					},
					(error) => {
						// (Not asked for over and over: a plain head.)
						logFailed("a head's picture, again", error);
					},
				)
				.finally(done);
		},
	};
};

// His face for his head: drawn twice more - just what is on his face, then
// just his hair - each as plain pixels.
export const faceTex = async (
	face: FaceConfig,
	colors: [string, string, string] | undefined,
	capOn = false,
): Promise<FaceTex> => {
	const base = overridesOf(face, colors, capOn);
	const w = Math.round(TEX.w * TEX.scale);
	const h = Math.round(TEX.h * TEX.scale);
	const layer = async (only: Record<string, unknown>) =>
		svgPixels(
			{
				svg: await writeTurn(() => faceSvg(face, { ...base, ...only })),
				w,
				h,
				from: [TEX.x, TEX.y, TEX.w, TEX.h],
				pen: { willReadFrequently: true },
			},
			inTurn,
		);
	const feat = await layer({
		head: { ...(base.head as object), id: "none" },
		ear: NONE,
		hair: NONE,
		hairBg: NONE,
	});
	// (Not the hair behind his head - with no head in front of it, it would
	// be all over his face: round the back, his haircut is his own.)
	const hairRGBA = await layer({
		head: { ...(base.head as object), id: "none" },
		hairBg: NONE,
		ear: NONE,
		eye: NONE,
		eyebrow: NONE,
		eyeLine: NONE,
		smileLine: NONE,
		miscLine: NONE,
		facialHair: NONE,
		mouth: NONE,
		nose: NONE,
		glasses: NONE,
		accessories: NONE,
	});
	const hair = new Uint8ClampedArray(w * h);
	for (let i = 0; i < w * h; i++) {
		hair[i] = hairRGBA[i * 4 + 3]!;
	}
	// Where his hair comes down to: in the middle of his forehead, and by
	// his temples (faces.js units).
	const lowest = (x0: number, x1: number, below: number) => {
		let y = -1;
		for (let py = 0; py < h; py++) {
			const fy = TEX.y + py / TEX.scale;
			if (fy > below) {
				break;
			}
			for (let fx = x0; fx <= x1; fx += 4) {
				const px = Math.round((fx - TEX.x) * TEX.scale);
				if (hair[py * w + px]! > 128) {
					y = fy;
				}
			}
		}
		return y;
	};
	return {
		w,
		h,
		x0: TEX.x,
		y0: TEX.y,
		scale: TEX.scale,
		feat,
		hair,
		hairFront: lowest(176, 224, 300),
		hairSide: Math.max(lowest(84, 96, 330), lowest(304, 316, 330)),
	};
};

// HIS HEAD WITH DEPTH: his face's drawings written off the page, each made
// a picture here in its turn, his head built from them off the page again
// (see headWorker.ts). A head at a time, all of it, before the next - each
// head in as soon as can be, not all of them a little way along together
// and none in till nearly all are - and those most seen first: the men on
// the floor and the officials, then the benches, then the rest (`rank`:
// 0, 1, 2). (The page and the worker each busy at once all the same: the
// next head's drawings written while this one's are made pictures, this
// one built while the next one's are.)
//
// A head wanted only while its scene is: `signal` goes when the scene does,
// and its heads not begun go with it (none made, his head undefined). Made
// on after the game was left, a game's last heads went on being made into
// the next game's first seconds - its pictures painted on the page between
// that game's frames, a worker of their own building them - for nobody.
type DeepJob = {
	rank: number;
	at: number;
	ask: HeadAsk;
	plan?: Promise<HeadPlan>;
	signal?: AbortSignal;
	// Never seen close, or no room for what that takes: see HeadDeep `far`.
	far: boolean;
	// (Its scene no longer heard once it is begun: the job and its drawings
	// not held by the scene's signal till the scene goes.)
	unlisten?: () => void;
	resolve: (deep: HeadDeep | undefined) => void;
	reject: (e: unknown) => void;
	// His cast wanted, and which head once he is close: see HeadsHow.
	near?: "small" | "whole";
	// (Wanted as made, not only its cast: see closeHead - and whether before
	// any other, which it may turn out to be while it waits its turn.)
	close?: boolean;
	turn?: { first: boolean };
	// (Made only to be kept on the device: see wholeAhead, headAhead.)
	ahead?: boolean;
	// (Where it is kept, once that is known; his cast looked for there, and
	// not there: see loadHeadDeep.)
	place?: HeadPlace;
	looked?: boolean;
};
// HOW A MAN'S HEAD WITH DEPTH IS MADE: whole, as fine as a picture full of
// him can show (true); or his cast (see headCast.ts), drawn of him from any
// way off, and by name the head drawn while he is close - the small one it
// was cast from ("small", a phone's), or one made whole ("whole") - each
// asked for only then (see closeHead).
export type HeadsHow = boolean | "small" | "whole";
const deepJobs: DeepJob[] = [];
// (A phone climbs no step of detail while any are still to come: see
// detail.ts headsComingBy.)
headsComingBy(() => deepJobs.filter((j) => !j.ahead).length + (paging ? 1 : 0));
// (Its scene gone, not begun: none made - see DeepJob.)
const dropDeepJob = (job: DeepJob) => {
	const i = deepJobs.indexOf(job);
	if (i >= 0) {
		deepJobs.splice(i, 1);
		job.resolve(undefined);
	}
};
let deepAsked = 0;
// (Heads with depth made, all told - for the log: see Court3D's start.)
let deepMade = 0;
export const headsDeepMade = () => deepMade;
// (And read back from the device - see headStore.ts.)
let deepRead = 0;
export const headsDeepRead = () => deepRead;
// (A head's drawings being made pictures.)
let paging = false;
// HELD TILL A SCENE IS UP: while any scene is coming up (see holdLaterHeads),
// only the heads it needs first (rank 0 - the men on the floor) are made;
// the rest wait till it is up. All of them at once - the benches', the
// crew's, forty-odd, each a dozen pictures on the page and a head built in a
// worker of its own - came on top of everything else a game's start does:
// its first frames on the card, its first part staged; Alex's friend's
// iPhone 15, 2026-12-10/11, the page closed by the phone in its first
// seconds, game after game.
let holds = 0;
export const holdLaterHeads = (): (() => void) => {
	holds += 1;
	let done = false;
	return () => {
		if (!done) {
			done = true;
			holds -= 1;
			deepNext();
		}
	};
};
const rankOf = (j: DeepJob) => (j.turn?.first ? 0 : j.rank);
const firstJob = () => {
	let best: DeepJob | undefined;
	for (const j of deepJobs) {
		if (
			j.signal?.aborted ||
			(holds > 0 && rankOf(j) > 0) ||
			(j.ahead && (buildingNow() || (j.ask.small && headsAheadHeldNow())))
		) {
			continue;
		}
		if (
			!best ||
			rankOf(j) < rankOf(best) ||
			(rankOf(j) === rankOf(best) && j.at < best.at)
		) {
			best = j;
		}
	}
	return best;
};
const planOf = (job: DeepJob) => {
	if (!job.plan) {
		job.plan = planHead(job.ask);
		// (Waited on when its turn comes.)
		job.plan.catch(() => undefined);
	}
	return job.plan;
};
// (Each drawing made a picture in plain memory, read back - and let go of
// once it is pixels: not kept, thirteen a head, till it is collected.)
const tilePixels = (svg: string) =>
	svgPixelsSoon(
		{
			svg: tileSized(svg, TILE),
			w: TILE.w,
			h: TILE.h,
			pen: { willReadFrequently: true },
		},
		tileTurn,
	);
// (A small head's, all at once: see faceLayers.ts tileSheet.)
const sheetPixels = async (
	svgs: readonly string[],
): Promise<(Uint8ClampedArray | undefined)[]> => {
	const drawn = svgs.filter(Boolean);
	if (drawn.length === 0) {
		return svgs.map(() => undefined);
	}
	const { px } = await svgPixelsSoon(
		{ ...tileSheet(drawn, SMALL_TILE), pen: { willReadFrequently: true } },
		tileTurn,
	);
	const tiles = sheetTiles(await px, drawn.length, SMALL_TILE);
	return svgs.map((svg) => (svg ? tiles.shift() : undefined));
};
// (The page short of memory - see memory.ts: the next head begun once it
// is not. A head made is kept - its pictures and shape on the page till he
// is first drawn, on the card all game - and its making the worker's own
// memory besides; his head as it always was meanwhile.)
let heldShort = false;
// HEADS WITH DEPTH HELD TO THEIR SHARE OF A PHONE'S BUDGET (see
// phoneBudget.ts): the players, the officials and the coaches always (rank
// 0 and 1: drawn as one set - see HeadSet - so one of them left out would
// leave all of them flat; held, like everything, to the page's whole room:
// see pacedOut); the rest of the crew's whole only while the heads the page
// holds leave room for one more's close-up parts - past it, made without
// them (see HeadDeep `far`): nothing of him left on the page once the card
// has him, and soft if the picture ever comes in close. Everyone who could
// be seen got one at once: some 120 a game on Alex's iPhone, 2026-12-16,
// and the page closed under them. (Past it they were drawn flat for good,
// once: the benches and the crew flat beside the men on the floor with
// depth - Alex, 2026-12-21: never half and half. Then they waited for room,
// and there was never any - a man's close-up parts are kept as long as he
// is there: half the crew made and never drawn so, all of them flat all
// game, their drawings painted over again each time a head turned, and the
// phone never off its lean step - see detail.ts - 2026-12-22.)
const HEAD_BYTES = 2 * 2 ** 20;
// AND NONE MADE WHILE THEY WAIT (see detail.ts headsHeldNow), on a phone: a
// clip up, a game being built beside the page - those asked for wait, and
// are made once it is over.
// (Looked at again as the step changes, and now and then meanwhile.)
let heldHeard = false;
let heldLook: ReturnType<typeof setTimeout> | undefined;
const lookAgain = () => {
	if (!heldLook) {
		heldLook = setTimeout(() => {
			heldLook = undefined;
			deepNext();
		}, 2500);
	}
};
const heldHere = () => {
	if (!heldHeard) {
		heldHeard = true;
		onDetailChange(() => deepNext());
	}
	const held = headsHeldNow();
	if (held && deepJobs.length > 0) {
		lookAgain();
	}
	return held;
};
// AND ON A PHONE, ONE AT A TIME WITH ROOM BETWEEN THEM. A climb, a game's
// start: every head asked for was begun the
// moment the one before was built: 24 heads in 10 s on Ben's iPhone 15
// (build 0501, 2026-12-20), heads 0 -> 41 MB, the 2D canvases their
// drawings are painted on 25 -> 65, as the pregame show gave way to the
// game - and the page gone. So a phone's next head is begun only a while
// after the last was built (its drawings' canvases collected, its pictures
// on the card meanwhile), and only with room on the page for a few more
// (see held.ts pageRoom): the heads come in over half a minute, the page
// never holding more than a head or two of them at once. (A head read back
// from the device - see headStore.ts - none of that: nothing painted, no
// worker, only its own bytes on the page till the card has it; the next
// read a moment after.)
//
// NOT WHILE A PICTURE WAITS ON THEM: a press conference stays under its
// team's colors till the last of its men's heads is in, and these gaps were
// 3 s of the 6 it took (2026-12-22). Till it is told they are in, each head
// it waits for (rank 0) is begun as the one before it is built - still one
// at a time, still only with room on the page. Only there: a team's day,
// waited on by nobody, went from 520 to 590 MB at its most without them.
const HEAD_GAP_MS = 1500;
let waitedOn = 0;
export const headsWaitedOn = (): (() => void) => {
	waitedOn += 1;
	let over = false;
	return () => {
		if (!over) {
			over = true;
			waitedOn -= 1;
		}
	};
};
const READ_GAP_MS = 150;
const HEAD_ROOM = 4 * HEAD_BYTES;
// (A head made small - see headGeo.ts HEAD_SMALL: its drawings a quarter of
// the pixels, painted on one canvas let go of there and then, all of it that
// stays on the page some 20 KB: hardly a gap - a quarter of a second of it was
// most of what a phone's head took - and room for its making.)
const SMALL_GAP_MS = 60;
const SMALL_ROOM = HEAD_BYTES;
let nextAt = -Infinity;
let gapLook: ReturnType<typeof setTimeout> | undefined;
const pacedOut = (job: DeepJob): boolean => {
	if (!coarseHere()) {
		return false;
	}
	const wait = nextAt - performance.now();
	const roomy = pageRoom() >= (job.ask.small ? SMALL_ROOM : HEAD_ROOM);
	if (wait <= 0 && roomy) {
		return false;
	}
	if (!gapLook) {
		gapLook = setTimeout(
			() => {
				gapLook = undefined;
				deepNext();
			},
			Math.max(wait, roomy ? 0 : HEAD_GAP_MS),
		);
	}
	return true;
};
const deepNext = () => {
	const job = paging || heldShort || heldHere() ? undefined : firstJob();
	if (!job) {
		// (Those to be made once nothing is being built: looked at again.)
		if (deepJobs.some((j) => j.ahead)) {
			lookAgain();
		}
		return;
	}
	if (pacedOut(job)) {
		return;
	}
	if (
		job.rank > 1 &&
		!job.far &&
		!job.ask.small &&
		!roomFor("heads", HEAD_BYTES)
	) {
		job.far = true;
	}
	if (memoryShort()) {
		heldShort = true;
		whenMemoryEases(() => {
			heldShort = false;
			deepNext();
		});
		return;
	}
	deepJobs.splice(deepJobs.indexOf(job), 1);
	job.unlisten?.();
	paging = true;
	const pageFree = () => {
		paging = false;
		deepNext();
	};
	void (async () => {
		// (Kept on the device: read back - see headStore.ts.)
		const place =
			job.place ?? (await headPlace(job.ask).catch(() => undefined));
		// (Made small, only its cast on the page - see headCast.ts.)
		const lean = (deep: HeadDeep) => leanOf(job, deep, place);
		if (
			job.ahead &&
			(!place || (await (job.ask.small ? castKept : headKept)(place)))
		) {
			pageFree();
			job.resolve(undefined);
			return;
		}
		// (Its cast looked for already, and not there: nor is the rest of it.)
		const kept = place && !job.looked ? await storedHead(place) : undefined;
		if (kept) {
			deepRead += 1;
			nextAt = performance.now() + READ_GAP_MS;
			pageFree();
			if (kept.cast && !job.close) {
				job.resolve(lean(kept));
				return;
			}
			holdSize("heads", kept, sizeOf(kept), kept);
			kept.far = job.far;
			job.resolve(kept);
			return;
		}
		let tiles: (Uint8ClampedArray | undefined)[];
		let tone: HeadTone;
		try {
			const plan = await planOf(job);
			tone = plan.tone;
			// (The next head's drawings written meanwhile.)
			const next = firstJob();
			if (next) {
				void planOf(next);
			}
			// (Each picture loaded in turn - the page reads each drawing as it
			// loads it, a few at once a frame dropped on a phone - and each
			// made pixels in its turn, as many after each frame as there is
			// time for.)
			if (job.ask.small) {
				tiles = await sheetPixels(plan.tiles);
			} else {
				const made: Promise<Uint8ClampedArray | undefined>[] = [];
				for (const svg of plan.tiles) {
					made.push(
						svg ? (await tilePixels(svg)).px : Promise.resolve(undefined),
					);
				}
				tiles = await Promise.all(made);
			}
		} catch (error) {
			logFailed("a head with depth's drawings", error);
			pageFree();
			job.reject(error);
			return;
		}
		// (On a phone, the next head's drawings not begun till this one is
		// built - see HEAD_GAP_MS; elsewhere, made meanwhile.)
		const paced = coarseHere();
		if (!paced) {
			pageFree();
		}
		try {
			// (One made small: its cast alone made, sent here and kept - some
			// 20 KB of the half a MB it all is. Who is close enough for the
			// rest of it is made again: see closeHead.)
			const castOnly = !!job.ask.small && !job.close;
			const deep = await buildHeadDeep(
				tiles,
				castOnly ? { ...tone, castOnly } : tone,
			);
			deepMade += 1;
			nextAt =
				performance.now() +
				(waitedOn > 0 && job.rank === 0
					? 0
					: job.ask.small
						? SMALL_GAP_MS
						: HEAD_GAP_MS);
			// (Kept as it was made, before anything here touches it.)
			if (deep && place) {
				if (deep.cast && castOnly) {
					const light = castOf(deep);
					storeCast(place, light, sizeOf(light));
				} else {
					storeHead(place, deep, sizeOf(deep));
				}
			}
			if (job.ahead) {
				job.resolve(undefined);
				return;
			}
			if (deep) {
				deep.far = job.far;
			}
			job.resolve(deep?.cast && !job.close ? lean(deep) : deep);
		} finally {
			if (paced) {
				pageFree();
			}
		}
	})();
};
// (His cast alone, of all his head: what of him stays on the page.)
const leanOf = (
	job: Pick<DeepJob, "ask" | "near" | "rank" | "signal">,
	deep: HeadDeep,
	place: HeadPlace | undefined,
): HeadDeep => {
	const light = castOf(deep);
	letGoWhole(deep);
	letGoHeld(deep);
	const turn = { first: false };
	let coming: Promise<HeadDeep | undefined> | undefined;
	light.close = (first = false) => {
		turn.first ||= first;
		coming ??= closeHead(job.ask, job.near === "whole", turn).finally(() => {
			coming = undefined;
			turn.first = false;
		});
		return coming;
	};
	holdSize("heads", light, sizeOf(light), light);
	if (job.near === "whole" && job.rank <= 1 && place) {
		wholeAhead(job);
	}
	return light;
};
const pushJob = (job: DeepJob) => {
	deepJobs.push(job);
	const { signal } = job;
	if (signal) {
		const drop = () => dropDeepJob(job);
		signal.addEventListener("abort", drop, { once: true });
		job.unlisten = () => signal.removeEventListener("abort", drop);
	}
	deepNext();
};
// HIS HEAD ONCE HE IS CLOSE (see HeadDeep `close`): the small one his cast
// is of, or one made whole (see HeadsHow) - read back, or made where it is
// not kept. (A whole one after the casts of the men and the coaches still to
// come: those are who is drawn at all.)
const closeHead = async (
	{ small, ...rest }: HeadAsk,
	whole: boolean,
	turn: { first: boolean },
): Promise<HeadDeep | undefined> => {
	const ask: HeadAsk = whole ? rest : { ...rest, small };
	const place = await headPlace(ask).catch(() => undefined);
	const kept = place ? await storedHead(place) : undefined;
	if (kept) {
		holdSize("heads", kept, sizeOf(kept), kept);
		return kept;
	}
	return new Promise((resolve, reject) => {
		pushJob({
			rank: whole ? 1 : 0,
			at: deepAsked++,
			ask,
			far: false,
			close: true,
			turn,
			resolve,
			reject,
		});
	});
};
// HIS WHOLE HEAD MADE BEFORE HE IS CLOSE, and kept on the device: the men's
// of a game, its officials' and its coaches' - after every cast there is to
// make, and only once no game is being built beside the page. Then the first
// picture close on a man has his own face in a frame or two, not half a
// second into it. (None on a phone: hardly ever is a man so close there - see gpu/heads3d.ts CAST_R.)
const wholeAhead = ({
	ask: { small: _, ...ask },
	signal,
}: Pick<DeepJob, "ask" | "signal">) => {
	if (signal?.aborted) {
		return;
	}
	pushJob({
		rank: 3,
		at: deepAsked++,
		ask,
		signal,
		far: false,
		ahead: true,
		resolve: () => undefined,
		reject: () => undefined,
	});
};
// (What his head is made from. His team's colors only if something drawn on
// his head has them - a headband, a few beards: a man traded, or in another
// uniform, has the head he had.)
const askOf = (
	face: FaceConfig,
	colors: [string, string, string] | undefined,
	{
		capOn = false,
		bare = false,
		grow = true,
		beards = true,
		small = false,
	}: Partial<
		Record<"capOn" | "bare" | "grow" | "beards" | "small", boolean>
	> = {},
): HeadAsk => ({
	face,
	colors: teamColored(face) ? colors : undefined,
	capOn,
	bare,
	grow,
	beards,
	drawn: HEADS.drawn,
	sculpt: HEAD_SCULPT.on,
	...(small && { small: true }),
});
// HIS CAST LOOKED FOR FIRST, whatever else is on. A head kept on the device
// is 20 KB read back, all of a game's in one go (see headStore.ts storedCast):
// nothing painted, no worker - none of what heads wait for (a game being
// built, the page short of room, those before it in line: see deepNext) is
// anything to it. In the one line with those to be made, all of a game's were
// drawn flat till the last builder was down and the last new man made - and in
// a clip, over before that, always.
const castFor = async (job: DeepJob): Promise<HeadDeep | undefined> => {
	job.place = await headPlace(job.ask).catch(() => undefined);
	const kept = job.place && (await storedCast(job.place));
	job.looked = true;
	if (!kept?.cast) {
		return undefined;
	}
	deepRead += 1;
	return leanOf(job, kept, job.place);
};
export const loadHeadDeep = (
	face: FaceConfig,
	colors: [string, string, string] | undefined,
	capOn = false,
	// (His hair drawn elsewhere: his head bald.)
	bare = false,
	// (His hair real hair grown out of his head - see hairGrown.ts - if it
	// can be: not under a cap.)
	grow = true,
	// (His beard real hair - see beard3d.ts - if it can be; or drawn on his
	// face: the crowd's pictures, see fanHeads.check.browser.ts.)
	beards = true,
	// (How soon: see DeepJob.)
	rank = 1,
	// (Wanted only till this goes: see DeepJob.)
	signal?: AbortSignal,
	// (Never seen close: see HeadDeep `far`.)
	far = false,
	// (Only his cast now, and which head once he is close: see HeadsHow.)
	near?: "small" | "whole",
	// (His cast looked for: here already, or still to be made.)
	looked?: (kept: boolean) => void,
): Promise<HeadDeep | undefined> =>
	new Promise<HeadDeep | undefined>((resolve, reject) => {
		if (signal?.aborted) {
			looked?.(false);
			resolve(undefined);
			return;
		}
		const job: DeepJob = {
			rank,
			at: deepAsked++,
			ask: askOf(face, colors, { capOn, bare, grow, beards, small: !!near }),
			near,
			signal,
			far,
			resolve,
			reject,
		};
		if (!near) {
			looked?.(false);
			pushJob(job);
			return;
		}
		void castFor(job).then((cast) => {
			looked?.(!!cast);
			if (cast || signal?.aborted) {
				resolve(cast);
			} else {
				pushJob(job);
			}
		});
	}).then((deep) => {
		if (deep && bare) {
			deep.bare = true;
			deep.face = face;
			deep.colors = colors;
		}
		return deep;
	});

// HEADS MADE BEFORE THEIR GAME IS WATCHED, only their casts, and kept on the
// device: after every head wanted now, none while a game is being built (see
// firstJob) - so his game, or its clip, has him from its first frame. (One kept
// already: nothing to it. See headsAhead.ts for whose.)
export const headAhead = (
	face: FaceConfig,
	colors: [string, string, string] | undefined,
): Promise<void> =>
	new Promise((resolve) => {
		const done = () => {
			resolve();
		};
		pushJob({
			rank: 3,
			at: deepAsked++,
			ask: askOf(face, colors, { small: true }),
			far: false,
			ahead: true,
			resolve: done,
			reject: done,
		});
	});

// A SET OF HEADS DRAWN ONE WAY: none of them with depth till all of them
// are. Each head with depth comes in as it is made - on a phone a few
// seconds apart, many more a game than it has the room to make at once -
// and each was drawn so as soon as it was in: half the men on the floor
// with depth and half drawn flat, for the first minute of a game on a
// computer, for most of one on a phone (Alex, 2026-12-21: "I really don't
// like on mobile how half the time it has drawn faces and half the time the
// 3D heads"). So a scene's heads are asked for as a set - the men on the
// floor, the benches, the officials and the coaches one; the rest of the
// crew round the floor another (see courtLooks.ts) - each head in held on
// his sprite as made, not drawn (see HeadSprite made), and all of them put
// on at once once the set's last is in. Once it has been, any asked for
// after (a face that changed) goes on as it comes in. (`later`: when they
// are put on, the last of them in - handed what puts them on: at the next
// cut, not in the middle of a play - see courtLooks.ts headsTurn.)
export type HeadSet = {
	// His head with depth, as it comes in: held, then drawn with the rest.
	hold: (sprite: HeadSprite, deep: Promise<HeadDeep | undefined>) => void;
	// All of the set asked for, for now (more may come: each held too, the
	// set not drawn till they are in).
	asked: () => void;
	// Drawn with depth (all its heads in).
	readonly shown: boolean;
	// Its heads never seen close (see HeadDeep `far`).
	readonly far: boolean;
	// Of its men with no picture of their flat heads (their heads with depth
	// here from the start: see loadHead), how many are having one painted.
	readonly painting: number;
	// Whether they are drawn flat meanwhile: all of it asked for, and some of
	// them still to be made.
	readonly flat: boolean;
};
export const headSet = (
	name: string,
	onShown?: () => void,
	// (Never seen close: see HeadDeep `far`.)
	far = false,
	// (When they are put on: see above.)
	later: (show: () => void) => void = (show) => show(),
): HeadSet => {
	const from = performance.now();
	let waiting = 0;
	let all = false;
	let due = false;
	let shown = false;
	const held: HeadSprite[] = [];
	// THEIR FLAT HEADS, painted only if some of the set are still to be made:
	// all of them kept on the device, as most games', and none is ever drawn
	// flat - a picture each, a third of a tenth of a second of a phone's page,
	// was most of what its start did for his head.
	let painting = 0;
	const flats = () => {
		for (const sprite of held) {
			if (sprite.img.width === 0 && sprite.again) {
				painting += 1;
				sprite.again(sprite, () => {
					painting -= 1;
				});
			}
		}
	};
	const look = () => {
		if (due || shown || !all || waiting > 0) {
			return;
		}
		due = true;
		// (One of them with no picture of his flat head: nothing of him to go
		// on being drawn till a cut.)
		if (held.some(({ img }) => img.width === 0)) {
			show();
		} else {
			later(show);
		}
	};
	const show = () => {
		shown = true;
		let n = 0;
		for (const sprite of held) {
			if (sprite.made) {
				putOn(sprite, sprite.made);
				sprite.made = undefined;
				n += 1;
			}
		}
		held.length = 0;
		// (None of them could be made.)
		if (n > 0) {
			logLine(
				`heads with depth: ${name}'s ${n} in, all drawn with depth from now (${((performance.now() - from) / 1000).toFixed(1)} s, ${deepRead} read back from this device and ${deepMade} made so far)`,
			);
		}
		onShown?.();
	};
	return {
		hold: (sprite, deep) => {
			waiting += 1;
			void deep
				.then(
					(d) => {
						if (!d) {
							return;
						}
						if (shown) {
							putOn(sprite, d);
						} else {
							sprite.made = d;
							held.push(sprite);
							if (all && !due && waiting > 1) {
								flats();
							}
						}
					},
					() => undefined,
				)
				.finally(() => {
					waiting -= 1;
					look();
				});
		},
		asked: () => {
			all = true;
			if (waiting > 0) {
				flats();
			}
			look();
		},
		get painting() {
			return painting;
		},
		get flat() {
			return shown || (all && !due);
		},
		get shown() {
			return shown;
		},
		far,
	};
};

// WHO DRAWS HIS HAIR: his head, as drawn (see headGeo.ts), or a head of
// hair of its own over it (set by what draws that: true for a face whose
// hair it draws) - his head then bald under it (see HeadDeep `bare`). Not
// under a cap: his head's own.
export const headHair = {
	elsewhere: (_face: FaceConfig) => false,
};

export type HeadLook = {
	sprite?: HeadSprite;
	skin: string;
	hair: string;
};

// His face for his head, drawn in its turns (see inTurn) - for a head drawn
// before he was wanted as a man.
export const loadFaceTex = (
	face: FaceConfig,
	colors: [string, string, string] | undefined,
): Promise<FaceTex> => faceTex(face, colors);

export const loadHead = async (
	face: FaceConfig | undefined,
	colors: [string, string, string] | undefined,
	capOn = false,
	// (His face for his head too, if he is drawn as a man - see sculpt.ts.)
	withTex = false,
	// (And his head with depth - see headGeo.ts: wherever he is drawn, a
	// game or any scene, once they are on - see gpu/look.ts `head3d`.)
	withDeep: HeadsHow = GL_LOOK.head3d,
	// (How soon his head with depth: see loadHeadDeep.)
	rank = 1,
	// (Wanted only till this goes: see loadHeadDeep.)
	signal?: AbortSignal,
	// (Drawn with the rest of his set: see HeadSet.)
	set?: HeadSet,
): Promise<{
	sprite?: HeadSprite;
	skin?: string;
	// His head with depth, on the sprite once it is in (undefined if it
	// could not be made).
	deep?: Promise<HeadDeep | undefined>;
}> => {
	try {
		if (face) {
			// (His head with depth asked for with his head's picture, in its
			// place in line - see DeepJob; his head as it always was until it
			// is in.)
			const capped = capOn && CAPS.has(face.accessories?.id);
			const bare = !capped && headHair.elsewhere(face);
			let looked!: (kept: boolean) => void;
			const kept = new Promise<boolean>((resolve) => {
				looked = resolve;
			});
			const deep = withDeep
				? loadHeadDeep(
						face,
						colors,
						capOn,
						bare,
						true,
						true,
						rank,
						signal,
						set?.far,
						withDeep === true ? undefined : withDeep,
						looked,
					)
				: undefined;
			deep?.catch(() => undefined);
			// (His cast here already: no picture of his flat head, unless he is
			// drawn so after all - see HeadSet `flat`.)
			const sprite = await faceSprite(
				face,
				colors,
				capOn,
				deep && (await kept) ? () => set?.flat ?? true : undefined,
			);
			if (withTex) {
				sprite.tex = await faceTex(face, colors, capOn);
			}
			if (deep && set) {
				set.hold(sprite, deep);
			}
			const on = set
				? deep?.catch(() => undefined)
				: deep?.then(
						(d) => {
							putOn(sprite, d);
							return d;
						},
						() => undefined,
					);
			return { sprite, ...(on ? { deep: on } : {}) };
		}
	} catch (error) {
		// A face that will not draw just leaves him with a plain head.
		logFailed("a head's picture", error);
	}
	return {};
};
