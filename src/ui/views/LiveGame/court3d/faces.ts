import {
	makeCanvas,
	type PicCanvas,
	svgPainted,
	svgPixels,
} from "./canvases.ts";
import type { FaceConfig } from "facesjs";
import type { HeadDeep } from "./headGeo.ts";
import { HEAD_SCULPT } from "./headSculpt.ts";
import { buildHead, headsDone } from "./headWorker.ts";
import { loadPlain, plainHead } from "./plainHead.ts";
import { betweenFrames } from "./betweenFrames.ts";
import { memoryShort, whenMemoryEases } from "./memory.ts";
import {
	CAPS,
	faceSvg,
	headColors,
	noLineOf,
	NONE,
	overridesOf,
	teamColored,
	type HeadAsk,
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
import { buildingNow, holdSize, pageRoom, roomFor, sizeOf } from "./held.ts";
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
	// His head with depth, made from his face's drawing (see headGeo.ts,
	// gpu/look.ts `head3d`).
	deep?: HeadDeep;
	// ... and what stands in for it till it is made (see plainHead.ts).
	plain?: HeadDeep;
	// Its picture painted: only for what has no graphics card to draw him with
	// depth (see figure.ts pictured) - a new one on `to` once it is.
	again?: (to: HeadSprite) => void;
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

// HIS FACE'S DRAWING PAINTED A PIECE AT A TIME BETWEEN THE GAME'S FRAMES (see
// betweenFrames.ts), where it is wanted at all (see loadHead): written, then
// made a picture - as many pieces after each frame as there is time for.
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
export const faceSprite = async (
	face: FaceConfig,
	colors: [string, string, string] | undefined,
	// (Unless it is what he is there in: a draft pick's - see cap.ts.)
	capOn = false,
	// (Not painted till it is asked for: see HeadSprite `again`.)
	later = false,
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
		img: later ? makeCanvas(0, 0) : await paint(),
		cx: (FACE_CENTER.x - CROP.x) * SCALE,
		cy: (FACE_CENTER.y - CROP.y) * SCALE,
		h: FACE_H * SCALE,
		again: (to) => {
			// (Asked for by what draws him with no card, and by a game's first
			// frames before it has its own: once it goes on asking.)
			const now = performance.now();
			askedAt ??= now;
			if (painting || now - askedAt < FLAT_WAIT_MS) {
				return;
			}
			painting = true;
			void paint().then(
				(canvas) => {
					painting = false;
					askedAt = undefined;
					to.img = canvas;
				},
				(error) => {
					// (Not asked for over and over: a plain head.)
					logFailed("a head's picture", error);
				},
			);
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

// HIS HEAD WITH DEPTH, made off the page, all of it (see headWorker.ts): those
// most seen first - the men on the floor and the officials, then the benches,
// then the rest (`rank`: 0, 1, 2).
//
// A head wanted only while its scene is: `signal` goes when the scene does,
// and its heads not begun go with it (none made, his head undefined). Made
// on after the game was left, a game's last heads went on being made into
// the next game's first seconds, for nobody.
type DeepJob = {
	rank: number;
	at: number;
	ask: HeadAsk;
	signal?: AbortSignal;
	// Never seen close, or no room for what that takes: see HeadDeep `far`.
	far: boolean;
	// (Its scene no longer heard once it is begun: the job not held by the
	// scene's signal till the scene goes.)
	unlisten?: () => void;
	resolve: (deep: HeadDeep | undefined) => void;
	// His cast wanted, and which head once he is close: see HeadsHow.
	near?: "small" | "whole";
	// (Whether before any other, which it may turn out to be while it waits its
	// turn: see closeHead.)
	turn?: { first: boolean };
	// (Made only to be kept on the device: once nothing is being built - see
	// wholeAhead, headAhead - or beside it, see smallAhead.)
	ahead?: "idle" | "beside";
	// (Where it is kept, once that is known; looked for there, and not there.)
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
headsComingBy(() => deepJobs.filter((j) => !j.ahead).length + going.size);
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
// (Those being made now.)
const going = new Set<DeepJob>();
// HELD TILL A SCENE IS UP: while any scene is coming up (see holdLaterHeads),
// of the whole heads only those it needs first (rank 0 - the men on the
// floor) are made; the rest wait till it is up. All of them at once - the
// benches', the crew's, forty-odd, some MB of the page each till it is on the
// card - came on top of everything else a game's start does: its first
// frames on the card, its first part staged; Alex's friend's iPhone 15,
// 2026-12-10/11, the page closed by the phone in its first seconds, game after
// game.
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
// (Only ever a cast, 20 KB of it: see faceLayers.ts HeadAsk.)
const isCast = (j: DeepJob) => !!j.ask.castOnly;
const firstJob = (casts: boolean, held = false) => {
	let best: DeepJob | undefined;
	// (Made beside a game being built, the heads' worker up already - but not
	// before the casts it is up for: see smallAhead.)
	const castsLeft = [...deepJobs, ...going].some((j) => isCast(j) && !j.ahead);
	for (const j of deepJobs) {
		if (
			isCast(j) !== casts ||
			j.signal?.aborted ||
			(holds > 0 && !casts && rankOf(j) > 0) ||
			(held && !j.turn?.first && (castsLeft || j.ahead !== "beside")) ||
			(j.ahead === "idle" && (buildingNow() || (casts && headsAheadHeldNow())))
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
// (The page short of memory - see memory.ts: the next head begun once it
// is not. What stands in for him on him meanwhile.)
let heldShort = false;
// WHOLE HEADS HELD TO THEIR SHARE OF A PHONE'S BUDGET (see phoneBudget.ts): the
// players, the officials and the coaches always (rank 0 and 1 - held, like
// everything, to the page's whole room: see pacedOut); the rest of the crew's
// only while the heads the page holds leave room for one more's close-up
// parts - past it, made without them (see HeadDeep `far`): nothing of him
// left on the page once the card has him, and soft if the picture ever comes
// in close. (Everyone who could be seen got one at once: some 120 a game on
// Alex's iPhone, 2026-12-16, and the page closed under them.)
const HEAD_BYTES = 2 * 2 ** 20;
// AND NONE MADE WHILE THEY WAIT (see detail.ts headsHeldNow), on a phone: a
// game being built beside the page - those asked for wait, and are made once
// it is over. But whoever the picture is about to be in close on (`first`: see
// gpu/heads3d.ts nearOf), asked for some seconds before: his alone, made then
// and there, or he fills the picture with a head made to be seen small.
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
// start: every head asked for was begun the moment the one before was built:
// 24 heads in 10 s on Ben's iPhone 15 (build 0501, 2026-12-20), heads 0 ->
// 41 MB as the pregame show gave way to the game - and the page gone. So a
// phone's next head is begun only a while after the last was built (it on the
// card meanwhile), and only with room on the page for a few more (see held.ts
// pageRoom): the page never holding more than a head or two of them at once.
// (A head read back from the device - see headStore.ts - none of that: no
// worker, only its own bytes on the page till the card has it; the next read a
// moment after.)
//
// NOT WHILE A PICTURE WAITS ON THEM: a press conference stays under its
// team's colors till the last of its men's heads is in, and these gaps were
// 3 s of the 6 it took (2026-12-22). Till it is told they are in, each head
// it waits for (rank 0) is begun as the one before it is built - still one
// at a time, still only with room on the page. Only there: a team's day,
// waited on by nobody, went from 520 to 590 MB at its most without them.
//
// NOR HEADS SEEN SMALL (see isCast): made off the page, some 20 KB each, and
// that all of it that ever comes here.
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
// (So many handed to the worker at once: the next there as it ends the one
// before - and no more, so whoever is wanted sooner is not behind them.)
const CASTS_GOING = 3;
const WHOLE_GOING = 2;
let nextAt = -Infinity;
let gapLook: ReturnType<typeof setTimeout> | undefined;
const pacedOut = (): boolean => {
	if (!coarseHere()) {
		return false;
	}
	const wait = nextAt - performance.now();
	const roomy = pageRoom() >= HEAD_ROOM;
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
const goingOf = (casts: boolean) =>
	[...going].filter((j) => isCast(j) === casts).length;
const nextOf = (casts: boolean) =>
	casts
		? goingOf(true) < CASTS_GOING
			? firstJob(true)
			: undefined
		: goingOf(false) < (coarseHere() ? 1 : WHOLE_GOING)
			? firstJob(false, heldHere() || goingOf(true) > 0)
			: undefined;
const deepNext = () => {
	// (Those to be made once nothing is being built: looked at again.)
	if (deepJobs.some((j) => j.ahead)) {
		lookAgain();
	}
	for (const casts of [true, false]) {
		for (
			let job = heldShort ? undefined : nextOf(casts);
			job && (casts || !pacedOut());
			job = nextOf(casts)
		) {
			if (memoryShort()) {
				heldShort = true;
				whenMemoryEases(() => {
					heldShort = false;
					deepNext();
				});
				return;
			}
			begin(job);
		}
	}
};
const begin = (job: DeepJob) => {
	deepJobs.splice(deepJobs.indexOf(job), 1);
	job.unlisten?.();
	going.add(job);
	if (job.rank > 1 && !isCast(job) && !roomFor("heads", HEAD_BYTES)) {
		job.far = true;
	}
	void made(job)
		.catch((error) => {
			logFailed("a head with depth", error);
			return undefined;
		})
		.then((deep) => {
			going.delete(job);
			job.resolve(deep);
			deepNext();
			if (
				going.size === 0 &&
				!deepJobs.some((j) => j.ahead === "beside") &&
				(deepJobs.length === 0 || heldHere())
			) {
				headsDone();
			}
		});
};
const made = async (job: DeepJob): Promise<HeadDeep | undefined> => {
	const cast = isCast(job);
	const place = job.place ?? (await headPlace(job.ask).catch(() => undefined));
	if (job.ahead && (!place || (await (cast ? castKept : headKept)(place)))) {
		return undefined;
	}
	// (Kept on the device: read back - see headStore.ts.)
	const kept = place && !job.looked ? await storedHead(place) : undefined;
	if (kept) {
		deepRead += 1;
		nextAt = performance.now() + READ_GAP_MS;
		holdSize("heads", kept, sizeOf(kept), kept);
		kept.far = job.far;
		return kept;
	}
	const deep = await buildHead(job.ask);
	deepMade += 1;
	if (!cast) {
		nextAt =
			performance.now() +
			(job.ahead === "beside"
				? READ_GAP_MS
				: waitedOn > 0 && job.rank === 0
					? 0
					: HEAD_GAP_MS);
	}
	// (Kept as it was made, before anything here touches it.)
	if (deep && place) {
		(cast ? storeCast : storeHead)(place, deep, sizeOf(deep));
	}
	if (!deep || job.ahead) {
		return undefined;
	}
	if (cast) {
		return withClose(job, deep, place);
	}
	deep.far = job.far;
	return deep;
};
// (His cast, and how the rest of him is had once he is close.)
const withClose = (
	job: Pick<DeepJob, "ask" | "near" | "rank" | "signal">,
	cast: HeadDeep,
	place: HeadPlace | undefined,
): HeadDeep => {
	const turn = { first: false };
	let coming: Promise<HeadDeep | undefined> | undefined;
	cast.close = (first = false) => {
		if (first && !turn.first) {
			turn.first = true;
			if (coming) {
				deepNext();
			}
		}
		coming ??= closeHead(job.ask, job.near === "whole", turn).finally(() => {
			coming = undefined;
			turn.first = false;
		});
		return coming;
	};
	if (job.near === "whole" && job.rank <= 1 && place) {
		wholeAhead(job);
	}
	if (job.near === "small" && job.rank === 0 && place) {
		smallAhead(job);
	}
	return cast;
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
	{ small, castOnly: _, ...rest }: HeadAsk,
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
	return new Promise((resolve) => {
		pushJob({
			rank: whole ? 1 : 0,
			at: deepAsked++,
			ask,
			far: false,
			turn,
			// (Looked for again as its turn comes: made ahead by then, maybe.)
			place,
			resolve,
		});
	});
};
// HIS WHOLE HEAD MADE BEFORE HE IS CLOSE, and kept on the device: the men's
// of a game, its officials' and its coaches' - after every cast there is to
// make, and only once no game is being built beside the page. Then the first
// picture close on a man has his own face in a frame or two, not half a
// second into it. (None on a phone: hardly ever is a man so close there - see gpu/heads3d.ts CAST_R.)
const wholeAhead = ({
	ask: { small: _, castOnly: __, ...ask },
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
		ahead: "idle",
		resolve: () => undefined,
	});
};
// AND ON A PHONE, THE SMALL ONE OF WHO STARTS: the pregame show goes from one of
// them to the next, close, some seconds apart. Made only as each came up, the
// heads' worker was started afresh for every one of them - six times in twenty
// seconds, its code read and made again each time, beside the game's builder at
// its most: a spike of 40 MB and more (2026-12-27). So they are made one after
// another as the casts are done, by the worker that is up, and kept on the
// device; as each is close, his is read back.
const smallAhead = ({
	ask: { castOnly: _, ...ask },
	signal,
}: Pick<DeepJob, "ask" | "signal">) => {
	if (signal?.aborted) {
		return;
	}
	pushJob({
		rank: 2,
		at: deepAsked++,
		ask,
		signal,
		far: false,
		ahead: "beside",
		resolve: () => undefined,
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
		cast = false,
	}: Partial<
		Record<"capOn" | "bare" | "grow" | "beards" | "cast", boolean>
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
	...(cast && { small: true, castOnly: true }),
});
// HIS CAST LOOKED FOR FIRST, whatever else is on. A head kept on the device
// is 20 KB read back, all of a game's in one go (see headStore.ts storedCast):
// no worker, and none before it in line.
const castFor = async (job: DeepJob): Promise<HeadDeep | undefined> => {
	job.place = await headPlace(job.ask).catch(() => undefined);
	const kept = job.place && (await storedCast(job.place));
	job.looked = true;
	if (!kept?.cast) {
		return undefined;
	}
	deepRead += 1;
	holdSize("heads", kept, sizeOf(kept), kept);
	return withClose(job, kept, job.place);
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
): Promise<HeadDeep | undefined> =>
	new Promise<HeadDeep | undefined>((resolve) => {
		if (signal?.aborted) {
			resolve(undefined);
			return;
		}
		const job: DeepJob = {
			rank,
			at: deepAsked++,
			ask: askOf(face, colors, { capOn, bare, grow, beards, cast: !!near }),
			near,
			signal,
			far,
			resolve,
		};
		if (!near) {
			pushJob(job);
			return;
		}
		void castFor(job).then((cast) => {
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
		pushJob({
			rank: 3,
			at: deepAsked++,
			ask: askOf(face, colors, { cast: true }),
			far: false,
			ahead: "idle",
			resolve: () => resolve(),
		});
	});

// A SCENE'S HEADS AS A SET - the men on the floor, the benches, the officials
// and the coaches one; the rest of the crew round the floor another (see
// courtLooks.ts) -, for what waits on all of them: a scene of its own not shown
// till its men have theirs. Each is on him as soon as it is made. (They waited
// for the last of their set, once, all of them drawn flat meanwhile: half the
// men on the floor flat and half with depth was seen - Alex, 2026-12-21. None
// is drawn flat any more: see loadHead.)
export type HeadSet = {
	// His head with depth, on him as it comes in.
	hold: (sprite: HeadSprite, deep: Promise<HeadDeep | undefined>) => void;
	// All of the set asked for, for now.
	asked: () => void;
	// All its heads in.
	readonly shown: boolean;
	// Its heads never seen close (see HeadDeep `far`).
	readonly far: boolean;
};
export const headSet = (
	name: string,
	onShown?: () => void,
	// (Never seen close: see HeadDeep `far`.)
	far = false,
): HeadSet => {
	const from = performance.now();
	let waiting = 0;
	let all = false;
	let shown = false;
	let n = 0;
	const look = () => {
		if (shown || !all || waiting > 0) {
			return;
		}
		shown = true;
		// (None of them could be made.)
		if (n > 0) {
			logLine(
				`heads with depth: ${name}'s ${n} in (${((performance.now() - from) / 1000).toFixed(1)} s, ${deepRead} read back from this device and ${deepMade} made so far)`,
			);
		}
		onShown?.();
	};
	return {
		hold: (sprite, deep) => {
			waiting += 1;
			void deep.then((d) => {
				if (d) {
					sprite.deep = d;
					n += 1;
				}
				waiting -= 1;
				look();
			});
		},
		asked: () => {
			all = true;
			look();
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

// WHAT STANDS IN FOR HIS HEAD till it is made: nobody's (see plainHead.ts), in
// his colors. And where it is his whole head he waits for (a scene's: draft
// night, a press conference), his own cast from as soon as that is made - a
// fraction of the whole one's time, and all of them before any whole one (see
// nextOf): seen as close as those scenes come, he is somebody else only for a
// moment.
const none = async () => undefined;
export const standIn = async (
	sprite: HeadSprite,
	face: FaceConfig,
	whole: Promise<HeadDeep | undefined>,
	cast?: (signal: AbortSignal) => Promise<HeadDeep | undefined>,
	cap?: HeadDeep["cap"],
) => {
	await loadPlain();
	const { skin, hair, cut } = headColors(face);
	const plain = plainHead(skin, cut === "bald" ? undefined : hair);
	sprite.plain = plain && { ...plain, cap };
	if (cast) {
		const over = new AbortController();
		void whole.then(() => {
			over.abort();
		});
		void cast(over.signal).then((d) => {
			if (d && !sprite.deep) {
				d.close = none;
				d.cap = cap;
				sprite.plain = d;
			}
		});
	}
};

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
			// (His head with depth asked for in its place in line: see DeepJob.)
			const capped = capOn && CAPS.has(face.accessories?.id);
			const bare = !capped && headHair.elsewhere(face);
			const ask = (
				signal: AbortSignal | undefined,
				near: "small" | "whole" | undefined,
			) =>
				loadHeadDeep(
					face,
					colors,
					capOn,
					bare,
					true,
					true,
					rank,
					signal,
					set?.far,
					near,
				);
			const deep = withDeep
				? ask(signal, withDeep === true ? undefined : withDeep)
				: undefined;
			// (Nobody's head on him till his own is made: see plainHead.ts. His
			// face's drawing not painted at all - only for what has no card to
			// draw him with depth.)
			const sprite = await faceSprite(face, colors, capOn, !!deep);
			if (deep) {
				await standIn(
					sprite,
					face,
					deep,
					withDeep === true ? (over) => ask(over, "small") : undefined,
				);
			}
			if (withTex) {
				sprite.tex = await faceTex(face, colors, capOn);
			}
			if (deep && set) {
				set.hold(sprite, deep);
			}
			const on = deep?.then((d) => {
				sprite.deep = d;
				return d;
			});
			return { sprite, ...(on ? { deep: on } : {}) };
		}
	} catch (error) {
		// A face that will not draw just leaves him with a plain head.
		logFailed("a head's picture", error);
	}
	return {};
};
